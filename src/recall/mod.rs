use crate::{
    redaction::{REDACTOR_VERSION, RedactionMigrationState, Redactor},
    scope,
    search::query::execute_ranked,
    search::{SearchQuery, TantivyIndex},
    storage::Storage,
};
use clap::{Parser, Subcommand};
use rusqlite::{Connection, OpenFlags, OptionalExtension, params};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    io::Read,
    path::{Path, PathBuf},
    process::ExitCode,
    time::{Duration, Instant},
};

const MAX_OUT: usize = 1_048_576;
#[derive(Parser)]
struct Args {
    #[command(subcommand)]
    command: Command,
}
#[derive(Subcommand)]
enum Command {
    Search {
        #[arg(long, required = true)]
        json: bool,
    },
    View {
        #[arg(long, required = true)]
        json: bool,
    },
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Config {
    #[serde(default = "central")]
    backend: String,
    local: Option<Backend>,
    central: Option<Central>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Backend {
    data_dir: Option<PathBuf>,
    host: Option<String>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Central {
    data_dir: Option<PathBuf>,
    transport: Option<String>,
    ssh_target: Option<String>,
    ssh_key: Option<PathBuf>,
}
fn central() -> String {
    "central".into()
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct SearchRequest {
    query: String,
    host: Option<String>,
    agent: Option<String>,
    project_path: Option<String>,
    scope: Option<String>,
    since: Option<String>,
    until: Option<String>,
    limit: Option<usize>,
    offset: Option<usize>,
    mode: Option<String>,
    no_group: Option<bool>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct ViewRequest {
    corpus: String,
    conversation_id: String,
    project_path: Option<String>,
    scope: Option<String>,
    offset: Option<usize>,
    limit: Option<usize>,
    max_chars: Option<usize>,
}
#[derive(Debug)]
struct ErrCode(&'static str, &'static str);
impl ErrCode {
    fn json(&self) -> Value {
        json!({"error":{"code":self.0,"message":self.1}})
    }
}
fn invalid() -> ErrCode {
    ErrCode("invalid_request", "Invalid recall request")
}
fn unavailable() -> ErrCode {
    ErrCode(
        "backend_unavailable",
        "Recall backend unavailable; configure backend = \"local\" for a local index",
    )
}
fn timeout() -> ErrCode {
    ErrCode("timeout", "Recall deadline exceeded")
}
fn load_config() -> Result<Config, ErrCode> {
    let path = if let Some(p) = std::env::var_os("SESS_RECALL_CONFIG") {
        PathBuf::from(p)
    } else {
        let xdg =
            std::env::var_os("XDG_CONFIG_HOME").map(|p| PathBuf::from(p).join("sess/recall.toml"));
        let home = dirs::home_dir().map(|p| p.join(".config/sess/recall.toml"));
        xdg.filter(|p| p.is_file())
            .or_else(|| home.filter(|p| p.is_file()))
            .ok_or_else(unavailable)?
    };
    let content = std::fs::read_to_string(path).map_err(|_| unavailable())?;
    let cfg: Config = toml::from_str(&content).map_err(|_| invalid())?;
    if cfg.backend != "local" && cfg.backend != "central" {
        return Err(invalid());
    }
    Ok(cfg)
}
fn scope_roots(mode: Option<&str>, path: Option<&str>) -> Result<Option<Vec<String>>, ErrCode> {
    match mode.unwrap_or("project") {
        "all" => Ok(None),
        "project" => {
            let path = path.ok_or_else(invalid)?;
            let p = Path::new(path);
            if !p.is_absolute()
                || p == Path::new("/")
                || path.contains('\0')
                || p.components()
                    .any(|c| matches!(c, std::path::Component::ParentDir))
            {
                return Err(invalid());
            }
            let roots = scope::resolve(p)
                .map(|s| s.roots)
                .unwrap_or_else(|| vec![path.to_string()]);
            Ok(Some(roots))
        }
        _ => Err(invalid()),
    }
}
fn in_scope(ws: Option<&str>, roots: &Option<Vec<String>>) -> bool {
    roots.as_ref().is_none_or(|roots| {
        ws.is_none_or(|s| s.is_empty() || roots.iter().any(|r| scope::path_is_within(s, r)))
    })
}
fn clean(s: &str, redactor: &Redactor) -> String {
    redactor
        .redact(s)
        .text
        .chars()
        .filter(|c| !c.is_control() || *c == '\n' || *c == '\t')
        .filter(|c| !matches!(*c as u32, 0x200e..=0x200f|0x202a..=0x202e|0x2066..=0x2069))
        .collect()
}
fn s2code(conn: &Connection, id: i64, redactor: &Redactor) -> Option<Value> {
    let data: (String,Option<String>,Option<String>,String) = conn.query_row(
        "SELECT external_id,logical_session_id,parent_external_id,record_kind FROM conversations WHERE id=? AND agent='s2code'",[id],
        |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?))).optional().ok().flatten()?;
    Some(
        json!({"threadId":clean(&data.0,redactor),"conversationId":format!("local:{id}"),"rootThreadId":data.1.map(|s|clean(&s,redactor)),"parentThreadId":data.2.map(|s|clean(&s,redactor)),"relationship":clean(&data.3,redactor)}),
    )
}
fn provider_links(
    conn: &Connection,
    id: i64,
    redactor: &Redactor,
    roots: &Option<Vec<String>>,
) -> Vec<Value> {
    let Ok(mut stmt)=conn.prepare("SELECT agent,external_id FROM conversation_links WHERE conversation_id=? AND agent!='s2code' ORDER BY agent,external_id LIMIT 50") else {return Vec::new()};
    let Ok(rows) = stmt.query_map([id], |r| {
        Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
    }) else {
        return Vec::new();
    };
    rows.filter_map(Result::ok).filter(|(agent,ext)| {
        if ext.contains('/') || ext.contains('\\') {return false;}
        let ws=conn.query_row("SELECT workspace FROM conversations WHERE agent=? AND external_id=? LIMIT 1",params![agent,ext],|r|r.get::<_,Option<String>>(0)).optional().ok().flatten().flatten();
        in_scope(ws.as_deref(),roots)
    }).map(|(agent,external_id)|json!({"agent":clean(&agent,redactor),"externalId":clean(&external_id,redactor)})).collect()
}
fn bounded(mut response: Value, field: &str) -> Result<Value, ErrCode> {
    while serde_json::to_vec(&response)
        .map_err(|_| unavailable())?
        .len()
        + 1
        > MAX_OUT
    {
        let count = response
            .get(field)
            .and_then(Value::as_array)
            .map(Vec::len)
            .ok_or_else(unavailable)?;
        if count == 1 && field == "messages" {
            let raw = response["messages"][0]["text"]
                .as_str()
                .unwrap_or("")
                .to_string();
            response["truncated"] = json!(true);
            response["hasMore"] = json!(true);
            let chars: Vec<char> = raw.chars().collect();
            let mut low = 0;
            let mut high = chars.len();
            while low < high {
                let mid = (low + high + 1) / 2;
                response["messages"][0]["text"] = json!(chars[..mid].iter().collect::<String>());
                if serde_json::to_vec(&response)
                    .map_err(|_| unavailable())?
                    .len()
                    + 1
                    <= MAX_OUT
                {
                    low = mid;
                } else {
                    high = mid - 1;
                }
            }
            response["messages"][0]["text"] = json!(chars[..low].iter().collect::<String>());
            response["truncated"] = json!(true);
            response["hasMore"] = json!(true);
            return Ok(response);
        }
        if response
            .get_mut(field)
            .and_then(Value::as_array_mut)
            .and_then(Vec::pop)
            .is_none()
        {
            return Err(unavailable());
        }
        response["truncated"] = json!(true);
        if field == "messages" {
            response["hasMore"] = json!(true);
        }
    }
    Ok(response)
}
fn gate(conn: &Connection, corpus: &str, redactor: &Redactor) -> Result<(), ErrCode> {
    let err = || {
        ErrCode(
            if corpus == "local" {
                "unredacted_local_index"
            } else {
                "unredacted_central_index"
            },
            "Recall index has not completed redaction migration",
        )
    };
    let version: i64 = conn
        .query_row("SELECT MAX(version) FROM schema_migrations", [], |r| {
            r.get::<_, Option<i64>>(0)
        })
        .ok()
        .flatten()
        .ok_or_else(err)?;
    if version < 5 {
        return Err(err());
    }
    let get = |key| {
        conn.query_row("SELECT value FROM meta WHERE key=?", [key], |r| {
            r.get::<_, String>(0)
        })
        .optional()
        .ok()
        .flatten()
    };
    if get("redaction_migration_in_progress").is_some() {
        return Err(err());
    }
    let state: RedactionMigrationState =
        serde_json::from_str(&get("redaction_migration_state").ok_or_else(err)?)
            .map_err(|_| err())?;
    if state.version != REDACTOR_VERSION
        || state.fingerprint != redactor.fingerprint()
        || state.completed_at <= 0
    {
        return Err(err());
    }
    if get("tantivy_doc_version")
        .and_then(|v| v.parse::<u32>().ok())
        .is_none_or(|v| v < 2)
    {
        return Err(err());
    }
    Ok(())
}
fn safe_text(conn: &Connection, id: i64, text: &str, redactor: &Redactor) -> String {
    let source = conn
        .query_row(
            "SELECT source_path FROM conversations WHERE id=?",
            [id],
            |r| r.get::<_, String>(0),
        )
        .ok();
    let scrubbed = source
        .filter(|p| !p.is_empty())
        .map(|p| text.replace(&p, "[SOURCE_PATH]"))
        .unwrap_or_else(|| text.to_string());
    clean(&scrubbed, redactor)
}
fn host_for(conn: &Connection, id: i64, fallback: &str) -> String {
    let has_host = conn
        .prepare("PRAGMA table_info(conversations)")
        .ok()
        .and_then(|mut stmt| {
            stmt.query_map([], |r| r.get::<_, String>(1))
                .ok()
                .map(|rows| rows.filter_map(Result::ok).any(|name| name == "host"))
        })
        .unwrap_or(false);
    if has_host {
        conn.query_row("SELECT host FROM conversations WHERE id=?", [id], |r| {
            r.get::<_, Option<String>>(0)
        })
        .ok()
        .flatten()
        .unwrap_or_else(|| fallback.to_string())
    } else {
        fallback.to_string()
    }
}
fn has_host_column(conn: &Connection) -> bool {
    conn.prepare("PRAGMA table_info(conversations)")
        .ok()
        .and_then(|mut stmt| {
            stmt.query_map([], |r| r.get::<_, String>(1))
                .ok()
                .map(|rows| rows.filter_map(Result::ok).any(|name| name == "host"))
        })
        .unwrap_or(false)
}
fn row(
    conn: &Connection,
    id: i64,
) -> Result<
    Option<(
        String,
        Option<String>,
        Option<String>,
        Option<i64>,
        Option<String>,
    )>,
    ErrCode,
> {
    conn.query_row(
        "SELECT agent,title,workspace,started_at,external_id FROM conversations WHERE id=?",
        [id],
        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)),
    )
    .optional()
    .map_err(|_| unavailable())
}
fn preflight_sqlite(path: &Path) -> Result<(), ErrCode> {
    let mut header = [0u8; 20];
    let mut file = std::fs::File::open(path).map_err(|_| unavailable())?;
    file.read_exact(&mut header).map_err(|_| unavailable())?;
    if header[18] == 2 {
        let wal = PathBuf::from(format!("{}-wal", path.display()));
        let shm = PathBuf::from(format!("{}-shm", path.display()));
        if !wal.is_file() || !shm.is_file() {
            return Err(unavailable());
        }
    }
    Ok(())
}
fn run(command: Command, input: &[u8]) -> Result<Value, ErrCode> {
    let cfg = load_config()?;
    if cfg.backend != "local" {
        return Err(unavailable());
    }
    let local = cfg.local;
    let data_dir = local
        .as_ref()
        .and_then(|l| l.data_dir.clone())
        .or_else(|| dirs::data_local_dir().map(|p| p.join("sess")))
        .ok_or_else(unavailable)?;
    let host = local.and_then(|l| l.host).unwrap_or_else(|| {
        std::fs::read_to_string("/etc/hostname")
            .ok()
            .map(|s| {
                s.trim()
                    .split('.')
                    .next()
                    .unwrap_or("local")
                    .to_ascii_lowercase()
            })
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| "local".into())
    });
    let db_path = data_dir.join("sess.db");
    preflight_sqlite(&db_path)?;
    let conn = Connection::open_with_flags(
        &db_path,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )
    .map_err(|_| unavailable())?;
    conn.execute_batch("PRAGMA query_only=ON; PRAGMA busy_timeout=2000;")
        .map_err(|_| unavailable())?;
    let started = Instant::now();
    conn.progress_handler(
        1000,
        Some(move || started.elapsed() >= Duration::from_secs(10)),
    );
    let redactor = Redactor::load_default()
        .map_err(|_| ErrCode("unredacted_local_index", "Redaction rules unavailable"))?;
    gate(&conn, "local", &redactor)?;
    let started = Instant::now();
    let result = match command {
        Command::Search { .. } => {
            let req: SearchRequest = serde_json::from_slice(input).map_err(|_| invalid())?;
            if req.query.len() > 1024
                || req.limit.is_some_and(|n| n == 0 || n > 20)
                || req.offset.is_some_and(|n| n > 1000)
            {
                return Err(invalid());
            }
            if req
                .mode
                .as_deref()
                .is_some_and(|m| m != "lexical" && m != "hybrid")
            {
                return Err(invalid());
            }
            if req.mode.as_deref() == Some("hybrid") {
                return Err(unavailable());
            }
            let roots = scope_roots(req.scope.as_deref(), req.project_path.as_deref())?;
            let mut q = SearchQuery {
                text: req.query.clone(),
                limit: req.limit.unwrap_or(20),
                offset: req.offset.unwrap_or(0),
                scope_roots: roots.clone(),
                ..Default::default()
            };
            if let Some(agent) = req.agent.as_deref() {
                q.agent_filter = Some(agent.parse().map_err(|_| invalid())?);
            }
            if let Some(s) = req.since.as_deref() {
                q.since = Some(crate::cli::parse_date(s).map_err(|_| invalid())?);
            }
            if let Some(s) = req.until.as_deref() {
                q.until = Some(crate::cli::parse_until_date(s).map_err(|_| invalid())?);
            }
            if q.since.zip(q.until).is_some_and(|(a, b)| a > b) {
                return Err(invalid());
            }

            let index = TantivyIndex::open_existing_read_only(&data_dir.join("tantivy"))
                .map_err(|_| unavailable())?;
            if let Some(ref requested) = req.host {
                if index.schema().get_field("host").is_ok() {
                    q.host_filter = Some(requested.clone());
                } else if has_host_column(&conn) {
                    return Err(unavailable());
                } else if !requested.eq_ignore_ascii_case(&host) {
                    return Ok(
                        json!({"corpus":"local","query":req.query,"totalHits":0,"queryTimeMs":started.elapsed().as_millis(),"truncated":false,"results":[]}),
                    );
                }
            }
            let link_storage = if req.no_group.unwrap_or(false) {
                None
            } else {
                Storage::open_read_only_with_timeout(&data_dir.join("sess.db"), 2000)
                    .map_err(|_| unavailable())?
            };
            let found = execute_ranked(&q, &index, link_storage.as_ref(), &[])
                .map_err(|_| unavailable())?;
            let mut results = Vec::new();
            for h in found.hits {
                if !in_scope(h.workspace.as_deref(), &roots) {
                    continue;
                }
                let Some((_, title, workspace, date, _)) = row(&conn, h.conversation_id)? else {
                    continue;
                };
                if !in_scope(workspace.as_deref(), &roots) {
                    continue;
                }
                let row_host = host_for(&conn, h.conversation_id, &host);
                let title_id = h
                    .linked_thread
                    .as_ref()
                    .map(|link| link.conversation_id)
                    .unwrap_or(h.conversation_id);
                if req
                    .host
                    .as_deref()
                    .is_some_and(|requested| !requested.eq_ignore_ascii_case(&row_host))
                {
                    continue;
                }
                results.push(json!({"conversationId":format!("local:{}",h.conversation_id),"host":row_host,"agent":h.agent.slug(),"title":h.linked_thread.as_ref().and_then(|_|h.title.as_deref()).or(title.as_deref()).map(|s|safe_text(&conn,title_id,s,&redactor)),"workspace":workspace.map(|s|clean(&s,&redactor)),"startedAt":date,"score":h.score,"snippet":safe_text(&conn,h.conversation_id,h.snippet.as_deref().unwrap_or(&h.preview),&redactor),"providerLinks":h.linked_thread.as_ref().map(|link|provider_links(&conn,link.conversation_id,&redactor,&roots)).unwrap_or_else(||provider_links(&conn,h.conversation_id,&redactor,&roots)),"s2code":h.linked_thread.as_ref().and_then(|link|s2code(&conn,link.conversation_id,&redactor)).or_else(||s2code(&conn,h.conversation_id,&redactor)),"matchedAgent":h.linked_thread.as_ref().and_then(|link|link.matched_external_id.as_ref()).map(|_|h.agent.slug()),"matchedExternalId":h.linked_thread.as_ref().and_then(|link|link.matched_external_id.as_deref()).filter(|id|!id.starts_with('/')&&!id.contains("../")).map(|id|clean(id,&redactor))}));
            }
            bounded(
                json!({"corpus":"local","query":req.query,"totalHits":found.total_hits,"queryTimeMs":started.elapsed().as_millis(),"truncated":false,"results":results}),
                "results",
            )
        }
        Command::View { .. } => {
            let req: ViewRequest = serde_json::from_slice(input).map_err(|_| invalid())?;
            if !["local", "central"].contains(&req.corpus.as_str()) {
                return Err(invalid());
            }
            let roots = scope_roots(req.scope.as_deref(), req.project_path.as_deref())?;
            let (prefix, num) = req.conversation_id.split_once(':').ok_or_else(invalid)?;
            if !["local", "central"].contains(&prefix)
                || num.starts_with('0')
                || num.is_empty()
                || !num.bytes().all(|b| b.is_ascii_digit())
            {
                return Err(invalid());
            }
            let id: i64 = num.parse().map_err(|_| invalid())?;
            if id <= 0 {
                return Err(invalid());
            }
            if req.corpus != prefix || prefix != "local" {
                return Err(ErrCode(
                    "corpus_mismatch",
                    "Conversation corpus does not match backend",
                ));
            }
            let limit = req.limit.unwrap_or(50);
            let offset = req.offset.unwrap_or(0);
            let max = req.max_chars.unwrap_or(65536);
            if limit == 0 || limit > 50 || max == 0 || max > 500000 || offset > 1_000_000 {
                return Err(invalid());
            }
            let Some((agent, title, workspace, date, _)) = row(&conn, id)? else {
                return Err(ErrCode("not_found", "Conversation not found"));
            };
            if !in_scope(workspace.as_deref(), &roots) {
                return Err(ErrCode(
                    "scope_denied",
                    "Conversation is outside project scope",
                ));
            }
            let total: i64 = conn
                .query_row(
                    "SELECT COUNT(*) FROM messages WHERE conversation_id=?",
                    [id],
                    |r| r.get(0),
                )
                .map_err(|_| unavailable())?;
            let mut stmt=conn.prepare("SELECT idx,role,content,timestamp,model FROM messages WHERE conversation_id=? ORDER BY idx LIMIT ? OFFSET ?").map_err(|_|unavailable())?;
            let mut rows = stmt
                .query(params![id, limit as i64, offset as i64])
                .map_err(|_| unavailable())?;
            let mut messages = Vec::new();
            let mut used = 0;
            let mut truncated = false;
            while let Some(r) = rows.next().map_err(|_| unavailable())? {
                let idx: i64 = r.get(0).map_err(|_| unavailable())?;
                let role: String = r.get(1).map_err(|_| unavailable())?;
                let raw: String = r.get(2).map_err(|_| unavailable())?;
                let mut text = safe_text(&conn, id, &raw, &redactor);
                let remaining = max - used;
                let length = text.chars().count();
                if length > remaining {
                    truncated = true;
                    if !messages.is_empty() {
                        break;
                    }
                    text = text.chars().take(remaining).collect();
                }
                used += text.chars().count();
                let date: Option<i64> = r.get(3).map_err(|_| unavailable())?;
                let model: Option<String> = r.get(4).map_err(|_| unavailable())?;
                messages.push(json!({"index":idx,"role":clean(&role,&redactor),"createdAt":date,"text":text,"model":model.map(|s|clean(&s,&redactor))}));
                if truncated {
                    break;
                }
            }
            let more = offset + messages.len() < (total as usize) || truncated;
            bounded(
                json!({"corpus":"local","conversationId":req.conversation_id,"host":host_for(&conn,id,&host),"agent":agent,"title":title.map(|s|safe_text(&conn,id,&s,&redactor)),"workspace":workspace.map(|s|clean(&s,&redactor)),"startedAt":date,"totalMessages":total,"offset":offset,"limit":limit,"hasMore":more,"truncated":truncated,"providerLinks":provider_links(&conn,id,&redactor,&roots),"s2code":s2code(&conn,id,&redactor),"messages":messages}),
                "messages",
            )
        }
    }?;
    if started.elapsed() >= Duration::from_secs(10) {
        return Err(timeout());
    }
    gate(&conn, "local", &redactor)?;
    Ok(result)
}
pub fn run_from_env() -> ExitCode {
    let args = match Args::try_parse() {
        Ok(a) => a,
        Err(_) => return emit(Err(invalid())),
    };
    let (send, receive) = std::sync::mpsc::sync_channel(1);
    std::thread::spawn(move || {
        let mut input = Vec::new();
        let result = if std::io::stdin()
            .take(16_385)
            .read_to_end(&mut input)
            .is_err()
            || input.len() > 16_384
        {
            Err(invalid())
        } else {
            run(args.command, &input)
        };
        let _ = send.send(result);
    });
    emit(
        receive
            .recv_timeout(Duration::from_secs(10))
            .unwrap_or_else(|_| Err(timeout())),
    )
}
fn emit(result: Result<Value, ErrCode>) -> ExitCode {
    let ok = result.is_ok();
    let value = result.unwrap_or_else(|e| e.json());
    let bytes = serde_json::to_vec(&value).unwrap_or_else(|_| {
        b"{\"error\":{\"code\":\"backend_unavailable\",\"message\":\"Serialization failed\"}}"
            .to_vec()
    });
    if bytes.len() + 1 > MAX_OUT {
        println!("{}", unavailable().json());
        return ExitCode::FAILURE;
    }
    use std::io::Write;
    let _ = std::io::stdout().write_all(&bytes);
    let _ = std::io::stdout().write_all(b"\n");
    if ok {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn oversized_first_message_stays_valid_json_and_utf8() {
        let text = "🦀".repeat(500_000);
        let value = json!({"messages":[{"index":0,"text":text}],"truncated":false,"hasMore":false});
        let bounded = bounded(value, "messages").unwrap();
        let bytes = serde_json::to_vec(&bounded).unwrap();
        assert!(bytes.len() + 1 <= MAX_OUT);
        assert_eq!(bounded["truncated"], true);
        assert_eq!(bounded["hasMore"], true);
        assert!(
            bounded["messages"][0]["text"]
                .as_str()
                .unwrap()
                .ends_with('🦀')
        );
    }

    #[test]
    fn v6_conversation_host_falls_back_without_a_host_column() {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(
            "CREATE TABLE conversations(id INTEGER PRIMARY KEY);
                            INSERT INTO conversations(id) VALUES (1);",
        )
        .unwrap();
        assert!(!has_host_column(&conn));
        assert_eq!(host_for(&conn, 1, "local-host"), "local-host");
    }
}
