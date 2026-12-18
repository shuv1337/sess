use crate::{
    archive::{
        self,
        guard::{FindmntNasGuard, NasGuard},
    },
    redaction::{REDACTOR_VERSION, RedactionMigrationState, Redactor},
    scope,
    search::query::execute_ranked,
    search::{SearchQuery, TantivyIndex},
    storage::Storage,
};
use clap::{Parser, Subcommand};
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    io::{Read, Write},
    path::{Path, PathBuf},
    process::{Command as ProcessCommand, ExitCode, Stdio},
    time::{Duration, Instant},
};

const MAX_OUT: usize = 1_048_576;
#[derive(Parser)]
struct Args {
    #[arg(long)]
    serve_stdin: bool,
    #[arg(long)]
    config: Option<PathBuf>,
    #[command(subcommand)]
    command: Option<Command>,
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
    Verify {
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
#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct Central {
    data_dir: Option<PathBuf>,
    transport: Option<String>,
    ledger_db: Option<PathBuf>,
    nas_mount: Option<PathBuf>,
    archive_root: Option<PathBuf>,
    expected_source: Option<String>,
    expected_fstype: Option<String>,
    expected_marker: Option<String>,
    receiver_config: Option<PathBuf>,
    ssh_target: Option<String>,
    ssh_key: Option<PathBuf>,
    ssh_binary: Option<PathBuf>,
    ssh_timeout_secs: Option<u64>,
}
fn central() -> String {
    "central".into()
}
#[derive(Serialize, Deserialize)]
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
#[derive(Serialize, Deserialize)]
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
enum Request {
    Search(SearchRequest),
    View(ViewRequest),
    Verify(VerifyRequest),
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct VerifyRequest {
    pub host: String,
    pub logical_path: String,
    pub sha256: String,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Rpc {
    schema: String,
    op: String,
    request: Value,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct S2Meta {
    thread_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    conversation_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    root_thread_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    parent_thread_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    relationship: Option<String>,
}
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ProviderLink {
    agent: String,
    external_id: String,
}
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct SearchHit {
    conversation_id: String,
    host: String,
    agent: String,
    title: Option<String>,
    workspace: Option<String>,
    started_at: Option<i64>,
    score: f32,
    snippet: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    matched_agent: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    matched_external_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    s2code: Option<S2Meta>,
    provider_links: Vec<ProviderLink>,
}
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct SearchResponse {
    corpus: &'static str,
    query: String,
    total_hits: usize,
    query_time_ms: u128,
    truncated: bool,
    results: Vec<SearchHit>,
}
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ViewMessage {
    index: i64,
    role: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    created_at: Option<i64>,
    text: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    model: Option<String>,
}
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ViewResponse {
    corpus: &'static str,
    conversation_id: String,
    host: String,
    agent: String,
    title: Option<String>,
    workspace: Option<String>,
    started_at: Option<i64>,
    total_messages: i64,
    offset: usize,
    limit: usize,
    has_more: bool,
    truncated: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    s2code: Option<S2Meta>,
    provider_links: Vec<ProviderLink>,
    messages: Vec<ViewMessage>,
}
#[derive(Serialize)]
struct ErrorResponse {
    error: ErrorBody,
}
#[derive(Serialize)]
struct ErrorBody {
    code: &'static str,
    message: &'static str,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RemoteErrorResponse {
    error: RemoteErrorBody,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RemoteErrorBody {
    code: String,
    message: String,
}

fn to_value(value: impl Serialize) -> Result<Value, ErrCode> {
    serde_json::to_value(value).map_err(|_| unavailable())
}
fn cap_chars(s: String, max: usize) -> String {
    s.chars().take(max).collect()
}
#[derive(Debug)]
struct ErrCode(&'static str, &'static str);
impl ErrCode {
    fn json(&self) -> Value {
        serde_json::to_value(ErrorResponse {
            error: ErrorBody {
                code: self.0,
                message: self.1,
            },
        })
        .expect("static error response")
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
fn load_config(forced: Option<&Path>, serving: bool) -> Result<Config, ErrCode> {
    let path = if let Some(path) = forced {
        path.to_path_buf()
    } else if serving {
        PathBuf::from("/etc/sess-archive/recall.toml")
    } else if let Some(p) = std::env::var_os("SESS_RECALL_CONFIG") {
        if p.is_empty() {
            return Err(invalid());
        }
        PathBuf::from(p)
    } else {
        let xdg = std::env::var_os("XDG_CONFIG_HOME")
            .map(PathBuf::from)
            .filter(|p| p.is_absolute())
            .map(|p| p.join("sess/recall.toml"));
        let home = dirs::home_dir().map(|p| p.join(".config/sess/recall.toml"));
        xdg.filter(|p| p.is_file())
            .or_else(|| home.filter(|p| p.is_file()))
            .ok_or_else(unavailable)?
    };
    let content = match std::fs::read_to_string(path) {
        Ok(s) => s,
        Err(e) if serving && forced.is_none() && e.kind() == std::io::ErrorKind::NotFound => {
            return Ok(Config {
                backend: "central".into(),
                local: None,
                central: None,
            });
        }
        Err(_) => return Err(unavailable()),
    };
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
            if p.canonicalize()
                .is_ok_and(|resolved| resolved == Path::new("/"))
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
        .filter(|c| !matches!(*c as u32, 0x061c|0x200e..=0x200f|0x202a..=0x202e|0x2066..=0x2069))
        .collect()
}
fn is_safe_external_id(id: &str) -> bool {
    !id.is_empty()
        && !id.contains('/')
        && !id.contains('\\')
        && !id.contains("..")
        && !id.contains("://")
}
fn s2code(conn: &Connection, id: i64, corpus: &str, redactor: &Redactor) -> Option<S2Meta> {
    let data: (Option<String>,Option<String>,Option<String>,String) = conn.query_row(
        "SELECT external_id,logical_session_id,parent_external_id,record_kind FROM conversations WHERE id=? AND agent='s2code'",[id],
        |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?))).optional().ok().flatten()?;
    Some(S2Meta {
        thread_id: clean(data.0.as_deref()?, redactor),
        conversation_id: Some(format!("{corpus}:{id}")),
        root_thread_id: data.1.map(|s| clean(&s, redactor)),
        parent_thread_id: data.2.map(|s| clean(&s, redactor)),
        relationship: Some(clean(&data.3, redactor)),
    })
}
fn provider_links(
    conn: &Connection,
    owner: &crate::storage::sqlite::LinkedSearchOwner,
    redactor: &Redactor,
    roots: &Option<Vec<String>>,
    has_host: bool,
) -> Vec<ProviderLink> {
    owner.provider_links.iter().filter_map(|link| {
        if !is_safe_external_id(&link.external_id) {return None;}
        let target: Option<Option<String>> = if has_host {
            conn.query_row("SELECT workspace FROM conversations WHERE host=? AND agent=? AND external_id=?",params![owner.host,link.agent.slug(),link.external_id],|r|r.get(0)).optional().ok()?
        } else {
            conn.query_row("SELECT workspace FROM conversations WHERE agent=? AND external_id=?",params![link.agent.slug(),link.external_id],|r|r.get(0)).optional().ok()?
        };
        let workspace=target?;
        if !in_scope(workspace.as_deref(),roots) {return None;}
        Some(ProviderLink {agent:clean(link.agent.slug(),redactor),external_id:clean(&link.external_id,redactor)})
    }).collect()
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
            return if serde_json::to_vec(&response)
                .map_err(|_| unavailable())?
                .len()
                + 1
                <= MAX_OUT
            {
                Ok(response)
            } else {
                Err(unavailable())
            };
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
    if serde_json::to_vec(&response)
        .map_err(|_| unavailable())?
        .len()
        + 1
        > MAX_OUT
    {
        return Err(unavailable());
    }
    Ok(response)
}
fn db_err(error: rusqlite::Error) -> ErrCode {
    match error {
        rusqlite::Error::SqliteFailure(ref failure, _)
            if failure.code == rusqlite::ErrorCode::OperationInterrupted =>
        {
            timeout()
        }
        _ => unavailable(),
    }
}
fn any_db_err(error: anyhow::Error) -> ErrCode {
    if let Some(rusqlite::Error::SqliteFailure(f, _)) = error.downcast_ref::<rusqlite::Error>() {
        if f.code == rusqlite::ErrorCode::OperationInterrupted {
            return timeout();
        }
    }
    unavailable()
}
fn gate_db_err(error: rusqlite::Error, corpus: &str) -> ErrCode {
    if let rusqlite::Error::SqliteFailure(ref failure, _) = error {
        if failure.code == rusqlite::ErrorCode::OperationInterrupted {
            return timeout();
        }
    }
    ErrCode(
        if corpus == "local" {
            "unredacted_local_index"
        } else {
            "unredacted_central_index"
        },
        "Recall index has not completed redaction migration",
    )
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
        .map_err(|e| gate_db_err(e, corpus))?
        .ok_or_else(err)?;
    if version < 5 {
        return Err(err());
    }
    let get = |key| -> Result<Option<String>, ErrCode> {
        conn.query_row("SELECT value FROM meta WHERE key=?", [key], |r| {
            r.get::<_, String>(0)
        })
        .optional()
        .map_err(|e| gate_db_err(e, corpus))
    };
    if get("redaction_migration_in_progress")?.is_some() {
        return Err(err());
    }
    let state: RedactionMigrationState =
        serde_json::from_str(&get("redaction_migration_state")?.ok_or_else(err)?)
            .map_err(|_| err())?;
    if state.version != REDACTOR_VERSION
        || state.fingerprint != redactor.fingerprint()
        || state.completed_at <= 0
    {
        return Err(err());
    }
    if get("tantivy_doc_version")?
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
fn host_for(conn: &Connection, id: i64, fallback: &str, has_host: bool) -> String {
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
    .map_err(db_err)
}
fn validate_request(command: Command, input: &[u8]) -> Result<Request, ErrCode> {
    match command {
        Command::Search { .. } => {
            let req: SearchRequest = serde_json::from_slice(input).map_err(|_| invalid())?;
            if req.query.len() > 1024
                || req.limit.is_some_and(|n| n == 0 || n > 20)
                || req.offset.is_some_and(|n| n > 1000)
                || req
                    .mode
                    .as_deref()
                    .is_some_and(|m| m != "lexical" && m != "hybrid")
            {
                return Err(invalid());
            }
            scope_roots(req.scope.as_deref(), req.project_path.as_deref())?;
            if let Some(agent) = &req.agent {
                agent
                    .parse::<crate::model::Agent>()
                    .map_err(|_| invalid())?;
            }
            let since = req
                .since
                .as_deref()
                .map(crate::cli::parse_date)
                .transpose()
                .map_err(|_| invalid())?;
            let until = req
                .until
                .as_deref()
                .map(crate::cli::parse_until_date)
                .transpose()
                .map_err(|_| invalid())?;
            if since.zip(until).is_some_and(|(a, b)| a > b) {
                return Err(invalid());
            }
            Ok(Request::Search(req))
        }
        Command::View { .. } => {
            let req: ViewRequest = serde_json::from_slice(input).map_err(|_| invalid())?;
            scope_roots(req.scope.as_deref(), req.project_path.as_deref())?;
            if !["local", "central"].contains(&req.corpus.as_str()) {
                return Err(invalid());
            }
            let (prefix, number) = req.conversation_id.split_once(':').ok_or_else(invalid)?;
            if !["local", "central"].contains(&prefix)
                || number.starts_with('0')
                || number.is_empty()
                || !number.bytes().all(|c| c.is_ascii_digit())
                || number.parse::<i64>().ok().is_none_or(|n| n <= 0)
            {
                return Err(invalid());
            }
            if prefix != req.corpus {
                return Err(ErrCode(
                    "corpus_mismatch",
                    "Conversation corpus does not match backend",
                ));
            }
            if req.limit.is_some_and(|n| n == 0 || n > 50)
                || req.max_chars.is_some_and(|n| n == 0 || n > 500000)
                || req.offset.is_some_and(|n| n > 1_000_000)
            {
                return Err(invalid());
            }
            Ok(Request::View(req))
        }
        Command::Verify { .. } => {
            if input.len() > 4096 {
                return Err(invalid());
            }
            let req: VerifyRequest = serde_json::from_slice(input).map_err(|_| invalid())?;
            if !archive::valid_host(&req.host)
                || !archive::valid_rel(&req.logical_path)
                || req.sha256.len() != 64
                || !req
                    .sha256
                    .bytes()
                    .all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(&c))
            {
                return Err(invalid());
            }
            Ok(Request::Verify(req))
        }
    }
}
fn run(request: Request, cfg: Config, serving: bool, deadline: Instant) -> Result<Value, ErrCode> {
    let corpus = if serving || cfg.backend == "central" {
        "central"
    } else {
        "local"
    };
    if corpus == "local" && matches!(request, Request::Verify(_)) {
        return Err(unavailable());
    }
    if let Request::View(ref req) = request {
        if req.corpus != corpus {
            return Err(ErrCode(
                "corpus_mismatch",
                "Conversation corpus does not match backend",
            ));
        }
    }
    let central = cfg.central.unwrap_or_default();
    let transport = central
        .transport
        .as_deref()
        .unwrap_or(if central.ssh_target.is_some() {
            "ssh"
        } else {
            "direct"
        });
    if corpus == "central" && !serving && transport == "ssh" {
        return remote(request, &central, deadline);
    }
    if corpus == "central" && transport != "direct" && !serving {
        return Err(invalid());
    }
    let local = cfg.local;
    let data_dir = if corpus == "central" {
        central
            .data_dir
            .clone()
            .unwrap_or_else(|| PathBuf::from("/var/lib/sess-archive/index"))
    } else {
        local
            .as_ref()
            .and_then(|l| l.data_dir.clone())
            .or_else(|| dirs::data_local_dir().map(|p| p.join("sess")))
            .ok_or_else(unavailable)?
    };
    if let Request::Verify(req) = request {
        return to_value(verify(&req, &central, &data_dir)?);
    }
    let host = (if corpus == "local" {
        local.and_then(|l| l.host)
    } else {
        None
    })
    .unwrap_or_else(|| {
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
    let storage = Storage::open_read_only_with_timeout(&data_dir.join("sess.db"), 2000)
        .map_err(any_db_err)?
        .ok_or_else(unavailable)?;
    storage.set_recall_deadline(deadline);
    let conn = storage.recall_connection();
    let redactor = Redactor::load_default().map_err(|_| {
        ErrCode(
            if corpus == "local" {
                "unredacted_local_index"
            } else {
                "unredacted_central_index"
            },
            "Redaction rules unavailable",
        )
    })?;
    gate(conn, corpus, &redactor)?;
    let started = Instant::now();
    let has_host = has_host_column(conn);
    let response = match request {
        Request::Search(req) => {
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
            let index = TantivyIndex::open_existing_read_only(&data_dir.join("tantivy"))
                .map_err(|_| unavailable())?;
            if let Some(ref requested) = req.host {
                if index.schema().get_field("host").is_ok() {
                    q.host_filter = Some(requested.clone());
                } else if has_host {
                    return Err(unavailable());
                } else if !requested.eq_ignore_ascii_case(&host) {
                    return to_value(SearchResponse {
                        corpus,
                        query: req.query,
                        total_hits: 0,
                        query_time_ms: started.elapsed().as_millis(),
                        truncated: false,
                        results: vec![],
                    });
                }
            }
            let found = execute_ranked(
                &q,
                &index,
                if req.no_group.unwrap_or(false) {
                    None
                } else {
                    Some(&storage)
                },
                &[],
            )
            .map_err(any_db_err)?;
            let ids: Vec<i64> = found.hits.iter().map(|h| h.conversation_id).collect();
            let owners = storage.linked_search_owners(&ids).map_err(any_db_err)?;
            let mut results = Vec::new();
            for hit in found.hits {
                if !in_scope(hit.workspace.as_deref(), &roots) {
                    continue;
                }
                let Some((_, title, workspace, date, _)) = row(conn, hit.conversation_id)? else {
                    continue;
                };
                if !in_scope(workspace.as_deref(), &roots) {
                    continue;
                }
                let row_host = host_for(conn, hit.conversation_id, &host, has_host);
                if req
                    .host
                    .as_deref()
                    .is_some_and(|want| !want.eq_ignore_ascii_case(&row_host))
                {
                    continue;
                }
                let candidate = owners.get(&hit.conversation_id);
                let owner_in_scope =
                    candidate.is_some_and(|o| in_scope(o.workspace.as_deref(), &roots));
                if candidate.is_some()
                    && !owner_in_scope
                    && workspace.as_deref().is_none_or(str::is_empty)
                {
                    continue;
                }
                let owner = candidate.filter(|_| owner_in_scope);
                let owner_id = owner.map(|o| o.conversation_id);
                let title_text = owner
                    .and_then(|o| o.title.as_deref())
                    .or(title.as_deref())
                    .map(|s| {
                        cap_chars(
                            safe_text(conn, owner_id.unwrap_or(hit.conversation_id), s, &redactor),
                            512,
                        )
                    });
                let matched_id = owner
                    .and_then(|o| o.provider_external_id.as_deref())
                    .filter(|id| is_safe_external_id(id));
                results.push(SearchHit {
                    conversation_id: format!("{corpus}:{}", hit.conversation_id),
                    host: clean(&row_host, &redactor),
                    agent: clean(hit.agent.slug(), &redactor),
                    title: title_text,
                    workspace: workspace.map(|s| clean(&s, &redactor)),
                    started_at: date,
                    score: hit.score,
                    snippet: cap_chars(
                        safe_text(
                            conn,
                            hit.conversation_id,
                            hit.snippet.as_deref().unwrap_or(&hit.preview),
                            &redactor,
                        ),
                        1024,
                    ),
                    matched_agent: matched_id.map(|_| clean(hit.agent.slug(), &redactor)),
                    matched_external_id: matched_id.map(|id| clean(id, &redactor)),
                    s2code: owner_id
                        .and_then(|id| s2code(conn, id, corpus, &redactor))
                        .or_else(|| s2code(conn, hit.conversation_id, corpus, &redactor)),
                    provider_links: owner
                        .map(|o| provider_links(conn, o, &redactor, &roots, has_host))
                        .unwrap_or_default(),
                });
            }
            bounded(
                to_value(SearchResponse {
                    corpus,
                    query: req.query,
                    total_hits: found.total_hits,
                    query_time_ms: started.elapsed().as_millis(),
                    truncated: false,
                    results,
                })?,
                "results",
            )?
        }
        Request::View(req) => {
            let roots = scope_roots(req.scope.as_deref(), req.project_path.as_deref())?;
            let id: i64 = req
                .conversation_id
                .split_once(':')
                .unwrap()
                .1
                .parse()
                .map_err(|_| invalid())?;
            let limit = req.limit.unwrap_or(50);
            let offset = req.offset.unwrap_or(0);
            let max = req.max_chars.unwrap_or(65536);
            let Some((agent, title, workspace, date, _)) = row(conn, id)? else {
                return Err(ErrCode("not_found", "Conversation not found"));
            };
            if !in_scope(workspace.as_deref(), &roots) {
                return Err(ErrCode(
                    "scope_denied",
                    "Conversation is outside project scope",
                ));
            }
            let owners = storage.linked_search_owners(&[id]).map_err(any_db_err)?;
            let candidate = owners.get(&id);
            let owner_in_scope =
                candidate.is_some_and(|o| in_scope(o.workspace.as_deref(), &roots));
            if candidate.is_some()
                && !owner_in_scope
                && workspace.as_deref().is_none_or(str::is_empty)
            {
                return Err(ErrCode(
                    "scope_denied",
                    "Conversation is outside project scope",
                ));
            }
            let owner = candidate.filter(|_| owner_in_scope);
            let total: i64 = conn
                .query_row(
                    "SELECT COUNT(*) FROM messages WHERE conversation_id=?",
                    [id],
                    |r| r.get(0),
                )
                .map_err(db_err)?;
            let mut stmt=conn.prepare("SELECT idx,role,content,timestamp,model FROM messages WHERE conversation_id=? ORDER BY idx LIMIT ? OFFSET ?").map_err(db_err)?;
            let mut rows = stmt
                .query(params![id, limit as i64, offset as i64])
                .map_err(db_err)?;
            let mut messages = Vec::new();
            let mut used = 0;
            let mut truncated = false;
            while let Some(r) = rows.next().map_err(db_err)? {
                let index: i64 = r.get(0).map_err(db_err)?;
                let role: String = r.get(1).map_err(db_err)?;
                let raw: String = r.get(2).map_err(db_err)?;
                let mut text = safe_text(conn, id, &raw, &redactor);
                let remaining = max - used;
                if text.chars().count() > remaining {
                    truncated = true;
                    if !messages.is_empty() {
                        break;
                    }
                    text = cap_chars(text, remaining);
                }
                used += text.chars().count();
                let created_at: Option<i64> = r.get(3).map_err(db_err)?;
                let model: Option<String> = r.get(4).map_err(db_err)?;
                messages.push(ViewMessage {
                    index,
                    role: clean(&role, &redactor),
                    created_at,
                    text,
                    model: model.map(|s| clean(&s, &redactor)),
                });
                if truncated {
                    break;
                }
            }
            let has_more = offset + messages.len() < (total as usize);
            bounded(
                to_value(ViewResponse {
                    corpus,
                    conversation_id: req.conversation_id,
                    host: clean(&host_for(conn, id, &host, has_host), &redactor),
                    agent: clean(&agent, &redactor),
                    title: title.map(|s| cap_chars(safe_text(conn, id, &s, &redactor), 512)),
                    workspace: workspace.map(|s| clean(&s, &redactor)),
                    started_at: date,
                    total_messages: total,
                    offset,
                    limit,
                    has_more,
                    truncated,
                    s2code: owner
                        .and_then(|o| s2code(conn, o.conversation_id, corpus, &redactor))
                        .or_else(|| {
                            if agent == "s2code" {
                                s2code(conn, id, corpus, &redactor)
                            } else {
                                None
                            }
                        }),
                    provider_links: owner
                        .map(|o| provider_links(conn, o, &redactor, &roots, has_host))
                        .unwrap_or_default(),
                    messages,
                })?,
                "messages",
            )?
        }
        Request::Verify(_) => unreachable!(),
    };
    if Instant::now() >= deadline {
        return Err(timeout());
    }
    gate(conn, corpus, &redactor)?;
    Ok(response)
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct VerifyResponse {
    pub schema: &'static str,
    pub corpus: &'static str,
    pub verified: bool,
    pub location: Option<&'static str>,
    pub first_verified_at: Option<String>,
    pub indexed_digest_match: bool,
    pub reason: Option<&'static str>,
}

/// Verify a ledger claim against current bytes. The caller supplies the NAS guard, allowing
/// tests to use a fake guard without weakening the production mount check.
pub fn verify_with_guard(
    req: &VerifyRequest,
    archive_root: &Path,
    ledger_db: &Path,
    data_dir: &Path,
    guard: &dyn NasGuard,
) -> VerifyResponse {
    let mut out = VerifyResponse {
        schema: "sess-verify.v1",
        corpus: "central",
        verified: false,
        location: None,
        first_verified_at: None,
        indexed_digest_match: false,
        reason: Some("archive_unavailable"),
    };
    if !archive::valid_host(&req.host)
        || !archive::valid_rel(&req.logical_path)
        || req.sha256.len() != 64
        || !req
            .sha256
            .bytes()
            .all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(&c))
    {
        out.reason = Some("invalid_request");
        return out;
    }
    if guard.check().is_err() {
        out.reason = Some("nas_guard_failed");
        return out;
    }
    let raw_root = archive_root.join("raw");
    let host_root = raw_root.join(&req.host);
    if [&raw_root, &host_root].iter().any(|p| {
        std::fs::symlink_metadata(p).is_ok_and(|m| m.is_dir() && !m.file_type().is_symlink())
            == false
    }) {
        return out;
    }
    let db =
        match Connection::open_with_flags(ledger_db, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY) {
            Ok(db) => db,
            Err(_) => return out,
        };
    if db.busy_timeout(Duration::from_millis(2000)).is_err()
        || db.execute_batch("PRAGMA query_only=ON").is_err()
    {
        return out;
    }
    let mut stmt=match db.prepare("SELECT physical_rel,storage_class,first_verified_at FROM archive_entries WHERE host=?1 AND logical_path=?2 AND sha256=?3 AND storage_class IN ('raw_live','raw_versioned') ORDER BY CASE storage_class WHEN 'raw_live' THEN 0 ELSE 1 END") {Ok(s)=>s,Err(_)=>return out};
    let rows = match stmt.query_map(params![req.host, req.logical_path, req.sha256], |r| {
        Ok((
            r.get::<_, String>(0)?,
            r.get::<_, String>(1)?,
            r.get::<_, i64>(2)?,
        ))
    }) {
        Ok(r) => r,
        Err(_) => return out,
    };
    out.reason = Some("digest_or_file_missing");
    for row in rows {
        let (rel, class, at) = match row {
            Ok(v) => v,
            Err(_) => {
                out.reason = Some("archive_unavailable");
                return out;
            }
        };
        let valid = if class == "raw_live" {
            rel == req.logical_path
        } else {
            rel.strip_prefix("versions/")
                .and_then(|r| r.split_once('/'))
                .is_some_and(|(version, logical)| {
                    !version.is_empty()
                        && version != "."
                        && version != ".."
                        && version
                            .bytes()
                            .all(|c| c.is_ascii_alphanumeric() || c == b'-' || c == b'_')
                        && logical == req.logical_path
                })
        };
        if !valid {
            continue;
        }
        let path = host_root.join(&rel);
        if archive::ensure_contained(archive_root, &path).is_ok()
            && archive::hash_file(&host_root, &path)
                .ok()
                .is_some_and(|(digest, _)| digest == req.sha256)
        {
            out.verified = true;
            out.location = Some(if class == "raw_live" {
                "live"
            } else {
                "versions"
            });
            out.first_verified_at = chrono::DateTime::from_timestamp_millis(at)
                .map(|dt| dt.to_rfc3339_opts(chrono::SecondsFormat::Millis, true));
            out.reason = None;
            break;
        }
    }
    if let Ok(Some(storage)) = Storage::open_read_only_with_timeout(&data_dir.join("sess.db"), 2000)
    {
        storage.set_recall_deadline(Instant::now() + Duration::from_secs(10));
        out.indexed_digest_match = storage
            .has_indexed_digest(&req.host, &req.logical_path, &req.sha256)
            .unwrap_or(false);
    }
    out
}
fn verify(
    req: &VerifyRequest,
    central: &Central,
    data_dir: &Path,
) -> Result<VerifyResponse, ErrCode> {
    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Receiver {
        nas_mount: Option<PathBuf>,
        nas_root: Option<PathBuf>,
        state_dir: Option<PathBuf>,
        expected_source: Option<String>,
        expected_fstype: Option<String>,
        expected_marker: Option<String>,
    }
    let receiver_path = central
        .receiver_config
        .as_deref()
        .unwrap_or(Path::new("/etc/sess-archive/receiver.toml"));
    let receiver: Option<Receiver> = match std::fs::read_to_string(receiver_path) {
        Ok(s) => Some(toml::from_str(&s).map_err(|_| invalid())?),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound && central.receiver_config.is_none() => {
            None
        }
        Err(_) => return Err(unavailable()),
    };
    let mount = central
        .nas_mount
        .as_ref()
        .or_else(|| receiver.as_ref().and_then(|r| r.nas_mount.as_ref()))
        .cloned()
        .unwrap_or_else(|| PathBuf::from("/mnt/nas/Backups"));
    let root = central
        .archive_root
        .as_ref()
        .or_else(|| receiver.as_ref().and_then(|r| r.nas_root.as_ref()))
        .cloned()
        .unwrap_or_else(|| PathBuf::from("/mnt/nas/Backups/sess-archive"));
    let mut guard = FindmntNasGuard::new(&mount, &root);
    if let Some(s) = central
        .expected_source
        .as_ref()
        .or_else(|| receiver.as_ref().and_then(|r| r.expected_source.as_ref()))
    {
        guard.source = s.clone();
    }
    if let Some(s) = central
        .expected_fstype
        .as_ref()
        .or_else(|| receiver.as_ref().and_then(|r| r.expected_fstype.as_ref()))
    {
        guard.fstype = s.clone();
    }
    if let Some(s) = central
        .expected_marker
        .as_ref()
        .or_else(|| receiver.as_ref().and_then(|r| r.expected_marker.as_ref()))
    {
        guard.marker = s.clone();
    }
    let ledger = central
        .ledger_db
        .clone()
        .or_else(|| {
            receiver
                .as_ref()
                .and_then(|r| r.state_dir.as_ref().map(|s| s.join("state/ledger.db")))
        })
        .unwrap_or_else(|| PathBuf::from("/var/lib/sess-archive/state/ledger.db"));
    Ok(verify_with_guard(req, &root, &ledger, data_dir, &guard))
}

struct ChildGroup(Option<std::process::Child>);
impl Drop for ChildGroup {
    fn drop(&mut self) {
        if let Some(mut child) = self.0.take() {
            unsafe {
                libc::killpg(child.id() as i32, libc::SIGKILL);
            }
            let _ = child.wait();
        }
    }
}
fn remote_error(value: &Value) -> ErrCode {
    let parsed: RemoteErrorResponse = match serde_json::from_value(value.clone()) {
        Ok(v) => v,
        Err(_) => return unavailable(),
    };
    if parsed.error.message.is_empty() {
        return unavailable();
    }
    match parsed.error.code.as_str() {
        "unredacted_central_index" => ErrCode(
            "unredacted_central_index",
            "Recall index has not completed redaction migration",
        ),
        "corpus_mismatch" => ErrCode(
            "corpus_mismatch",
            "Conversation corpus does not match backend",
        ),
        "scope_denied" => ErrCode("scope_denied", "Conversation is outside project scope"),
        "not_found" => ErrCode("not_found", "Conversation not found"),
        "invalid_request" => invalid(),
        "backend_unavailable" => unavailable(),
        "timeout" => timeout(),
        _ => unavailable(),
    }
}
fn remote(request: Request, cfg: &Central, shared_deadline: Instant) -> Result<Value, ErrCode> {
    let target = cfg.ssh_target.as_deref().ok_or_else(invalid)?;
    if target.is_empty()
        || target.starts_with('-')
        || target
            .bytes()
            .any(|c| c.is_ascii_whitespace() || c < 32 || c == 127)
    {
        return Err(invalid());
    }
    let binary = cfg
        .ssh_binary
        .as_deref()
        .unwrap_or(Path::new("/usr/bin/ssh"));
    if !binary.is_absolute() {
        return Err(invalid());
    }
    let timeout_secs = cfg.ssh_timeout_secs.unwrap_or(10);
    if timeout_secs == 0 || timeout_secs > 10 {
        return Err(invalid());
    }
    let (op, body) = match request {
        Request::Search(r) => ("search", to_value(r)?),
        Request::View(r) => ("view", to_value(r)?),
        Request::Verify(r) => ("verify", to_value(r)?),
    };
    let bytes = serde_json::to_vec(&Rpc {
        schema: "sess-recall-rpc.v1".into(),
        op: op.into(),
        request: body,
    })
    .map_err(|_| invalid())?;
    if bytes.len() > 16_384 {
        return Err(invalid());
    }
    let mut cmd = ProcessCommand::new(binary);
    if let Some(key) = &cfg.ssh_key {
        cmd.arg("-i").arg(key);
    }
    cmd.args([
        "-o",
        "BatchMode=yes",
        "-o",
        "IdentitiesOnly=yes",
        "-o",
        "ConnectTimeout=5",
        "-T",
        "--",
    ])
    .arg(target)
    .stdin(Stdio::piped())
    .stdout(Stdio::piped())
    .stderr(Stdio::null());
    use std::os::unix::process::CommandExt;
    unsafe {
        cmd.pre_exec(|| {
            if libc::setsid() < 0 {
                Err(std::io::Error::last_os_error())
            } else {
                Ok(())
            }
        });
    }
    let mut group = ChildGroup(Some(cmd.spawn().map_err(|_| unavailable())?));
    let child = group.0.as_mut().expect("spawned child");
    let mut stdin = child.stdin.take().ok_or_else(unavailable)?;
    std::thread::spawn(move || {
        let _ = stdin.write_all(&bytes);
    });
    let stdout = child.stdout.take().ok_or_else(unavailable)?;
    let (send, receive) = std::sync::mpsc::sync_channel(1);
    std::thread::spawn(move || {
        let mut buf = Vec::new();
        let _ = stdout.take((MAX_OUT + 1) as u64).read_to_end(&mut buf);
        let _ = send.send(buf);
    });
    let deadline = shared_deadline.min(Instant::now() + Duration::from_secs(timeout_secs));
    let status = loop {
        if let Ok(output) = receive.try_recv() {
            if output.len() > MAX_OUT {
                return Err(unavailable());
            } else {
                // retain output until child exits
                break (None, Some(output));
            }
        }
        match group.0.as_mut().unwrap().try_wait() {
            Ok(Some(status)) => {
                group.0.take();
                break (Some(status), None);
            }
            Ok(None) if Instant::now() < deadline => std::thread::sleep(Duration::from_millis(10)),
            _ => return Err(timeout()),
        }
    };
    let (status, early_output) = status;
    let status = if let Some(status) = status {
        status
    } else {
        loop {
            match group.0.as_mut().unwrap().try_wait() {
                Ok(Some(status)) => {
                    group.0.take();
                    break status;
                }
                Ok(None) if Instant::now() < deadline => {
                    std::thread::sleep(Duration::from_millis(10))
                }
                _ => return Err(timeout()),
            }
        }
    };
    let output = match early_output {
        Some(v) => v,
        None => receive
            .recv_timeout(deadline.saturating_duration_since(Instant::now()))
            .map_err(|_| timeout())?,
    };
    if output.len() > MAX_OUT {
        return Err(unavailable());
    }
    let value: Value = serde_json::from_slice(&output).map_err(|_| unavailable())?;
    if !status.success() {
        if op == "verify"
            && value.get("schema").and_then(Value::as_str) == Some("sess-verify.v1")
            && value.get("corpus").and_then(Value::as_str) == Some("central")
            && value.get("verified").and_then(Value::as_bool) == Some(false)
        {
            return Ok(value);
        }
        return Err(remote_error(&value));
    }
    if value.get("corpus").and_then(Value::as_str) != Some("central")
        || value.get("error").is_some()
    {
        return Err(unavailable());
    }
    let valid = match op {
        "search" => {
            value.get("results").and_then(Value::as_array).is_some()
                && value.get("totalHits").and_then(Value::as_u64).is_some()
        }
        "view" => {
            value.get("messages").and_then(Value::as_array).is_some()
                && value
                    .get("conversationId")
                    .and_then(Value::as_str)
                    .is_some()
        }
        "verify" => {
            value.get("schema").and_then(Value::as_str) == Some("sess-verify.v1")
                && value.get("verified").and_then(Value::as_bool) == Some(true)
        }
        _ => false,
    };
    if !valid {
        return Err(unavailable());
    }
    Ok(value)
}
pub fn run_from_env() -> ExitCode {
    let args = match Args::try_parse() {
        Ok(a) => a,
        Err(_) => return emit(Err(invalid()), false),
    };
    if args.serve_stdin && args.command.is_some() || !args.serve_stdin && args.config.is_some() {
        return emit(Err(invalid()), false);
    }
    if !args.serve_stdin && args.command.is_none() {
        return emit(Err(invalid()), false);
    }
    let serving = args.serve_stdin;
    let cli_verify = matches!(args.command, Some(Command::Verify { .. }));
    let deadline = Instant::now() + Duration::from_secs(10);
    let (send, receive) = std::sync::mpsc::sync_channel(1);
    std::thread::spawn(move || {
        let mut input = Vec::new();
        let result = (|| {
            if std::io::stdin()
                .take(16_385)
                .read_to_end(&mut input)
                .is_err()
                || input.len() > 16_384
            {
                return Err(invalid());
            }
            let request = if serving {
                let rpc: Rpc = serde_json::from_slice(&input).map_err(|_| invalid())?;
                if rpc.schema != "sess-recall-rpc.v1" {
                    return Err(invalid());
                }
                let cmd = match rpc.op.as_str() {
                    "search" => Command::Search { json: true },
                    "view" => Command::View { json: true },
                    "verify" => Command::Verify { json: true },
                    _ => return Err(invalid()),
                };
                let body = serde_json::to_vec(&rpc.request).map_err(|_| invalid())?;
                validate_request(cmd, &body)?
            } else {
                validate_request(args.command.ok_or_else(invalid)?, &input)?
            };
            let cfg = load_config(args.config.as_deref(), serving)?;
            run(request, cfg, serving, deadline)
        })();
        let is_verify = if serving {
            serde_json::from_slice::<Rpc>(&input)
                .ok()
                .is_some_and(|r| r.op == "verify")
        } else {
            cli_verify
        };
        let _ = send.send((result, is_verify));
    });
    let (result, is_verify) = receive
        .recv_timeout(
            deadline.saturating_duration_since(Instant::now()) + Duration::from_millis(150),
        )
        .unwrap_or_else(|e| match e {
            std::sync::mpsc::RecvTimeoutError::Timeout => (Err(timeout()), cli_verify),
            _ => (Err(unavailable()), cli_verify),
        });
    emit(result, is_verify)
}
fn emit(result: Result<Value, ErrCode>, is_verify: bool) -> ExitCode {
    let ok = result.is_ok();
    let value = result.unwrap_or_else(|e| e.json());
    let verified = !is_verify
        || (value.get("schema").and_then(Value::as_str) == Some("sess-verify.v1")
            && value.get("verified").and_then(Value::as_bool) == Some(true));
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
    if ok && verified {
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
        assert_eq!(host_for(&conn, 1, "local-host", false), "local-host");
    }

    #[test]
    fn project_path_symlink_to_filesystem_root_is_rejected() {
        let temp = tempfile::tempdir().unwrap();
        let link = temp.path().join("root-link");
        std::os::unix::fs::symlink("/", &link).unwrap();
        assert_eq!(
            scope_roots(None, link.to_str()).unwrap_err().0,
            "invalid_request"
        );
    }

    #[test]
    fn metadata_cleaning_removes_arabic_letter_mark() {
        let redactor = Redactor::from_optional_file(None).unwrap();
        assert_eq!(clean("host\u{061c}name", &redactor), "hostname");
    }
}
