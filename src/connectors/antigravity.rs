//! Google Antigravity conversations.
//!
//! Each product directory (`~/.gemini/antigravity`, `antigravity-cli`,
//! `antigravity-ide`, and the `antigravity-acp` app-data directories s2code
//! creates per profile) keeps one SQLite database per conversation under
//! `conversations/` with undocumented protobuf step payloads, plus a
//! `conversation_summaries.db` that Antigravity maintains itself. This
//! connector reads only the summary database: title, preview, workspace and
//! parent for every conversation, and the `user_body` / `agent_body` text
//! chunks of its `conversations_fts` table where that table exists (the CLI
//! keeps it; ACP profiles do not). Step payloads are not decoded.

use std::collections::HashMap;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result};
use rusqlite::{Connection, OpenFlags, OptionalExtension};
use serde_json::Value;

use crate::connectors::{
    Connector, ConnectorScan, SourceInventory, SourceKind, SourceRole, database_source_path,
    file_modified_since, parse_database_source_path, source_file,
};
use crate::model::{Agent, Conversation, ConversationMetadata, Message, Role, parse_timestamp};

const PARSER_REVISION: &str = "1";
const SUMMARY_DB: &str = "conversation_summaries.db";
/// s2code's ACP profiles store its injected instructions as the preview.
const HARNESS_PREVIEW_PREFIX: &str = "<t3_code_instructions>";

pub struct AntigravityConnector {
    home_dir: Option<PathBuf>,
}

impl AntigravityConnector {
    pub fn new() -> Self {
        Self {
            home_dir: dirs::home_dir(),
        }
    }

    fn product_dirs(&self) -> Vec<PathBuf> {
        let Some(home) = self.home_dir.as_ref() else {
            return Vec::new();
        };
        let gemini = home.join(".gemini");
        let mut roots = vec![
            gemini.join("antigravity"),
            gemini.join("antigravity-cli"),
            gemini.join("antigravity-ide"),
        ];
        crate::connectors::s2code_homes::merge_roots(
            &mut roots,
            crate::connectors::s2code_homes::discover(home).antigravity,
        );
        roots
    }
}

impl Default for AntigravityConnector {
    fn default() -> Self {
        Self::new()
    }
}

impl Connector for AntigravityConnector {
    fn agent(&self) -> Agent {
        Agent::Antigravity
    }

    fn detect(&self) -> bool {
        self.product_dirs()
            .iter()
            .any(|root| root.join(SUMMARY_DB).is_file())
    }

    fn default_roots(&self) -> Vec<PathBuf> {
        self.product_dirs()
    }

    fn scan(&self, roots: &[PathBuf], since_ts: Option<i64>) -> Result<ConnectorScan> {
        let mut conversations = Vec::new();
        let mut complete = true;
        for root in roots {
            let database = root.join(SUMMARY_DB);
            if !database.is_file() {
                continue;
            }
            let wal = sidecar(&database, "-wal");
            if since_ts.is_some()
                && !file_modified_since(&database, since_ts)
                && !file_modified_since(&wal, since_ts)
            {
                continue;
            }
            match parse_summary_database(root, &database) {
                Ok(mut parsed) => {
                    tracing::debug!(
                        agent = Agent::Antigravity.slug(),
                        root = %root.display(),
                        parsed = parsed.len(),
                        "Completed Antigravity summary scan"
                    );
                    conversations.append(&mut parsed);
                }
                Err(error) => {
                    complete = false;
                    tracing::warn!(
                        agent = Agent::Antigravity.slug(),
                        root = %root.display(),
                        error = %error,
                        "Failed to read Antigravity conversation summaries"
                    );
                }
            }
        }
        Ok(ConnectorScan::new(conversations, complete))
    }

    fn parser_revision(&self) -> Option<&'static str> {
        Some(PARSER_REVISION)
    }

    fn source_exists(&self, path: &Path) -> Result<bool> {
        let Some((root, conversation_id)) = parse_database_source_path(path, Agent::Antigravity)
        else {
            return Ok(false);
        };
        let database = root.join(SUMMARY_DB);
        if !database.is_file() {
            return Ok(false);
        }
        let connection = open_read_only(&database)?;
        Ok(connection
            .query_row(
                "SELECT 1 FROM conversation_summaries WHERE conversation_id = ?1",
                [&conversation_id],
                |_| Ok(()),
            )
            .optional()?
            .is_some())
    }

    fn inventory(&self, roots: &[PathBuf]) -> Result<SourceInventory> {
        let mut inventory = SourceInventory {
            complete: true,
            ..Default::default()
        };
        for root in roots {
            let database = root.join(SUMMARY_DB);
            if !database.is_file() {
                continue;
            }
            inventory.push(database, SourceKind::Sqlite, SourceRole::Indexable);
            match std::fs::read_dir(root.join("conversations")) {
                Ok(entries) => {
                    let mut stores: Vec<PathBuf> = entries
                        .flatten()
                        .map(|entry| entry.path())
                        .filter(|path| path.extension().is_some_and(|ext| ext == "db"))
                        .collect();
                    stores.sort();
                    for store in stores {
                        inventory.push(store, SourceKind::Sqlite, SourceRole::ArchiveOnly);
                    }
                }
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(_) => inventory.complete = false,
            }
        }
        Ok(inventory)
    }
}

struct SummaryRow {
    id: String,
    title: String,
    preview: String,
    workspace_uris: String,
    parent: String,
    last_modified: String,
    last_user_input: String,
}

fn parse_summary_database(root: &Path, database: &Path) -> Result<Vec<Conversation>> {
    let connection = open_read_only(database)?;
    let mut statement = connection
        .prepare(
            "SELECT conversation_id, title, preview, workspace_uris, parent_conversation_id,
                    CAST(last_modified_time AS TEXT), CAST(last_user_input_time AS TEXT)
             FROM conversation_summaries
             WHERE conversation_id IS NOT NULL AND conversation_id <> ''
             ORDER BY conversation_id",
        )
        .context("conversation_summaries layout not recognised")?;
    let rows = statement
        .query_map([], |row| {
            Ok(SummaryRow {
                id: row.get(0)?,
                title: row.get::<_, Option<String>>(1)?.unwrap_or_default(),
                preview: row.get::<_, Option<String>>(2)?.unwrap_or_default(),
                workspace_uris: row.get::<_, Option<String>>(3)?.unwrap_or_default(),
                parent: row.get::<_, Option<String>>(4)?.unwrap_or_default(),
                last_modified: row.get::<_, Option<String>>(5)?.unwrap_or_default(),
                last_user_input: row.get::<_, Option<String>>(6)?.unwrap_or_default(),
            })
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;

    let chunks = read_chunks(&connection)?;
    let parents = read_parents(&connection)?;
    let mut source_files: Vec<_> = [database.to_path_buf(), sidecar(database, "-wal")]
        .iter()
        .filter_map(|path| source_file(path))
        .collect();
    source_files.sort_by(|a, b| a.path.cmp(&b.path));

    let mut conversations = Vec::new();
    for row in rows {
        let Some(conversation) = build_conversation(
            root,
            &row,
            chunks.get(&row.id).map(Vec::as_slice).unwrap_or_default(),
            parents.get(&row.id),
            &source_files,
        ) else {
            continue;
        };
        conversations.push(conversation);
    }
    Ok(conversations)
}

/// `(chunk_index, user_body, agent_body)` per conversation, in chunk order.
fn read_chunks(connection: &Connection) -> Result<HashMap<String, Vec<(String, String)>>> {
    let mut chunks: HashMap<String, Vec<(String, String)>> = HashMap::new();
    if !table_exists(connection, "conversations_fts")? {
        return Ok(chunks);
    }
    let mut statement = connection.prepare(
        "SELECT conversation_id, user_body, agent_body FROM conversations_fts
         WHERE CAST(chunk_index AS INTEGER) >= 0
         ORDER BY conversation_id, CAST(chunk_index AS INTEGER)",
    )?;
    let rows = statement.query_map([], |row| {
        Ok((
            row.get::<_, String>(0)?,
            row.get::<_, Option<String>>(1)?.unwrap_or_default(),
            row.get::<_, Option<String>>(2)?.unwrap_or_default(),
        ))
    })?;
    for row in rows {
        let (id, user, agent) = row?;
        chunks.entry(id).or_default().push((user, agent));
    }
    Ok(chunks)
}

fn read_parents(connection: &Connection) -> Result<HashMap<String, String>> {
    let mut parents = HashMap::new();
    if !table_exists(connection, "conversation_parents")? {
        return Ok(parents);
    }
    let mut statement =
        connection.prepare("SELECT conversation_id, parent_id FROM conversation_parents")?;
    let rows = statement.query_map([], |row| {
        Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
    })?;
    for row in rows {
        let (id, parent) = row?;
        parents.insert(id, parent);
    }
    Ok(parents)
}

fn build_conversation(
    root: &Path,
    row: &SummaryRow,
    chunks: &[(String, String)],
    parent_from_table: Option<&String>,
    source_files: &[crate::model::SourceFile],
) -> Option<Conversation> {
    let title = Some(row.title.trim())
        .filter(|title| !title.is_empty())
        .map(|title| crate::model::truncate_title(title, 100));
    let preview = row.preview.trim();
    let preview =
        (!preview.is_empty() && !preview.starts_with(HARNESS_PREVIEW_PREFIX)).then_some(preview);

    let mut messages = Vec::new();
    for (user, agent) in chunks {
        push_message(&mut messages, Role::User, user);
        push_message(&mut messages, Role::Assistant, agent);
    }
    if messages.is_empty() {
        match (preview, title.as_deref()) {
            (Some(preview), _) => push_message(&mut messages, Role::User, preview),
            (None, Some(title)) => push_message(&mut messages, Role::System, title),
            (None, None) => {}
        }
    }
    if messages.is_empty() {
        return None;
    }

    let title = title.or_else(|| {
        preview.map(|preview| {
            crate::model::truncate_title(preview.lines().next().unwrap_or(preview), 100)
        })
    });
    let ended_at = summary_time(&row.last_modified);
    let started_at = [summary_time(&row.last_user_input), ended_at]
        .into_iter()
        .flatten()
        .min();
    let parent = Some(row.parent.trim())
        .filter(|parent| !parent.is_empty())
        .map(str::to_owned)
        .or_else(|| parent_from_table.cloned());

    let mut conversation = Conversation {
        agent: Agent::Antigravity,
        external_id: Some(row.id.clone()),
        title,
        workspace: workspace(&row.workspace_uris),
        source_path: database_source_path(root, Agent::Antigravity, &row.id),
        source_files: source_files.to_vec(),
        source_fingerprint: String::new(),
        started_at,
        ended_at,
        messages,
        usage: Vec::new(),
        metadata: ConversationMetadata {
            logical_session_id: Some(parent.clone().unwrap_or_else(|| row.id.clone())),
            record_kind: Some(
                if parent.is_some() {
                    "child_agent"
                } else {
                    "top_level"
                }
                .to_string(),
            ),
            parent_external_id: parent,
            is_synthetic: false,
        },
    };
    conversation.source_fingerprint = fingerprint(&conversation);
    Some(conversation)
}

fn push_message(messages: &mut Vec<Message>, role: Role, content: &str) {
    let content = content.trim();
    if !content.is_empty() {
        messages.push(Message {
            idx: messages.len(),
            role,
            content: content.to_string(),
            timestamp: None,
            model: None,
        });
    }
}

/// Content hash, so editing one conversation does not re-index the others that
/// share the summary database.
fn fingerprint(conversation: &Conversation) -> String {
    let mut hasher = blake3::Hasher::new();
    hasher.update(format!("antigravity:{PARSER_REVISION}\0").as_bytes());
    hasher.update(
        &serde_json::to_vec(&(
            &conversation.external_id,
            &conversation.title,
            &conversation.workspace,
            conversation.started_at,
            conversation.ended_at,
            &conversation.messages,
            &conversation.metadata,
        ))
        .expect("Antigravity normalized conversations are serializable"),
    );
    hasher.finalize().to_hex().to_string()
}

/// First workspace URI that isn't s2code's attachments directory.
fn workspace(uris: &str) -> Option<PathBuf> {
    let uris: Vec<String> = serde_json::from_str(uris).ok()?;
    uris.iter()
        .filter_map(|uri| uri.strip_prefix("file://"))
        .find(|path| !path.ends_with("/userdata/attachments"))
        .map(PathBuf::from)
}

/// Summary times look like `2026-11-15 08:01:37.7700259+00:00`; unset ones are
/// the zero time.
fn summary_time(value: &str) -> Option<i64> {
    let value = value.trim();
    if value.is_empty() {
        return None;
    }
    let iso = value.replacen(' ', "T", 1);
    parse_timestamp(&Value::String(iso)).filter(|millis| *millis > 946_684_800_000)
}

fn table_exists(connection: &Connection, name: &str) -> Result<bool> {
    Ok(connection
        .query_row(
            "SELECT 1 FROM sqlite_master WHERE type IN ('table', 'view') AND name = ?1",
            [name],
            |_| Ok(()),
        )
        .optional()?
        .is_some())
}

fn open_read_only(path: &Path) -> Result<Connection> {
    let connection = Connection::open_with_flags(
        path,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )
    .with_context(|| format!("Failed to open {}", path.display()))?;
    connection.busy_timeout(std::time::Duration::from_secs(2))?;
    Ok(connection)
}

fn sidecar(path: &Path, suffix: &str) -> PathBuf {
    let mut value = path.as_os_str().to_os_string();
    value.push(suffix);
    PathBuf::from(value)
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    const SUMMARY_SCHEMA: &str = "CREATE TABLE conversation_summaries (
        conversation_id text, title text NOT NULL DEFAULT '', preview text NOT NULL DEFAULT '',
        step_count integer NOT NULL DEFAULT 0, last_modified_time datetime NOT NULL,
        workspace_uris text NOT NULL, parent_conversation_id text NOT NULL DEFAULT '',
        last_user_input_time datetime NOT NULL, PRIMARY KEY (conversation_id))";

    fn summary_db(root: &Path, with_fts: bool) -> Connection {
        std::fs::create_dir_all(root).unwrap();
        let connection = Connection::open(root.join(SUMMARY_DB)).unwrap();
        connection.execute_batch(SUMMARY_SCHEMA).unwrap();
        if with_fts {
            connection
                .execute_batch(
                    "CREATE VIRTUAL TABLE conversations_fts USING fts5(
                        conversation_id UNINDEXED, chunk_index UNINDEXED, title, user_body, agent_body);
                     CREATE TABLE conversation_parents (conversation_id TEXT PRIMARY KEY, parent_id TEXT NOT NULL);",
                )
                .unwrap();
        }
        connection
    }

    fn connector_for(home: &Path) -> AntigravityConnector {
        AntigravityConnector {
            home_dir: Some(home.to_path_buf()),
        }
    }

    #[test]
    fn acp_profile_rows_use_title_and_skip_harness_previews() {
        let home = TempDir::new().unwrap();
        let root = home
            .path()
            .join(".shuv2code/userdata/providers/antigravity/abc/antigravity-acp");
        let db = summary_db(&root, false);
        db.execute_batch(
            r#"INSERT INTO conversation_summaries VALUES
              ('c1','Review PR 13','<t3_code_instructions>',4,'2026-11-15 08:01:37.7700259+00:00',
               '["file:///repo","file:///home/u/.shuv2code/userdata/attachments"]','', '2026-11-15 07:57:45.852908535+00:00'),
              ('c2','','<t3_code_instructions>',1,'2026-11-15 08:00:00+00:00','[]','', '0001-01-01 00:00:00+00:00'),
              ('c3','','Fix the flaky test',2,'2026-11-16 08:00:00+00:00','["file:///repo"]','c1', '2026-11-16 07:00:00+00:00');"#,
        )
        .unwrap();
        drop(db);

        let connector = connector_for(home.path());
        assert!(connector.default_roots().contains(&root));
        let scan = connector.scan(&connector.default_roots(), None).unwrap();
        assert!(scan.complete);
        let mut conversations = scan.conversations;
        conversations.sort_by(|a, b| a.external_id.cmp(&b.external_id));
        assert_eq!(conversations.len(), 2, "c2 has no usable text");

        let c1 = &conversations[0];
        assert_eq!(c1.title.as_deref(), Some("Review PR 13"));
        assert_eq!(c1.workspace, Some(PathBuf::from("/repo")));
        assert_eq!(c1.messages.len(), 1);
        assert_eq!(c1.messages[0].role, Role::System);
        assert!(c1.started_at < c1.ended_at);
        assert!(connector.source_exists(&c1.source_path).unwrap());

        let c3 = &conversations[1];
        assert_eq!(c3.title.as_deref(), Some("Fix the flaky test"));
        assert_eq!(c3.messages[0].role, Role::User);
        assert_eq!(c3.metadata.parent_external_id.as_deref(), Some("c1"));
        assert_eq!(c3.metadata.record_kind.as_deref(), Some("child_agent"));
        assert_ne!(c1.source_fingerprint, c3.source_fingerprint);

        let gone = database_source_path(&root, Agent::Antigravity, "missing");
        assert!(!connector.source_exists(&gone).unwrap());
    }

    #[test]
    fn cli_chunks_become_ordered_messages() {
        let home = TempDir::new().unwrap();
        let root = home.path().join(".gemini/antigravity-cli");
        let db = summary_db(&root, true);
        db.execute_batch(
            r#"INSERT INTO conversation_summaries VALUES
              ('c1','Network test','hello',2,'2026-11-15 08:01:37+00:00','[]','', '2026-11-15 08:00:00+00:00');
              INSERT INTO conversations_fts (conversation_id, chunk_index, title, user_body, agent_body) VALUES
              ('c1','-1','Network test','',''),
              ('c1','1','','second question','second answer'),
              ('c1','0','','first question','first answer');
              INSERT INTO conversation_parents VALUES ('c1','root-conv');"#,
        )
        .unwrap();
        drop(db);

        let connector = connector_for(home.path());
        let conversations = connector.scan(&[root], None).unwrap().conversations;
        assert_eq!(conversations.len(), 1);
        let texts: Vec<_> = conversations[0]
            .messages
            .iter()
            .map(|m| (m.role.clone(), m.content.as_str()))
            .collect();
        assert_eq!(
            texts,
            vec![
                (Role::User, "first question"),
                (Role::Assistant, "first answer"),
                (Role::User, "second question"),
                (Role::Assistant, "second answer"),
            ]
        );
        assert_eq!(
            conversations[0].metadata.parent_external_id.as_deref(),
            Some("root-conv")
        );
    }

    #[test]
    fn inventory_lists_summary_and_conversation_stores() {
        let home = TempDir::new().unwrap();
        let root = home.path().join(".gemini/antigravity");
        drop(summary_db(&root, false));
        std::fs::create_dir_all(root.join("conversations")).unwrap();
        std::fs::write(root.join("conversations/a.db"), b"").unwrap();
        std::fs::write(root.join("conversations/a.db-wal"), b"").unwrap();

        let inventory = connector_for(home.path())
            .inventory(std::slice::from_ref(&root))
            .unwrap();
        let entries: Vec<_> = inventory
            .entries
            .iter()
            .map(|entry| (entry.path.clone(), entry.role))
            .collect();
        assert_eq!(
            entries,
            vec![
                (root.join(SUMMARY_DB), SourceRole::Indexable),
                (root.join("conversations/a.db"), SourceRole::ArchiveOnly),
            ]
        );
    }
}
