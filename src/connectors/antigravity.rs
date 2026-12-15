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

use std::collections::{BTreeMap, HashMap, HashSet};
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::sync::Mutex;

use anyhow::{Context, Result};
use percent_encoding::percent_decode_str;
use rusqlite::{Connection, OpenFlags, OptionalExtension};
use serde_json::Value;

use crate::connectors::{
    Connector, ConnectorScan, RootOrigin, SourceInventory, SourceKind, SourceRole, SourceRoot,
    database_source_path, file_modified_since, parse_database_source_path, root_paths,
    s2code_homes, source_file,
};
use crate::model::{Agent, Conversation, ConversationMetadata, Message, Role, parse_timestamp};

const PARSER_REVISION: &str = "3";
const SUMMARY_DB: &str = "conversation_summaries.db";
/// s2code's ACP profiles store its injected instructions as the preview.
const HARNESS_PREVIEW_PREFIX: &str = "<t3_code_instructions>";

pub struct AntigravityConnector {
    home_dir: Option<PathBuf>,
    s2code_home: Option<PathBuf>,
    sources: Mutex<ScanSources>,
}

/// Completed reads (including failures) for the current index run, keyed by
/// canonical database so aliases do not trigger extra SQLite opens.
#[derive(Default)]
struct ScanSources {
    paths: HashMap<PathBuf, Result<Option<PathBuf>, String>>,
    ids: HashMap<PathBuf, Result<HashSet<String>, String>>,
    winners: HashMap<String, PathBuf>,
}

impl ScanSources {
    fn resolve(&mut self, path: PathBuf) -> Result<Option<PathBuf>, String> {
        self.paths
            .entry(path.clone())
            .or_insert_with(|| canonical_database(&path).map_err(|error| format!("{error:#}")))
            .clone()
    }
}

impl AntigravityConnector {
    pub fn new() -> Self {
        Self::with_homes(dirs::home_dir(), s2code_homes::env_home())
    }

    pub(crate) fn with_homes(home_dir: Option<PathBuf>, s2code_home: Option<PathBuf>) -> Self {
        Self {
            home_dir,
            s2code_home,
            sources: Mutex::default(),
        }
    }

    fn product_dirs(&self) -> Vec<SourceRoot> {
        let Some(home) = self.home_dir.as_ref() else {
            return Vec::new();
        };
        let gemini = home.join(".gemini");
        let mut roots = ["antigravity", "antigravity-cli", "antigravity-ide"]
            .map(|name| SourceRoot::new(gemini.join(name), RootOrigin::Default))
            .to_vec();
        s2code_homes::merge_roots(
            &mut roots,
            s2code_homes::discover_with(Some(home), self.s2code_home.as_deref()).antigravity,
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
        !self.default_roots().is_empty()
    }

    fn default_roots(&self) -> Vec<PathBuf> {
        root_paths(self.roots_with_origin())
    }

    fn roots_with_origin(&self) -> Vec<SourceRoot> {
        self.product_dirs()
            .into_iter()
            // Keep roots with uncertain status so scan() can report the error.
            .filter(|root| is_file(&root.path.join(SUMMARY_DB)).unwrap_or(true))
            .collect()
    }

    fn scan(&self, roots: &[PathBuf], since_ts: Option<i64>) -> Result<ConnectorScan> {
        let mut sources = ScanSources::default();
        let mut complete = true;
        let mut seen = HashSet::new();
        let mut databases = Vec::new();
        let mut modified = since_ts.is_none();
        for root in roots {
            let database = match sources.resolve(root.join(SUMMARY_DB)) {
                Ok(Some(database)) if seen.insert(database.clone()) => database,
                Ok(_) => continue,
                Err(error) => {
                    complete = false;
                    warn_scan_error(root, &error);
                    continue;
                }
            };
            let wal = sidecar(&database, "-wal");
            match wal.try_exists() {
                Ok(has_wal) => {
                    modified |= file_modified_since(&database, since_ts)
                        || (has_wal && file_modified_since(&wal, since_ts));
                }
                Err(error) => {
                    complete = false;
                    modified = true;
                    warn_scan_error(root, &error);
                }
            }
            databases.push((root, database));
        }

        // Treat the roots as one source for incremental parsing: when any DB
        // changes, its copies still have to compete with unchanged peers.
        // Otherwise only read the ID sets needed for stale-source checks.
        let mut winners = BTreeMap::<String, (bool, Conversation)>::new();
        for (root, database) in databases {
            match read_summary_database(root, &database, modified) {
                Ok((ids, parsed)) => {
                    tracing::debug!(
                        agent = Agent::Antigravity.slug(),
                        root = %root.display(),
                        discovered = ids.len(),
                        parsed = parsed.len(),
                        "Completed Antigravity summary scan"
                    );
                    sources.ids.insert(database, Ok(ids));
                    for (id, has_chunks, conversation) in parsed {
                        let winner = winners.entry(id);
                        match winner {
                            std::collections::btree_map::Entry::Vacant(entry) => {
                                entry.insert((has_chunks, conversation));
                            }
                            std::collections::btree_map::Entry::Occupied(mut entry)
                                if has_chunks && !entry.get().0 =>
                            {
                                entry.insert((has_chunks, conversation));
                            }
                            _ => {}
                        }
                    }
                }
                Err(error) => {
                    complete = false;
                    warn_scan_error(root, &error);
                    sources.ids.insert(database, Err(format!("{error:#}")));
                }
            }
        }
        let conversations = winners
            .into_iter()
            .map(|(id, (_, conversation))| {
                if complete {
                    sources.winners.insert(id, conversation.source_path.clone());
                }
                conversation
            })
            .collect();
        *self
            .sources
            .lock()
            .expect("Antigravity source cache poisoned") = sources;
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
        let mut sources = self
            .sources
            .lock()
            .expect("Antigravity source cache poisoned");
        let database = sources
            .resolve(root.join(SUMMARY_DB))
            .map_err(anyhow::Error::msg)?;
        let Some(database) = database else {
            return Ok(false);
        };
        let ids = sources
            .ids
            .entry(database.clone())
            .or_insert_with(|| {
                open_read_only(&database)
                    .and_then(|connection| read_ids(&connection))
                    .map_err(|error| format!("{error:#}"))
            })
            .as_ref()
            .map_err(|error| anyhow::Error::msg(error.clone()))?;
        if !ids.contains(&conversation_id) {
            return Ok(false);
        }
        // A different live winner makes this path a moved source, even when
        // the losing copy still physically exists. The virtual filename is
        // shared across roots, so the normal moved-row cleanup can remove it.
        Ok(sources
            .winners
            .get(&conversation_id)
            .is_none_or(|winner| winner == path))
    }

    fn inventory(&self, roots: &[PathBuf]) -> Result<SourceInventory> {
        let mut inventory = SourceInventory {
            complete: true,
            ..Default::default()
        };
        for root in roots {
            let database = root.join(SUMMARY_DB);
            match is_file(&database) {
                Ok(true) => {}
                Ok(false) => continue,
                Err(error) => {
                    inventory.complete = false;
                    warn_scan_error(root, &error);
                    continue;
                }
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

fn is_file(path: &Path) -> Result<bool> {
    match path.metadata() {
        Ok(metadata) => Ok(metadata.is_file()),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(false),
        Err(error) => Err(error).with_context(|| format!("Could not inspect {}", path.display())),
    }
}

fn canonical_database(path: &Path) -> Result<Option<PathBuf>> {
    if !is_file(path)? {
        return Ok(None);
    }
    match path.canonicalize() {
        Ok(database) => Ok(Some(database)),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error).with_context(|| format!("Could not resolve {}", path.display())),
    }
}

fn warn_scan_error(root: &Path, error: &dyn std::fmt::Display) {
    tracing::warn!(
        agent = Agent::Antigravity.slug(),
        root = %root.display(),
        error = %error,
        "Failed to read Antigravity conversation summaries"
    );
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

fn read_ids(connection: &Connection) -> Result<HashSet<String>> {
    let mut statement = connection.prepare(
        "SELECT conversation_id FROM conversation_summaries
         WHERE conversation_id IS NOT NULL AND conversation_id <> ''",
    )?;
    Ok(statement
        .query_map([], |row| row.get(0))?
        .collect::<rusqlite::Result<_>>()?)
}

type ParsedConversation = (String, bool, Conversation);

fn read_summary_database(
    root: &Path,
    database: &Path,
    parse: bool,
) -> Result<(HashSet<String>, Vec<ParsedConversation>)> {
    let mut connection = open_read_only(database)?;
    if !parse {
        return Ok((read_ids(&connection)?, Vec::new()));
    }

    let transaction = connection.transaction()?;
    let rows = read_summaries(&transaction)?;
    let chunks = read_chunks(&transaction)?;
    let parents = read_parents(&transaction)?;
    transaction.commit()?;

    let mut source_files: Vec<_> = [database.to_path_buf(), sidecar(database, "-wal")]
        .iter()
        .filter_map(|path| source_file(path))
        .collect();
    source_files.sort_by(|a, b| a.path.cmp(&b.path));

    let mut ids = HashSet::with_capacity(rows.len());
    let mut conversations = Vec::new();
    for row in rows {
        let parsed = build_conversation(
            root,
            &row,
            chunks.get(&row.id).map(Vec::as_slice).unwrap_or_default(),
            parents.get(&row.id).map(String::as_str),
            &source_files,
        );
        if let Some((has_chunks, conversation)) = parsed {
            conversations.push((row.id.clone(), has_chunks, conversation));
        }
        ids.insert(row.id);
    }
    Ok((ids, conversations))
}

fn read_summaries(connection: &Connection) -> Result<Vec<SummaryRow>> {
    let mut statement = connection
        .prepare(
            "SELECT conversation_id, title, preview, workspace_uris, parent_conversation_id,
                    CAST(last_modified_time AS TEXT), CAST(last_user_input_time AS TEXT)
             FROM conversation_summaries
             WHERE conversation_id IS NOT NULL AND conversation_id <> ''
             ORDER BY conversation_id",
        )
        .context("conversation_summaries layout not recognised")?;
    Ok(statement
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
        .collect::<rusqlite::Result<_>>()?)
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
           AND conversation_id IS NOT NULL AND conversation_id <> ''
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
    let mut statement = connection.prepare(
        "SELECT conversation_id, parent_id FROM conversation_parents
         WHERE conversation_id IS NOT NULL AND conversation_id <> ''
           AND parent_id IS NOT NULL AND trim(parent_id) <> ''",
    )?;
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
    parent_from_table: Option<&str>,
    source_files: &[crate::model::SourceFile],
) -> Option<(bool, Conversation)> {
    let title = Some(row.title.trim())
        .filter(|title| !title.is_empty())
        .map(str::to_owned);
    let preview = row.preview.trim();
    let preview =
        (!preview.is_empty() && !preview.starts_with(HARNESS_PREVIEW_PREFIX)).then_some(preview);

    let mut messages = Vec::new();
    for (user, agent) in chunks {
        push_message(&mut messages, Role::User, user);
        push_message(&mut messages, Role::Assistant, agent);
    }
    let has_chunks = !messages.is_empty();
    if !has_chunks {
        match (preview, title.as_deref()) {
            (Some(preview), _) => push_message(&mut messages, Role::User, preview),
            (None, Some(title)) => push_message(&mut messages, Role::System, title),
            (None, None) => {}
        }
    }
    if messages.is_empty() {
        return None;
    }

    let title = title.or_else(|| preview.map(str::to_owned));

    let ended_at = summary_time(&row.last_modified);
    let started_at = [summary_time(&row.last_user_input), ended_at]
        .into_iter()
        .flatten()
        .min();
    let parent = [Some(row.parent.as_str()), parent_from_table]
        .into_iter()
        .flatten()
        .map(str::trim)
        .find(|parent| !parent.is_empty() && *parent != row.id)
        .map(str::to_owned);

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
        links: vec![],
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
    Some((has_chunks, conversation))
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
        .map(|path| path.strip_prefix("localhost").unwrap_or(path))
        .filter(|path| path.starts_with('/'))
        .filter_map(|path| percent_decode_str(path).decode_utf8().ok())
        .find(|path| {
            !path
                .trim_end_matches('/')
                .ends_with("/userdata/attachments")
        })
        .as_deref()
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
    connection.pragma_update(None, "query_only", true)?;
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
                     CREATE TABLE conversation_parents (conversation_id TEXT PRIMARY KEY, parent_id TEXT);",
                )
                .unwrap();
        }
        connection
    }

    fn connector_for(home: &Path) -> AntigravityConnector {
        AntigravityConnector::with_homes(Some(home.to_path_buf()), None)
    }

    fn insert_summary(db: &Connection, id: &str) {
        db.execute(
            "INSERT INTO conversation_summaries
             (conversation_id, title, last_modified_time, workspace_uris, last_user_input_time)
             VALUES (?1, 'Summary title', '', '[]', '')",
            [id],
        )
        .unwrap();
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
              ('c1','Network test','hello',2,'2026-11-15 08:01:37+00:00','[]',' c1 ', '2026-11-15 08:00:00+00:00'),
              ('c2','Another session','',1,'2026-11-15 08:01:37+00:00','[]','', '2026-11-15 08:00:00+00:00'),
              ('c3','Self parent','',1,'2026-11-15 08:01:37+00:00','[]','', '2026-11-15 08:00:00+00:00');
               INSERT INTO conversations_fts (conversation_id, chunk_index, title, user_body, agent_body) VALUES
               (NULL,'0','','invalid',''), ('','0','','invalid',''),
               ('c1','-1','Network test','',''),
               ('c1','1','','second question','second answer'),
               ('c1','0','','first question','first answer');
               INSERT INTO conversation_parents VALUES
               ('c1',' root-conv '), ('c2','   '), ('c3','c3'), ('orphan',NULL), (NULL,'invalid'), ('','invalid');"#,
        )
        .unwrap();
        drop(db);

        let connector = connector_for(home.path());
        let conversations = connector.scan(&[root], None).unwrap().conversations;
        assert_eq!(conversations.len(), 3);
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
        for conversation in &conversations[1..] {
            assert_eq!(
                conversation.metadata.logical_session_id,
                conversation.external_id
            );
            assert_eq!(
                conversation.metadata.record_kind.as_deref(),
                Some("top_level")
            );
        }
    }

    #[test]
    fn workspace_decodes_local_file_uris_and_skips_attachments() {
        for (uris, expected) in [
            (
                r#"["file://localhost/repo/My%20Project/caf%C3%A9"]"#,
                Some("/repo/My Project/café"),
            ),
            (
                r#"["file:///s2/userdata/attachments/", "file:///a+b"]"#,
                Some("/a+b"),
            ),
            (r#"["file:///s2/userdata/%61ttachments//"]"#, None),
            (
                r#"["file://elsewhere/repo","file:///%FF","file:///"]"#,
                Some("/"),
            ),
        ] {
            assert_eq!(workspace(uris), expected.map(PathBuf::from));
        }
    }

    #[cfg(unix)]
    #[test]
    fn unreadable_profile_is_uncertain_beside_a_healthy_profile() {
        let home = TempDir::new().unwrap();
        let healthy = home.path().join(".gemini/antigravity");
        let unreadable = home.path().join(".gemini/antigravity-ide");
        insert_summary(&summary_db(&healthy, false), "healthy");
        std::fs::create_dir_all(&unreadable).unwrap();
        // ELOOP is a metadata failure even when tests run as root.
        std::os::unix::fs::symlink(SUMMARY_DB, unreadable.join(SUMMARY_DB)).unwrap();

        let connector = connector_for(home.path());
        let scan = connector.scan(&connector.default_roots(), None).unwrap();
        assert!(!scan.complete);
        assert_eq!(scan.len(), 1);
        let path = database_source_path(&unreadable, Agent::Antigravity, "uncertain");
        assert!(connector.source_exists(&path).is_err());
        assert!(connector.source_exists(&scan[0].source_path).unwrap());
    }

    #[cfg(unix)]
    #[test]
    fn database_aliases_and_summary_ties_keep_the_first_root() {
        let home = TempDir::new().unwrap();
        let first = home.path().join("first");
        let second = home.path().join("second");
        let alias = home.path().join("alias");
        insert_summary(&summary_db(&first, false), "shared");
        insert_summary(&summary_db(&second, false), "shared");
        std::fs::create_dir_all(&alias).unwrap();
        std::os::unix::fs::symlink(first.join(SUMMARY_DB), alias.join(SUMMARY_DB)).unwrap();

        let connector = connector_for(home.path());
        let scan = connector
            .scan(&[first.clone(), second, alias.clone()], None)
            .unwrap();
        assert!(scan.complete);
        assert_eq!(scan.len(), 1);
        assert_eq!(
            scan[0].source_path,
            database_source_path(&first, Agent::Antigravity, "shared")
        );
        assert!(
            !connector
                .source_exists(&database_source_path(&alias, Agent::Antigravity, "shared"))
                .unwrap()
        );
        assert_eq!(connector.sources.lock().unwrap().ids.len(), 2);
    }

    #[test]
    fn incremental_scan_skips_old_database_until_its_wal_changes() {
        use std::fs::{File, FileTimes};
        use std::time::{Duration, SystemTime};

        let home = TempDir::new().unwrap();
        let root = home.path().join("profile");
        let db = summary_db(&root, false);
        let database = root.join(SUMMARY_DB);
        let old_time =
            FileTimes::new().set_modified(SystemTime::UNIX_EPOCH + Duration::from_secs(10));
        let since = Some(20_000);
        File::open(&database).unwrap().set_times(old_time).unwrap();

        let connector = connector_for(home.path());
        let roots = [root];
        assert!(!sidecar(&database, "-wal").exists());
        let scan = connector.scan(&roots, since).unwrap();
        assert!(scan.complete);
        assert!(scan.is_empty());

        db.pragma_update(None, "journal_mode", "WAL").unwrap();
        insert_summary(&db, "wal");
        File::open(&database).unwrap().set_times(old_time).unwrap();
        let scan = connector.scan(&roots, since).unwrap();
        assert!(scan.complete);
        assert_eq!(scan.len(), 1);
        assert_eq!(scan[0].external_id.as_deref(), Some("wal"));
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
