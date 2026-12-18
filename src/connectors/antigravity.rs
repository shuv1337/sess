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
//!
//! Per-turn provider usage comes from the plain-text step log Antigravity
//! writes beside each conversation's artifacts:
//! `brain/<conversation_id>/.system_generated/logs/transcript.jsonl`. Only the
//! token counters of `PLANNER_RESPONSE` steps are read from it.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs::File;
use std::io::{BufRead, BufReader, ErrorKind};
use std::path::{Component, Path, PathBuf};
use std::sync::Mutex;

use anyhow::{Context, Result};
use percent_encoding::percent_decode_str;
use rayon::prelude::*;
use rusqlite::{Connection, OpenFlags, OptionalExtension};
use serde::Deserialize;
use serde_json::Value;

use crate::connectors::{
    Connector, ConnectorScan, RootOrigin, SourceInventory, SourceKind, SourceRole, SourceRoot,
    database_source_path, file_modified_since, normalized_token_total, parse_database_source_path,
    root_paths, s2code_homes, source_file,
};
use crate::model::{
    Agent, Conversation, ConversationMetadata, Message, Role, SourceFile, UsageGrain,
    UsageMetadata, UsageRecord, parse_timestamp,
};

const PARSER_REVISION: &str = "4";
const SUMMARY_DB: &str = "conversation_summaries.db";
const CONVERSATIONS_DIR: &str = "conversations";
const BRAIN_DIR: &str = "brain";
const TRANSCRIPT_LOG: &str = ".system_generated/logs/transcript.jsonl";
const PLANNER_RESPONSE: &str = "PLANNER_RESPONSE";
const ANTIGRAVITY_PROVIDER: &str = "google-antigravity";
const TOKEN_SEMANTICS: &str = "antigravity-planner-v1";
/// s2code's ACP profiles store its injected instructions as the preview.
const HARNESS_PREVIEW_PREFIX: &str = "<t3_code_instructions>";

pub struct AntigravityConnector {
    home_dir: Option<PathBuf>,
    s2code_home: Option<PathBuf>,
    /// Relocated roots already discovered by the caller (source home views).
    relocated: Option<s2code_homes::ProviderRoots>,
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
            relocated: None,
            sources: Mutex::default(),
        }
    }

    /// A connector over an archived home that never consults the environment.
    pub(crate) fn for_view(home_dir: PathBuf, relocated: s2code_homes::ProviderRoots) -> Self {
        Self {
            relocated: Some(relocated),
            ..Self::with_homes(Some(home_dir), None)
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
            s2code_homes::resolve(
                self.relocated.as_ref(),
                Some(home),
                self.s2code_home.as_deref(),
            )
            .antigravity,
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
            // Keep roots with uncertain status so scan() can report the error,
            // and archive-only roots so inventory() can list their stores.
            .filter(|root| {
                is_file(&root.path.join(SUMMARY_DB)).unwrap_or(true)
                    || is_dir(&root.path.join(CONVERSATIONS_DIR)).unwrap_or(true)
            })
            .collect()
    }

    fn scan(&self, roots: &[PathBuf], since_ts: Option<i64>) -> Result<ConnectorScan> {
        let mut sources = ScanSources::default();
        let mut complete = true;
        let mut databases = Vec::new();
        // Roots that share one canonical database still have their own
        // `brain/` directories, so each stays a transcript candidate.
        let mut aliases = HashMap::<PathBuf, Vec<PathBuf>>::new();
        // Roots whose summaries are unknown this run; their transcripts may
        // belong to any conversation.
        let mut uncertain_roots = Vec::new();
        let mut db_modified = since_ts.is_none();
        for root in roots {
            let database = match sources.resolve(root.join(SUMMARY_DB)) {
                Ok(Some(database)) => database,
                Ok(None) => continue,
                Err(error) => {
                    complete = false;
                    uncertain_roots.push(root.clone());
                    warn_scan_error(root, &error);
                    continue;
                }
            };
            let alias_roots = aliases.entry(database.clone()).or_default();
            alias_roots.push(root.clone());
            if alias_roots.len() > 1 {
                continue;
            }
            let wal = sidecar(&database, "-wal");
            match wal.try_exists() {
                Ok(has_wal) => {
                    db_modified |= file_modified_since(&database, since_ts)
                        || (has_wal && file_modified_since(&wal, since_ts));
                }
                Err(error) => {
                    complete = false;
                    db_modified = true;
                    warn_scan_error(root, &error);
                }
            }
            databases.push((root, database));
        }
        // Usage lives in per-conversation transcripts that change without
        // touching the summary database. When only transcripts changed, only
        // those conversations are rebuilt.
        let mut changed_ids = None;
        if !db_modified {
            let mut changed = HashSet::new();
            for root in roots.iter().filter(|root| {
                aliases
                    .values()
                    .any(|alias_roots| alias_roots.contains(root))
            }) {
                match changed_transcript_ids(root, since_ts) {
                    Ok(ids) => changed.extend(ids),
                    Err(error) => {
                        complete = false;
                        db_modified = true;
                        warn_scan_error(root, &format!("{error:#}"));
                        break;
                    }
                }
            }
            if !db_modified {
                changed_ids = Some(changed);
            }
        }
        let parse = db_modified || changed_ids.as_ref().is_some_and(|ids| !ids.is_empty());

        // Treat the roots as one source for incremental parsing: when any DB
        // changes, its copies still have to compete with unchanged peers.
        // Otherwise only read the ID sets needed for stale-source checks.
        let mut winners = BTreeMap::<String, Candidate>::new();
        // Every root holding a conversation, in root order, so usage can come
        // from a peer copy when the winning root has no transcript.
        let mut holders = HashMap::<String, Vec<PathBuf>>::new();
        for (root, database) in databases {
            let alias_roots = aliases
                .get(&database)
                .map(Vec::as_slice)
                .unwrap_or_default();
            match read_summary_database(root, &database, parse) {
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
                        holders
                            .entry(id.clone())
                            .or_default()
                            .extend(alias_roots.iter().cloned());
                        // Chunk-bearing copies beat summary-only copies, which
                        // beat copies with no text; ties keep the first root.
                        let rank = (has_chunks, !conversation.messages.is_empty());
                        let candidate = Candidate {
                            rank,
                            root: root.clone(),
                            conversation,
                        };
                        match winners.entry(id) {
                            std::collections::btree_map::Entry::Vacant(entry) => {
                                entry.insert(candidate);
                            }
                            std::collections::btree_map::Entry::Occupied(mut entry)
                                if rank > entry.get().rank =>
                            {
                                entry.insert(candidate);
                            }
                            _ => {}
                        }
                    }
                }
                Err(error) => {
                    complete = false;
                    uncertain_roots.extend(alias_roots.iter().cloned());
                    warn_scan_error(root, &error);
                    sources.ids.insert(database, Err(format!("{error:#}")));
                }
            }
        }
        if let Some(changed) = &changed_ids {
            winners.retain(|id, _| changed.contains(id));
        }

        let attached: Vec<_> = winners
            .into_par_iter()
            .map(|(id, candidate)| {
                let peers = holders.get(&id).map(Vec::as_slice).unwrap_or_default();
                let usage = transcript_usage(&candidate.root, peers, &id);
                (id, candidate.conversation, usage)
            })
            .collect();
        let mut conversations = Vec::with_capacity(attached.len());
        let mut winner_paths = HashMap::with_capacity(attached.len());
        for (id, mut conversation, usage) in attached {
            match usage {
                Ok(Some((file, usage))) => {
                    conversation.source_files.push(file);
                    conversation
                        .source_files
                        .sort_by(|left, right| left.path.cmp(&right.path));
                    conversation.usage = usage;
                }
                Ok(None) => {
                    // A root whose summaries failed may hold this
                    // conversation's only transcript; an empty replacement
                    // could erase usage borrowed from it on an earlier scan.
                    if uncertain_roots
                        .iter()
                        .any(|root| may_have_transcript(root, &id))
                    {
                        continue;
                    }
                }
                Err(error) => {
                    // Never replace previously indexed usage with an empty
                    // read; keep the stored row and retry on the next scan.
                    complete = false;
                    tracing::warn!(
                        agent = Agent::Antigravity.slug(),
                        conversation_id = %id,
                        error = %format!("{error:#}"),
                        "Failed to read Antigravity transcript usage"
                    );
                    continue;
                }
            }
            if conversation.messages.is_empty() && conversation.usage.is_empty() {
                continue;
            }
            conversation.source_fingerprint = fingerprint(&conversation);
            winner_paths.insert(id, conversation.source_path.clone());
            conversations.push(conversation);
        }
        if complete {
            sources.winners = winner_paths;
        }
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
                open_summary(&database)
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
                Ok(true) => inventory.push(database, SourceKind::Sqlite, SourceRole::Indexable),
                Ok(false) => {}
                Err(error) => {
                    inventory.complete = false;
                    warn_scan_error(root, &error);
                }
            }
            // Conversation stores are archived even without a summary database.
            let (stores, complete) = conversation_stores(root);
            inventory.complete &= complete;
            for store in stores {
                inventory.push(store, SourceKind::Sqlite, SourceRole::ArchiveOnly);
            }
            match transcript_files(root) {
                Ok(transcripts) => {
                    for (_, transcript) in transcripts {
                        inventory.push(transcript, SourceKind::File, SourceRole::Indexable);
                    }
                }
                Err(error) => {
                    inventory.complete = false;
                    warn_scan_error(root, &format!("{error:#}"));
                }
            }
        }
        Ok(inventory)
    }
}

/// Sorted `conversations/*.db` files (symlinks to files included), and whether
/// the directory was listed without errors. A missing directory is complete.
fn conversation_stores(root: &Path) -> (Vec<PathBuf>, bool) {
    let directory = root.join(CONVERSATIONS_DIR);
    let entries = match std::fs::read_dir(&directory) {
        Ok(entries) => entries,
        Err(error) if matches!(error.kind(), ErrorKind::NotFound | ErrorKind::NotADirectory) => {
            return (Vec::new(), true);
        }
        Err(error) => {
            warn_scan_error(
                root,
                &format!("Could not list {}: {error}", directory.display()),
            );
            return (Vec::new(), false);
        }
    };
    let mut complete = true;
    let mut stores = Vec::new();
    for entry in entries {
        let path = match entry {
            Ok(entry) => entry.path(),
            Err(error) => {
                complete = false;
                warn_scan_error(
                    root,
                    &format!("Could not list {}: {error}", directory.display()),
                );
                continue;
            }
        };
        if path.extension().is_none_or(|extension| extension != "db") {
            continue;
        }
        match is_file(&path) {
            Ok(true) => stores.push(path),
            Ok(false) => {}
            Err(error) => {
                complete = false;
                warn_scan_error(root, &format!("{error:#}"));
            }
        }
    }
    stores.sort();
    (stores, complete)
}

fn is_file(path: &Path) -> Result<bool> {
    Ok(metadata(path)?.is_some_and(|metadata| metadata.is_file()))
}

fn is_dir(path: &Path) -> Result<bool> {
    Ok(metadata(path)?.is_some_and(|metadata| metadata.is_dir()))
}

/// Metadata, `None` when the path (or a parent) does not exist.
fn metadata(path: &Path) -> Result<Option<std::fs::Metadata>> {
    match path.metadata() {
        Ok(metadata) => Ok(Some(metadata)),
        Err(error) if matches!(error.kind(), ErrorKind::NotFound | ErrorKind::NotADirectory) => {
            Ok(None)
        }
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
    let mut connection = open_summary(database)?;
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
        let (has_chunks, conversation) = build_conversation(
            root,
            &row,
            chunks.get(&row.id).map(Vec::as_slice).unwrap_or_default(),
            parents.get(&row.id).map(String::as_str),
            &source_files,
        );
        conversations.push((row.id.clone(), has_chunks, conversation));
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
    source_files: &[SourceFile],
) -> (bool, Conversation) {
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
    // Conversations without text are kept until usage is attached; the scan
    // drops them only when they have neither.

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

    let conversation = Conversation {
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
        host: crate::model::default_host(),
        logical_source_key: None,
        source_digests: Vec::new(),
    };
    (has_chunks, conversation)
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
            &conversation.usage,
        ))
        .expect("Antigravity normalized conversations are serializable"),
    );
    hasher.finalize().to_hex().to_string()
}

/// One root's copy of a conversation competing to be the indexed winner.
struct Candidate {
    rank: (bool, bool),
    root: PathBuf,
    conversation: Conversation,
}

/// `<root>/brain/<id>/.system_generated/logs/transcript.jsonl`, or `None`
/// when the ID is not one plain path component.
fn transcript_path(root: &Path, conversation_id: &str) -> Option<PathBuf> {
    let mut components = Path::new(conversation_id).components();
    match (components.next(), components.next()) {
        (Some(Component::Normal(_)), None) => {}
        _ => return None,
    }
    Some(
        root.join(BRAIN_DIR)
            .join(conversation_id)
            .join(TRANSCRIPT_LOG),
    )
}

/// Usage from the winning root's transcript, else from the first peer root
/// that has one. Copies are never summed.
fn transcript_usage(
    winner: &Path,
    peers: &[PathBuf],
    conversation_id: &str,
) -> Result<Option<(SourceFile, Vec<UsageRecord>)>> {
    let roots = std::iter::once(winner).chain(
        peers
            .iter()
            .map(PathBuf::as_path)
            .filter(|peer| *peer != winner),
    );
    for root in roots {
        let Some(path) = transcript_path(root, conversation_id) else {
            return Ok(None);
        };
        if let Some(found) = read_transcript_usage(&path, conversation_id)? {
            return Ok(Some(found));
        }
    }
    Ok(None)
}

/// The only transcript fields read; content, thinking and tool calls are
/// skipped without being materialized.
#[derive(Debug, Default, Deserialize)]
struct TranscriptStep {
    #[serde(rename = "type")]
    kind: Option<String>,
    step_index: Option<u64>,
    model: Option<String>,
    created_at: Option<String>,
    input_tokens: Option<u64>,
    output_tokens: Option<u64>,
    cache_read_tokens: Option<u64>,
    cache_write_tokens: Option<u64>,
}

impl TranscriptStep {
    fn counters(&self) -> [u64; 4] {
        [
            self.input_tokens.unwrap_or(0),
            self.output_tokens.unwrap_or(0),
            self.cache_read_tokens.unwrap_or(0),
            self.cache_write_tokens.unwrap_or(0),
        ]
    }

    /// Preference among repeated observations of one step.
    fn richness(&self) -> (u64, usize, bool, bool) {
        let counters = self.counters();
        (
            counters
                .iter()
                .fold(0_u64, |total, value| total.saturating_add(*value)),
            counters.iter().filter(|value| **value > 0).count(),
            self.created_at.is_some(),
            self.model.is_some(),
        )
    }
}

/// Read planner-turn usage from one transcript. A missing file is `None`;
/// any other I/O failure is an error so stored usage is not overwritten.
fn read_transcript_usage(
    path: &Path,
    conversation_id: &str,
) -> Result<Option<(SourceFile, Vec<UsageRecord>)>> {
    let file = match File::open(path) {
        Ok(file) => file,
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(None),
        Err(error) => {
            return Err(error).with_context(|| format!("Could not open {}", path.display()));
        }
    };
    let metadata = file
        .metadata()
        .with_context(|| format!("Could not inspect {}", path.display()))?;
    if !metadata.is_file() {
        return Ok(None);
    }
    let source = SourceFile {
        path: path.to_path_buf(),
        mtime: metadata
            .modified()
            .ok()
            .and_then(|time| time.duration_since(std::time::UNIX_EPOCH).ok())
            .map(|duration| duration.as_millis() as i64)
            .unwrap_or(0),
        size: metadata.len(),
    };

    let mut reader = BufReader::new(file);
    let mut line = Vec::new();
    let mut steps = BTreeMap::<u64, TranscriptStep>::new();
    let mut malformed = 0_usize;
    let mut first_malformed_line = None;
    let mut line_number = 0_usize;
    loop {
        line.clear();
        let read = reader
            .read_until(b'\n', &mut line)
            .with_context(|| format!("Could not read {}", path.display()))?;
        if read == 0 {
            break;
        }
        line_number += 1;
        let trimmed = line.trim_ascii();
        if trimmed.is_empty() {
            continue;
        }
        let step = match serde_json::from_slice::<TranscriptStep>(trimmed) {
            Ok(step) => step,
            Err(_) => {
                malformed += 1;
                first_malformed_line.get_or_insert(line_number);
                continue;
            }
        };
        if step.kind.as_deref() != Some(PLANNER_RESPONSE)
            || step.counters().iter().all(|value| *value == 0)
        {
            continue;
        }
        let Some(step_index) = step.step_index else {
            malformed += 1;
            first_malformed_line.get_or_insert(line_number);
            continue;
        };
        match steps.entry(step_index) {
            std::collections::btree_map::Entry::Vacant(entry) => {
                entry.insert(step);
            }
            std::collections::btree_map::Entry::Occupied(mut entry) => {
                if step.richness() > entry.get().richness() {
                    entry.insert(step);
                }
            }
        }
    }
    if malformed > 0 {
        tracing::warn!(
            agent = Agent::Antigravity.slug(),
            path = %path.display(),
            malformed,
            first_line = first_malformed_line.unwrap_or_default(),
            "Skipped malformed Antigravity transcript lines"
        );
    }

    if steps.is_empty() {
        // An empty or user-only log must not shadow a peer's populated one.
        return Ok(None);
    }
    let usage = steps
        .into_iter()
        .map(|(step_index, step)| planner_usage(conversation_id, step_index, step))
        .collect();
    Ok(Some((source, usage)))
}

fn planner_usage(conversation_id: &str, step_index: u64, step: TranscriptStep) -> UsageRecord {
    let [input, output, cache_read, cache_write] = step.counters();
    let mut record = UsageRecord {
        timestamp: step
            .created_at
            .as_deref()
            .and_then(|value| parse_timestamp(&Value::String(value.to_string()))),
        provider: Some(ANTIGRAVITY_PROVIDER.to_string()),
        model: step
            .model
            .map(|model| model.trim().to_string())
            .filter(|model| !model.is_empty()),
        source_event_id: Some(format!(
            "antigravity:{conversation_id}:planner:{step_index}"
        )),
        api_calls: 1,
        // Antigravity's input counter already excludes cache reads.
        input_tokens: input,
        output_tokens: output,
        cache_read_tokens: cache_read,
        cache_write_tokens: cache_write,
        reasoning_tokens: 0,
        total_tokens: normalized_token_total(0, input, output, cache_read, cache_write),
        actual_cost_usd: None,
        estimated_cost_usd: None,
        metadata: UsageMetadata {
            grain: UsageGrain::Event,
            token_semantics: Some(TOKEN_SEMANTICS.to_string()),
            reported_total_tokens: None,
            ..UsageMetadata::default()
        },
    };
    record.enrich_metadata();
    record
}

/// Every `(conversation ID, transcript)` under `<root>/brain`, sorted. A
/// missing brain directory is normal; unreadable directories are errors.
fn transcript_files(root: &Path) -> Result<Vec<(String, PathBuf)>> {
    let brain = root.join(BRAIN_DIR);
    let entries = match std::fs::read_dir(&brain) {
        Ok(entries) => entries,
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(Vec::new()),
        Err(error) => {
            return Err(error).with_context(|| format!("Could not list {}", brain.display()));
        }
    };
    let mut transcripts = Vec::new();
    for entry in entries {
        let entry = entry.with_context(|| format!("Could not list {}", brain.display()))?;
        let directory = entry.path();
        let Some(id) = entry.file_name().to_str().map(str::to_owned) else {
            continue;
        };
        if !is_dir(&directory)? {
            continue;
        }
        let path = directory.join(TRANSCRIPT_LOG);
        if is_file(&path)? {
            transcripts.push((id, path));
        }
    }
    transcripts.sort();
    Ok(transcripts)
}

fn changed_transcript_ids(root: &Path, since_ts: Option<i64>) -> Result<HashSet<String>> {
    Ok(transcript_files(root)?
        .into_iter()
        .filter(|(_, path)| file_modified_since(path, since_ts))
        .map(|(id, _)| id)
        .collect())
}

/// Whether `root` has, or may have, a transcript for this conversation.
fn may_have_transcript(root: &Path, conversation_id: &str) -> bool {
    transcript_path(root, conversation_id).is_some_and(|path| is_file(&path).unwrap_or(true))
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

/// A read-only connection to a summary database.
///
/// Opening a WAL-mode database, even read-only, lets SQLite create `-wal` and
/// `-shm` files beside it, so those databases are read from a private copy
/// instead. Fields drop in order: the connection closes before the copy's
/// directory is removed.
struct SummaryConnection {
    connection: Connection,
    _snapshot: Option<tempfile::TempDir>,
}

impl std::ops::Deref for SummaryConnection {
    type Target = Connection;

    fn deref(&self) -> &Connection {
        &self.connection
    }
}

impl std::ops::DerefMut for SummaryConnection {
    fn deref_mut(&mut self) -> &mut Connection {
        &mut self.connection
    }
}

fn open_summary(path: &Path) -> Result<SummaryConnection> {
    if !is_wal_database(path)? {
        return Ok(SummaryConnection {
            connection: open_read_only(path)?,
            _snapshot: None,
        });
    }
    let snapshot = snapshot_database(path)?;
    let connection = open_read_only(&snapshot.path().join(SUMMARY_DB))?;
    Ok(SummaryConnection {
        connection,
        _snapshot: Some(snapshot),
    })
}

/// Whether the SQLite header marks the file as WAL mode (format versions 2).
fn is_wal_database(path: &Path) -> Result<bool> {
    use std::io::Read;

    let mut header = [0_u8; 20];
    let mut file =
        File::open(path).with_context(|| format!("Could not open {}", path.display()))?;
    match file.read_exact(&mut header) {
        Ok(()) => {
            Ok(header.starts_with(b"SQLite format 3\0") && header[18] == 2 && header[19] == 2)
        }
        Err(error) if error.kind() == ErrorKind::UnexpectedEof => Ok(false),
        Err(error) => Err(error).with_context(|| format!("Could not read {}", path.display())),
    }
}

const SNAPSHOT_ATTEMPTS: usize = 3;

/// Copy the database and its WAL into a private directory. The live `-shm`
/// is not copied: SQLite rebuilds it from the copied WAL. A checkpoint or
/// commit during the copy changes the files' size or mtime, so the copy is
/// retried a few times and then reported as an error.
fn snapshot_database(path: &Path) -> Result<tempfile::TempDir> {
    let wal = sidecar(path, "-wal");
    for _ in 0..SNAPSHOT_ATTEMPTS {
        let before = (file_state(path)?, file_state(&wal)?);
        if before.0.is_none() {
            anyhow::bail!("{} disappeared before it could be copied", path.display());
        }
        let directory = tempfile::Builder::new()
            .prefix("sess-antigravity-")
            .tempdir()
            .context("Could not create an Antigravity snapshot directory")?;
        let copy = directory.path().join(SUMMARY_DB);
        // The WAL goes first: a checkpoint that resets it between the two
        // copies then leaves a newer database, never an older one paired
        // with frames that assume a checkpoint it lacks.
        if before.1.is_some() && !copy_file(&wal, &sidecar(&copy, "-wal"))? {
            continue;
        }
        if !copy_file(path, &copy)? {
            continue;
        }
        if (file_state(path)?, file_state(&wal)?) == before {
            return Ok(directory);
        }
    }
    anyhow::bail!("{} kept changing while it was copied", path.display())
}

/// Copy without the source's permissions; `false` when the source vanished.
fn copy_file(from: &Path, to: &Path) -> Result<bool> {
    let mut source = match File::open(from) {
        Ok(file) => file,
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(false),
        Err(error) => {
            return Err(error).with_context(|| format!("Could not open {}", from.display()));
        }
    };
    let mut target =
        File::create(to).with_context(|| format!("Could not create {}", to.display()))?;
    std::io::copy(&mut source, &mut target)
        .with_context(|| format!("Could not copy {}", from.display()))?;
    Ok(true)
}

fn file_state(path: &Path) -> Result<Option<(u64, std::time::SystemTime)>> {
    let Some(metadata) = metadata(path)? else {
        return Ok(None);
    };
    let modified = metadata
        .modified()
        .with_context(|| format!("Could not inspect {}", path.display()))?;
    Ok(Some((metadata.len(), modified)))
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
        let transcript = write_transcript(&root, "a", &[]);
        std::fs::create_dir_all(root.join("brain/no-log")).unwrap();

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
                (transcript, SourceRole::Indexable),
            ]
        );
    }

    fn directory_listing(dir: &Path) -> Vec<String> {
        let mut names: Vec<_> = std::fs::read_dir(dir)
            .unwrap()
            .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        names.sort();
        names
    }

    #[test]
    fn wal_summary_reads_create_no_source_side_files() {
        let home = TempDir::new().unwrap();
        let root = home.path().join("profile");
        let db = summary_db(&root, false);
        db.pragma_update(None, "journal_mode", "WAL").unwrap();
        insert_summary(&db, "c1");
        // Closing the last connection checkpoints and removes the sidecars,
        // leaving a WAL-mode database alone in its directory.
        drop(db);
        let database = root.join(SUMMARY_DB);
        assert!(is_wal_database(&database).unwrap());
        let listing = directory_listing(&root);
        assert_eq!(listing, [SUMMARY_DB]);
        let bytes = std::fs::read(&database).unwrap();

        let connector = connector_for(home.path());
        let scan = connector.scan(std::slice::from_ref(&root), None).unwrap();
        assert!(scan.complete);
        assert_eq!(scan.len(), 1);
        let fresh = connector_for(home.path());
        assert!(fresh.source_exists(&scan[0].source_path).unwrap());
        assert_eq!(
            fresh
                .inventory(std::slice::from_ref(&root))
                .unwrap()
                .entries
                .len(),
            1
        );

        assert_eq!(directory_listing(&root), listing);
        assert_eq!(std::fs::read(&database).unwrap(), bytes);
    }

    #[test]
    fn live_wal_commits_are_read_from_a_private_copy() {
        let home = TempDir::new().unwrap();
        let root = home.path().join("profile");
        let db = summary_db(&root, false);
        db.pragma_update(None, "journal_mode", "WAL").unwrap();
        db.pragma_update(None, "wal_autocheckpoint", 0).unwrap();
        insert_summary(&db, "committed-in-wal");
        let database = root.join(SUMMARY_DB);
        let wal = sidecar(&database, "-wal");
        assert!(std::fs::metadata(&wal).unwrap().len() > 0);
        let listing = directory_listing(&root);
        let (db_bytes, wal_bytes) = (
            std::fs::read(&database).unwrap(),
            std::fs::read(&wal).unwrap(),
        );

        let scan = connector_for(home.path())
            .scan(std::slice::from_ref(&root), None)
            .unwrap();
        assert!(scan.complete);
        assert_eq!(scan[0].external_id.as_deref(), Some("committed-in-wal"));

        assert_eq!(directory_listing(&root), listing);
        assert_eq!(std::fs::read(&database).unwrap(), db_bytes);
        assert_eq!(std::fs::read(&wal).unwrap(), wal_bytes);
    }

    #[test]
    fn snapshot_is_removed_with_its_connection() {
        let home = TempDir::new().unwrap();
        let root = home.path().join("profile");
        let db = summary_db(&root, false);
        db.pragma_update(None, "journal_mode", "WAL").unwrap();
        insert_summary(&db, "c1");

        let connection = open_summary(&root.join(SUMMARY_DB)).unwrap();
        let snapshot = connection._snapshot.as_ref().unwrap().path().to_path_buf();
        assert!(!snapshot.starts_with(&root));
        assert!(snapshot.join(SUMMARY_DB).is_file());
        assert_eq!(read_ids(&connection).unwrap(), HashSet::from(["c1".into()]));
        drop(connection);
        assert!(!snapshot.exists());

        // Rollback-journal databases are read in place.
        let plain = home.path().join("plain");
        drop(summary_db(&plain, false));
        assert!(
            open_summary(&plain.join(SUMMARY_DB))
                .unwrap()
                ._snapshot
                .is_none()
        );
        assert_eq!(directory_listing(&plain), [SUMMARY_DB]);
    }

    #[test]
    fn inventory_lists_archive_only_conversation_stores() {
        let home = TempDir::new().unwrap();
        let root = home.path().join(".gemini/antigravity-ide");
        std::fs::create_dir_all(root.join("conversations")).unwrap();
        std::fs::write(root.join("conversations/a.db"), b"").unwrap();

        let connector = connector_for(home.path());
        assert_eq!(connector.default_roots(), std::slice::from_ref(&root));
        let scan = connector.scan(&connector.default_roots(), None).unwrap();
        assert!(scan.complete);
        assert!(scan.is_empty());
        let inventory = connector.inventory(std::slice::from_ref(&root)).unwrap();
        assert!(inventory.complete);
        let entries: Vec<_> = inventory
            .entries
            .iter()
            .map(|entry| (entry.path.clone(), entry.role))
            .collect();
        assert_eq!(
            entries,
            [(root.join("conversations/a.db"), SourceRole::ArchiveOnly)]
        );
    }

    #[cfg(unix)]
    #[test]
    fn inventory_lists_only_files_and_marks_unreadable_entries_incomplete() {
        let home = TempDir::new().unwrap();
        let root = home.path().join("profile");
        let stores = root.join("conversations");
        drop(summary_db(&root, false));
        std::fs::create_dir_all(stores.join("directory.db")).unwrap();
        std::fs::write(home.path().join("elsewhere.db"), b"").unwrap();
        std::os::unix::fs::symlink(home.path().join("elsewhere.db"), stores.join("linked.db"))
            .unwrap();
        std::fs::write(stores.join("real.db"), b"").unwrap();
        let connector = connector_for(home.path());

        let inventory = connector.inventory(std::slice::from_ref(&root)).unwrap();
        assert!(inventory.complete);
        let paths: Vec<_> = inventory
            .entries
            .iter()
            .map(|entry| entry.path.clone())
            .collect();
        assert_eq!(
            paths,
            [
                root.join(SUMMARY_DB),
                stores.join("linked.db"),
                stores.join("real.db")
            ]
        );

        // ELOOP is a metadata failure even when tests run as root.
        std::os::unix::fs::symlink("looped.db", stores.join("looped.db")).unwrap();
        let inventory = connector.inventory(std::slice::from_ref(&root)).unwrap();
        assert!(!inventory.complete);
        assert_eq!(inventory.entries.len(), 3);
    }

    #[cfg(unix)]
    #[test]
    fn unlistable_conversation_directory_marks_inventory_incomplete() {
        let home = TempDir::new().unwrap();
        let root = home.path().join("profile");
        drop(summary_db(&root, false));
        std::os::unix::fs::symlink("conversations", root.join("conversations")).unwrap();

        let inventory = connector_for(home.path())
            .inventory(std::slice::from_ref(&root))
            .unwrap();
        assert!(!inventory.complete);
        assert_eq!(inventory.entries.len(), 1);
    }

    fn write_transcript(root: &Path, id: &str, lines: &[&str]) -> PathBuf {
        let path = transcript_path(root, id).unwrap();
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&path, lines.join("\n")).unwrap();
        path
    }

    fn planner(step: u64, model: &str, input: u64, read: u64, output: u64) -> String {
        format!(
            r#"{{"step_index":{step},"source":"MODEL","type":"PLANNER_RESPONSE","status":"DONE","created_at":"2026-11-18T04:32:{step:02}Z","model":"{model}","input_tokens":{input},"cache_read_tokens":{read},"output_tokens":{output},"thinking":"…","tool_calls":[{{"name":"x"}}]}}"#
        )
    }

    #[test]
    fn transcript_planner_turns_become_usage_events() {
        let home = TempDir::new().unwrap();
        let root = home.path().join(".gemini/antigravity-cli");
        insert_summary(&summary_db(&root, false), "c1");
        let first = planner(1, "gemini-4-neon-high", 10_018, 0, 293);
        let repeated_poor = planner(3, "gemini-4-neon-high", 1, 0, 0);
        let repeated_rich = planner(3, "gemini-4-neon-high", 2_700, 7_981, 88);
        let canceled = r#"{"step_index":5,"type":"PLANNER_RESPONSE","status":"CANCELED","created_at":"2026-11-18T04:33:00Z","input_tokens":40,"cache_read_tokens":9000,"output_tokens":0}"#;
        let transcript = write_transcript(
            &root,
            "c1",
            &[
                r#"{"step_index":0,"source":"USER_EXPLICIT","type":"USER_INPUT","status":"DONE","created_at":"2026-11-18T04:32:00Z","content":"hi"}"#,
                &repeated_poor,
                "",
                "{not json",
                canceled,
                &repeated_rich,
                r#"{"step_index":7,"type":"PLANNER_RESPONSE","status":"ERROR","input_tokens":0,"cache_read_tokens":0,"output_tokens":0}"#,
                r#"{"step_index":8,"type":"GENERIC","input_tokens":5}"#,
                &first,
            ],
        );

        let connector = connector_for(home.path());
        let scan = connector.scan(std::slice::from_ref(&root), None).unwrap();
        assert!(scan.complete);
        let conversation = &scan[0];
        let steps: Vec<_> = conversation
            .usage
            .iter()
            .map(|usage| usage.source_event_id.as_deref().unwrap())
            .collect();
        assert_eq!(
            steps,
            vec![
                "antigravity:c1:planner:1",
                "antigravity:c1:planner:3",
                "antigravity:c1:planner:5",
            ]
        );
        let rich = &conversation.usage[1];
        assert_eq!(
            rich.input_tokens, 2_700,
            "input already excludes cache reads"
        );
        assert_eq!(rich.cache_read_tokens, 7_981);
        assert_eq!(rich.cache_write_tokens, 0);
        assert_eq!(rich.output_tokens, 88);
        assert_eq!(rich.total_tokens, 2_700 + 7_981 + 88);
        assert_eq!(rich.api_calls, 1);
        assert_eq!(rich.provider.as_deref(), Some(ANTIGRAVITY_PROVIDER));
        assert_eq!(rich.model.as_deref(), Some("gemini-4-neon-high"));
        assert_eq!(rich.metadata.grain, UsageGrain::Event);
        assert_eq!(
            rich.metadata.token_semantics.as_deref(),
            Some(TOKEN_SEMANTICS)
        );
        assert_eq!(rich.metadata.reported_total_tokens, None);
        assert_eq!(rich.metadata.provider_family.as_deref(), Some("google"));
        assert_eq!(rich.metadata.model_family.as_deref(), Some("gemini"));
        assert_eq!(rich.metadata.request_attempts, 1);
        assert_eq!(
            rich.metadata.component_total_tokens,
            Some(rich.total_tokens)
        );
        assert_eq!(
            rich.timestamp,
            parse_timestamp(&Value::String("2026-11-18T04:32:03Z".into()))
        );
        let canceled = &conversation.usage[2];
        assert_eq!(canceled.cache_read_tokens, 9_000);
        assert_eq!(canceled.model, None);
        assert!(
            conversation
                .source_files
                .iter()
                .any(|file| file.path == transcript)
        );
        assert_eq!(connector.parser_revision(), Some("4"));
    }

    #[test]
    fn usage_changes_the_fingerprint() {
        let home = TempDir::new().unwrap();
        let root = home.path().join("profile");
        insert_summary(&summary_db(&root, false), "c1");
        let connector = connector_for(home.path());
        let roots = [root.clone()];
        let without = connector.scan(&roots, None).unwrap()[0]
            .source_fingerprint
            .clone();
        write_transcript(&root, "c1", &[&planner(1, "m", 10, 0, 1)]);
        let with = connector.scan(&roots, None).unwrap()[0]
            .source_fingerprint
            .clone();
        write_transcript(&root, "c1", &[&planner(1, "m", 11, 0, 1)]);
        let changed = connector.scan(&roots, None).unwrap()[0]
            .source_fingerprint
            .clone();
        assert_ne!(without, with);
        assert_ne!(with, changed);
    }

    #[test]
    fn usage_only_conversations_are_kept_without_messages() {
        let home = TempDir::new().unwrap();
        let root = home.path().join("profile");
        let db = summary_db(&root, false);
        db.execute_batch(
            r#"INSERT INTO conversation_summaries VALUES
              ('quiet','','<t3_code_instructions>',1,'2026-11-15 08:00:00+00:00','[]','', ''),
              ('empty','','',1,'2026-11-15 08:00:00+00:00','[]','', '');"#,
        )
        .unwrap();
        write_transcript(&root, "quiet", &[&planner(1, "m", 10, 0, 1)]);
        let scan = connector_for(home.path()).scan(&[root], None).unwrap();
        assert_eq!(scan.len(), 1);
        assert_eq!(scan[0].external_id.as_deref(), Some("quiet"));
        assert!(scan[0].messages.is_empty());
        assert_eq!(scan[0].usage.len(), 1);
    }

    #[test]
    fn incremental_scan_reparses_when_only_a_transcript_changes() {
        use std::fs::{File, FileTimes};
        use std::time::{Duration, SystemTime};

        let home = TempDir::new().unwrap();
        let root = home.path().join("profile");
        insert_summary(&summary_db(&root, false), "c1");
        let old_time =
            FileTimes::new().set_modified(SystemTime::UNIX_EPOCH + Duration::from_secs(10));
        let transcript = write_transcript(&root, "c1", &[&planner(1, "m", 10, 0, 1)]);
        File::open(root.join(SUMMARY_DB))
            .unwrap()
            .set_times(old_time)
            .unwrap();
        File::options()
            .append(true)
            .open(&transcript)
            .unwrap()
            .set_times(old_time)
            .unwrap();

        let connector = connector_for(home.path());
        let roots = [root];
        let since = Some(20_000);
        assert!(connector.scan(&roots, since).unwrap().is_empty());

        std::fs::write(
            &transcript,
            planner(1, "m", 10, 0, 1) + "\n" + &planner(3, "m", 5, 9, 1),
        )
        .unwrap();
        let scan = connector.scan(&roots, since).unwrap();
        assert!(scan.complete);
        assert_eq!(scan.len(), 1);
        assert_eq!(scan[0].usage.len(), 2);
    }

    #[cfg(unix)]
    #[test]
    fn unreadable_transcript_marks_scan_incomplete_and_skips_the_row() {
        let home = TempDir::new().unwrap();
        let root = home.path().join("profile");
        let db = summary_db(&root, false);
        insert_summary(&db, "broken");
        insert_summary(&db, "healthy");
        let path = transcript_path(&root, "broken").unwrap();
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        // ELOOP is a read failure even when tests run as root.
        std::os::unix::fs::symlink("transcript.jsonl", &path).unwrap();

        let scan = connector_for(home.path()).scan(&[root], None).unwrap();
        assert!(!scan.complete);
        assert_eq!(scan.len(), 1);
        assert_eq!(scan[0].external_id.as_deref(), Some("healthy"));
    }

    #[test]
    fn winning_root_borrows_usage_from_a_peer_without_summing() {
        let home = TempDir::new().unwrap();
        let first = home.path().join("first");
        let second = home.path().join("second");
        let third = home.path().join("third");
        insert_summary(&summary_db(&first, false), "shared");
        insert_summary(&summary_db(&second, false), "shared");
        insert_summary(&summary_db(&third, false), "shared");
        write_transcript(&second, "shared", &[&planner(1, "m", 10, 0, 1)]);
        write_transcript(&third, "shared", &[&planner(1, "m", 99, 0, 1)]);

        let scan = connector_for(home.path())
            .scan(&[first.clone(), second.clone(), third], None)
            .unwrap();
        assert_eq!(scan.len(), 1);
        assert_eq!(
            scan[0].source_path,
            database_source_path(&first, Agent::Antigravity, "shared")
        );
        assert_eq!(scan[0].usage.len(), 1);
        assert_eq!(scan[0].usage[0].input_tokens, 10);
        assert!(
            scan[0]
                .source_files
                .iter()
                .any(|file| file.path == transcript_path(&second, "shared").unwrap())
        );
    }

    #[test]
    fn transcript_paths_reject_non_component_ids() {
        let root = Path::new("/root");
        assert!(transcript_path(root, "../escape").is_none());
        assert!(transcript_path(root, "a/b").is_none());
        assert!(transcript_path(root, "").is_none());
        assert_eq!(
            transcript_path(root, "c1").unwrap(),
            PathBuf::from("/root/brain/c1/.system_generated/logs/transcript.jsonl")
        );
    }

    #[test]
    fn empty_winning_transcript_does_not_shadow_a_peer() {
        let home = TempDir::new().unwrap();
        let first = home.path().join("first");
        let second = home.path().join("second");
        insert_summary(&summary_db(&first, false), "shared");
        insert_summary(&summary_db(&second, false), "shared");
        write_transcript(
            &first,
            "shared",
            &[r#"{"step_index":0,"type":"USER_INPUT","content":"hi"}"#],
        );
        write_transcript(&second, "shared", &[&planner(1, "m", 10, 0, 1)]);

        let scan = connector_for(home.path())
            .scan(&[first.clone(), second.clone()], None)
            .unwrap();
        assert_eq!(scan.len(), 1);
        assert_eq!(
            scan[0].source_path,
            database_source_path(&first, Agent::Antigravity, "shared")
        );
        assert_eq!(scan[0].usage.len(), 1);
        assert!(
            scan[0]
                .source_files
                .iter()
                .any(|file| file.path == transcript_path(&second, "shared").unwrap())
        );
    }

    #[cfg(unix)]
    #[test]
    fn alias_roots_keep_their_own_brain_directories() {
        let home = TempDir::new().unwrap();
        let first = home.path().join("first");
        let alias = home.path().join("alias");
        insert_summary(&summary_db(&first, false), "shared");
        std::fs::create_dir_all(&alias).unwrap();
        std::os::unix::fs::symlink(first.join(SUMMARY_DB), alias.join(SUMMARY_DB)).unwrap();
        write_transcript(&alias, "shared", &[&planner(1, "m", 10, 0, 1)]);

        let scan = connector_for(home.path())
            .scan(&[first, alias], None)
            .unwrap();
        assert_eq!(scan.len(), 1);
        assert_eq!(scan[0].usage.len(), 1);
    }

    #[cfg(unix)]
    #[test]
    fn unreadable_peer_summaries_do_not_clear_borrowed_usage() {
        let home = TempDir::new().unwrap();
        let healthy = home.path().join("healthy");
        let broken = home.path().join("broken");
        let db = summary_db(&healthy, false);
        insert_summary(&db, "shared");
        insert_summary(&db, "other");
        std::fs::create_dir_all(&broken).unwrap();
        // ELOOP is a metadata failure even when tests run as root.
        std::os::unix::fs::symlink(SUMMARY_DB, broken.join(SUMMARY_DB)).unwrap();
        write_transcript(&broken, "shared", &[&planner(1, "m", 10, 0, 1)]);

        let scan = connector_for(home.path())
            .scan(&[healthy, broken], None)
            .unwrap();
        assert!(!scan.complete);
        let ids: Vec<_> = scan
            .iter()
            .map(|conversation| conversation.external_id.as_deref().unwrap())
            .collect();
        assert_eq!(ids, vec!["other"]);
    }

    #[test]
    fn incremental_transcript_changes_rebuild_only_those_conversations() {
        use std::fs::{File, FileTimes};
        use std::time::{Duration, SystemTime};

        let home = TempDir::new().unwrap();
        let root = home.path().join("profile");
        let db = summary_db(&root, false);
        insert_summary(&db, "c1");
        insert_summary(&db, "c2");
        let old_time =
            FileTimes::new().set_modified(SystemTime::UNIX_EPOCH + Duration::from_secs(10));
        let mut transcripts = Vec::new();
        for id in ["c1", "c2"] {
            let path = write_transcript(&root, id, &[&planner(1, "m", 10, 0, 1)]);
            File::options()
                .append(true)
                .open(&path)
                .unwrap()
                .set_times(old_time)
                .unwrap();
            transcripts.push(path);
        }
        File::open(root.join(SUMMARY_DB))
            .unwrap()
            .set_times(old_time)
            .unwrap();

        let connector = connector_for(home.path());
        let roots = [root];
        let since = Some(20_000);
        assert!(connector.scan(&roots, since).unwrap().is_empty());

        std::fs::write(
            &transcripts[1],
            planner(1, "m", 10, 0, 1) + "\n" + &planner(3, "m", 5, 9, 1),
        )
        .unwrap();
        let scan = connector.scan(&roots, since).unwrap();
        assert!(scan.complete);
        assert_eq!(scan.len(), 1);
        assert_eq!(scan[0].external_id.as_deref(), Some("c2"));
        assert_eq!(scan[0].usage.len(), 2);
        assert!(
            connector
                .source_exists(&database_source_path(&roots[0], Agent::Antigravity, "c1"))
                .unwrap()
        );
    }
}
