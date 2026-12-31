use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::Result;
use base64::Engine;
use serde_json::Value;

use crate::model::{Agent, Conversation, Role, SourceFile, parse_timestamp};

/// Conversations returned by one connector scan plus whether every discovered
/// source was read successfully. Partial rows remain useful, but an incomplete
/// scan must not advance migration/freshness cursors.
#[derive(Debug)]
pub struct ConnectorScan {
    pub conversations: Vec<Conversation>,
    pub complete: bool,
}

impl ConnectorScan {
    pub fn new(conversations: Vec<Conversation>, complete: bool) -> Self {
        Self {
            conversations,
            complete,
        }
    }

    fn visit(self, visitor: &mut dyn FnMut(Conversation) -> Result<()>) -> Result<ScanSummary> {
        let summary = ScanSummary {
            conversations: self.conversations.len(),
            complete: self.complete,
        };
        for conversation in self {
            visitor(conversation)?;
        }
        Ok(summary)
    }
}

/// Outcome of a scan without its conversation bodies. Connectors report
/// discovery and parse-error details through their existing scan telemetry.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ScanSummary {
    pub conversations: usize,
    pub complete: bool,
}

/// Session IDs currently held by each physical store under a connector's
/// roots. Used by receipt indexing to notice sessions removed from a
/// targeted store but still present in a sibling store.
#[derive(Debug, Default, Clone)]
pub struct StoreSessionInventory {
    pub complete: bool,
    /// True when this inventory came from a full scan of every store.
    pub full_scan: bool,
    pub stores: HashMap<PathBuf, HashSet<String>>,
    /// Untargeted stores that contributed copies to targeted shared-session
    /// merges; their membership is added positively without deleting history.
    pub contributed: HashMap<PathBuf, HashSet<String>>,
}

impl std::ops::Deref for ConnectorScan {
    type Target = [Conversation];

    fn deref(&self) -> &Self::Target {
        &self.conversations
    }
}

impl IntoIterator for ConnectorScan {
    type Item = Conversation;
    type IntoIter = std::vec::IntoIter<Conversation>;

    fn into_iter(self) -> Self::IntoIter {
        self.conversations.into_iter()
    }
}

/// How a discovered source is stored.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum SourceKind {
    /// A regular file, copied as bytes.
    File,
    /// A live SQLite database, which must be copied with a WAL-safe method.
    Sqlite,
}

/// Why a discovered source matters.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum SourceRole {
    /// Parsed into conversations.
    Indexable,
    /// Read to enrich conversations (metadata), not parsed on its own.
    Auxiliary,
    /// Not indexed today but worth preserving.
    ArchiveOnly,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct InventoryEntry {
    pub path: PathBuf,
    pub kind: SourceKind,
    pub role: SourceRole,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum RootOrigin {
    Default,
    Env,
    S2codeManifest,
    Glob,
    /// Registered explicitly, e.g. by a source home's `roots.json`.
    Explicit,
}

impl RootOrigin {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Default => "default",
            Self::Env => "env",
            Self::S2codeManifest => "s2code-manifest",
            Self::Glob => "glob",
            Self::Explicit => "explicit",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct SourceRoot {
    pub path: PathBuf,
    pub origin: RootOrigin,
}

impl SourceRoot {
    pub fn new(path: PathBuf, origin: RootOrigin) -> Self {
        Self { path, origin }
    }
}

impl AsRef<Path> for SourceRoot {
    fn as_ref(&self) -> &Path {
        &self.path
    }
}

pub(crate) fn root_paths(roots: impl IntoIterator<Item = SourceRoot>) -> Vec<PathBuf> {
    roots.into_iter().map(|root| root.path).collect()
}

/// Every source a connector would read under the given roots, discovered with
/// the same code that indexing uses but without parsing anything.
#[derive(Debug, Default)]
pub struct SourceInventory {
    pub entries: Vec<InventoryEntry>,
    pub complete: bool,
}

impl SourceInventory {
    pub fn push(&mut self, path: PathBuf, kind: SourceKind, role: SourceRole) {
        self.entries.push(InventoryEntry { path, kind, role });
    }
}

/// Run a connector's file discovery with a predicate that records every
/// candidate and declines to parse it.
pub(crate) fn inventory_files(
    discover: impl FnOnce(&dyn Fn(&Path) -> Result<bool>) -> Result<ConnectorScan>,
) -> Result<SourceInventory> {
    let found = std::cell::RefCell::new(Vec::new());
    let scan = discover(&|path| {
        found.borrow_mut().push(path.to_path_buf());
        Ok(false)
    })?;
    let mut inventory = SourceInventory {
        entries: Vec::new(),
        complete: scan.complete,
    };
    for path in found.into_inner() {
        inventory.push(path, SourceKind::File, SourceRole::Indexable);
    }
    Ok(inventory)
}

/// Action to take when a file fails to parse.
#[derive(Debug, Clone, Copy, Default)]
pub enum ErrorAction {
    #[default]
    Skip, // Log warning and continue (default)
    Fail,      // Stop entire scan immediately
    SkipAgent, // Skip remaining files for this agent
}

/// Connector trait for scanning agent session files.
pub trait Connector: Send + Sync {
    /// Agent this connector handles.
    fn agent(&self) -> Agent;

    /// Check if this agent's session files exist on this system.
    fn detect(&self) -> bool;

    /// Default root paths to scan.
    fn default_roots(&self) -> Vec<PathBuf>;

    /// Roots and the discovery rule that supplied each one.
    fn roots_with_origin(&self) -> Vec<SourceRoot> {
        self.default_roots()
            .into_iter()
            .map(|path| SourceRoot::new(path, RootOrigin::Default))
            .collect()
    }

    /// Scan session files and return normalized conversations.
    /// `since_ts` is a best-effort incremental hint.
    fn scan(&self, roots: &[PathBuf], since_ts: Option<i64>) -> Result<ConnectorScan>;

    /// Visit normalized conversations in scan order. Implementations that
    /// stream must stop and return the visitor's error immediately; it is not
    /// a source parse error. `Ok` may report an incomplete scan with useful rows.
    fn scan_streaming(
        &self,
        roots: &[PathBuf],
        since_ts: Option<i64>,
        visitor: &mut dyn FnMut(Conversation) -> Result<()>,
    ) -> Result<ScanSummary> {
        self.scan(roots, since_ts)?.visit(visitor)
    }

    /// Recover source paths that are not yet indexed even when their mtimes
    /// predate the incremental cursor. File-backed connectors can override
    /// this to cheaply inventory their roots and parse only unknown sources.
    ///
    /// `since_ts` is the same cursor used by the ordinary incremental scan.
    /// Implementations should ignore paths that the ordinary scan would have
    /// selected, avoiding duplicate parsing. The callback must be consulted
    /// using the connector's canonical `Conversation::source_path`.
    fn scan_unindexed_sources(
        &self,
        _roots: &[PathBuf],
        _since_ts: Option<i64>,
        _is_indexed: &dyn Fn(&Path) -> Result<bool>,
    ) -> Result<ConnectorScan> {
        Ok(ConnectorScan::new(Vec::new(), true))
    }

    /// Streaming counterpart to [`Self::scan_unindexed_sources`], with the
    /// same visitor contract as [`Self::scan_streaming`].
    fn scan_unindexed_sources_streaming(
        &self,
        roots: &[PathBuf],
        since_ts: Option<i64>,
        is_indexed: &dyn Fn(&Path) -> Result<bool>,
        visitor: &mut dyn FnMut(Conversation) -> Result<()>,
    ) -> Result<ScanSummary> {
        self.scan_unindexed_sources(roots, since_ts, is_indexed)?
            .visit(visitor)
    }

    /// Directories outside `roots` a scan of `roots` also reads, so a source
    /// home can check them for escaping links before scanning.
    fn auxiliary_read_roots(&self, _roots: &[PathBuf]) -> Vec<PathBuf> {
        Vec::new()
    }

    /// Visit only conversations read from `targets`, files under `roots`
    /// named by archive receipts. File-backed connectors override this to
    /// parse just those files. The default parses every source under
    /// `roots` and keeps conversations that read a target, which is correct
    /// for connectors whose conversations span several files.
    fn scan_paths_streaming(
        &self,
        roots: &[PathBuf],
        targets: &HashSet<PathBuf>,
        visitor: &mut dyn FnMut(Conversation) -> Result<()>,
    ) -> Result<ScanSummary> {
        let mut conversations = 0;
        let summary = self.scan_streaming(roots, None, &mut |conversation| {
            let touched = targets.contains(&conversation.source_path)
                || conversation
                    .source_files
                    .iter()
                    .any(|file| targets.contains(&file.path));
            if touched {
                conversations += 1;
                visitor(conversation)?;
            }
            Ok(())
        })?;
        Ok(ScanSummary {
            conversations,
            complete: summary.complete,
        })
    }

    /// Streaming scan that also returns the per-store session inventory
    /// observed while scanning. Connectors without multi-store sessions
    /// return `None`.
    fn scan_streaming_tracked(
        &self,
        roots: &[PathBuf],
        since_ts: Option<i64>,
        visitor: &mut dyn FnMut(Conversation) -> Result<()>,
    ) -> Result<(ScanSummary, Option<StoreSessionInventory>)> {
        Ok((self.scan_streaming(roots, since_ts, visitor)?, None))
    }

    /// Targeted scan that also receives prior store membership for sessions
    /// that may have been removed from a targeted store since the last scan.
    /// Returns the freshly observed store inventory when tracked.
    fn scan_paths_streaming_tracked(
        &self,
        roots: &[PathBuf],
        targets: &HashSet<PathBuf>,
        _previous_store_sessions: &HashMap<PathBuf, HashSet<String>>,
        visitor: &mut dyn FnMut(Conversation) -> Result<()>,
    ) -> Result<(ScanSummary, Option<StoreSessionInventory>)> {
        Ok((self.scan_paths_streaming(roots, targets, visitor)?, None))
    }

    /// Revision of the connector's normalized output format. Bumping this
    /// requests one full source rescan so existing rows can be migrated.
    fn parser_revision(&self) -> Option<&'static str> {
        None
    }

    /// Check whether an indexed source still exists. File-backed connectors
    /// use the filesystem directly; database-backed connectors override this
    /// for their virtual per-session source paths.
    fn source_exists(&self, path: &Path) -> Result<bool> {
        Ok(path.try_exists()?)
    }

    /// Every source this connector would read under `roots`, without parsing.
    fn inventory(&self, roots: &[PathBuf]) -> Result<SourceInventory>;

    /// Error handling policy for this connector.
    fn on_parse_error(&self, _path: &Path, _error: &anyhow::Error) -> ErrorAction {
        ErrorAction::Skip
    }
}

/// Check if a file was modified since the given timestamp.
pub fn file_modified_since(path: &Path, since_ts: Option<i64>) -> bool {
    if since_ts.is_none() {
        return true;
    }
    let since = since_ts.unwrap();

    if let Ok(metadata) = std::fs::metadata(path) {
        if let Ok(mtime) = metadata.modified() {
            if let Ok(duration) = mtime.duration_since(std::time::UNIX_EPOCH) {
                let mtime_millis = duration.as_millis() as i64;
                return mtime_millis >= since;
            }
        }
    }
    // If we can't determine mtime, include the file
    true
}

/// Get source file info for a path.
pub fn source_file(path: &Path) -> Option<SourceFile> {
    if let Ok(metadata) = std::fs::metadata(path) {
        let mtime = metadata
            .modified()
            .ok()
            .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
            .map(|d| d.as_millis() as i64)
            .unwrap_or(0);

        Some(SourceFile {
            path: path.to_path_buf(),
            mtime,
            size: metadata.len(),
        })
    } else {
        None
    }
}

/// Read the first non-negative integer found at one of the JSON pointers.
pub fn json_u64(value: &Value, pointers: &[&str]) -> u64 {
    pointers
        .iter()
        .find_map(|pointer| {
            let value = value.pointer(pointer)?;
            value
                .as_u64()
                .or_else(|| value.as_i64().and_then(|number| number.try_into().ok()))
        })
        .unwrap_or(0)
}

/// Read the first finite number found at one of the JSON pointers.
pub fn json_f64(value: &Value, pointers: &[&str]) -> Option<f64> {
    pointers
        .iter()
        .find_map(|pointer| value.pointer(pointer).and_then(Value::as_f64))
        .filter(|number| number.is_finite())
}

pub fn normalized_token_total(
    reported: u64,
    input: u64,
    output: u64,
    cache_read: u64,
    cache_write: u64,
) -> u64 {
    if reported > 0 {
        reported
    } else {
        input
            .saturating_add(output)
            .saturating_add(cache_read)
            .saturating_add(cache_write)
    }
}

/// Flatten content from various JSON structures.
pub fn flatten_json_content(val: &Value) -> String {
    match val {
        Value::String(s) => s.clone(),
        Value::Array(arr) => arr
            .iter()
            .filter_map(|v| {
                if let Value::Object(obj) = v {
                    // Handle content blocks from various agents
                    obj.get("text")
                        .and_then(|t| t.as_str())
                        .map(|s| s.to_string())
                        .or_else(|| {
                            obj.get("thinking")
                                .and_then(|t| t.as_str())
                                .map(|s| s.to_string())
                        })
                        .or_else(|| {
                            // Handle nested content
                            if let Some(content) = obj.get("content") {
                                Some(flatten_json_content(content))
                            } else {
                                None
                            }
                        })
                } else if let Value::String(s) = v {
                    Some(s.clone())
                } else {
                    None
                }
            })
            .collect::<Vec<_>>()
            .join("\n"),
        Value::Object(obj) => obj
            .get("text")
            .or_else(|| obj.get("content"))
            .or_else(|| obj.get("message"))
            .map(flatten_json_content)
            .unwrap_or_default(),
        _ => String::new(),
    }
}

/// Extract role from a string value.
pub fn parse_role(s: &str) -> Option<Role> {
    match s.to_lowercase().as_str() {
        "user" => Some(Role::User),
        "assistant" => Some(Role::Assistant),
        "tool" | "toolresult" | "tool_result" => Some(Role::Tool),
        "system" => Some(Role::System),
        _ => None,
    }
}

/// Get the home directory path.
pub fn home_dir() -> Option<PathBuf> {
    dirs::home_dir()
}

const DATABASE_SOURCE_MARKER: &str = ".sess-db-sources";

/// Build a stable, unique source key for a conversation stored as one row in a
/// shared database. The key is intentionally virtual: `Connector::source_exists`
/// resolves it back to the database and session row.
pub fn database_source_path(root: &Path, agent: Agent, external_id: &str) -> PathBuf {
    let encoded = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(external_id);
    root.join(DATABASE_SOURCE_MARKER)
        .join(agent.slug())
        .join(encoded)
}

/// Decode a virtual database source key for the expected agent.
pub fn parse_database_source_path(path: &Path, agent: Agent) -> Option<(PathBuf, String)> {
    let components: Vec<_> = path.components().collect();
    let marker = components
        .iter()
        .position(|part| part.as_os_str() == DATABASE_SOURCE_MARKER)?;
    if components.get(marker + 1)?.as_os_str() != agent.slug() || marker + 3 != components.len() {
        return None;
    }

    let mut root = PathBuf::new();
    for part in &components[..marker] {
        root.push(part.as_os_str());
    }
    let encoded = components[marker + 2].as_os_str().to_str()?;
    let decoded = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(encoded)
        .ok()?;
    Some((root, String::from_utf8(decoded).ok()?))
}

/// Return all available connectors.
pub fn all_connectors() -> Vec<Box<dyn Connector>> {
    vec![
        Box::new(crate::connectors::antigravity::AntigravityConnector::new()),
        Box::new(crate::connectors::claude_code::ClaudeCodeConnector::new()),
        Box::new(crate::connectors::codex::CodexConnector::new()),
        Box::new(crate::connectors::cursor::CursorConnector::new()),
        Box::new(crate::connectors::pi_agent::PiFamilyConnector::factory()),
        Box::new(crate::connectors::hermes::HermesConnector::new()),
        Box::new(crate::connectors::pi_agent::PiFamilyConnector::oh_my_pi()),
        Box::new(crate::connectors::opencode::OpenCodeConnector::new()),
        Box::new(crate::connectors::pi_agent::PiAgentConnector::new()),
        Box::new(crate::connectors::pi_agent::PiFamilyConnector::prime_agent()),
        Box::new(crate::connectors::s2code::S2CodeConnector::new()),
        Box::new(crate::connectors::pi_agent::PiFamilyConnector::shuvlr()),
    ]
}

pub mod antigravity;
pub mod claude_code;
pub mod codex;
pub mod cursor;
pub mod hermes;
pub mod opencode;
pub mod pi_agent;
pub mod s2code;
pub mod s2code_homes;
pub mod source_home;

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;
    use tempfile::TempDir;

    #[test]
    fn streaming_adapter_keeps_rows_and_incomplete_status_after_parse_error() {
        let dir = TempDir::new().unwrap();
        let roots = [dir.path().to_path_buf()];
        let connector = codex::CodexConnector::with_homes(None, None);
        for name in ["first", "second"] {
            std::fs::write(
                dir.path().join(format!("rollout-{name}.jsonl")),
                format!(
                    r#"{{"type":"event_msg","timestamp":1705312800,"payload":{{"type":"user_message","message":"{name}"}}}}"#
                ),
            )
            .unwrap();
        }
        std::fs::write(dir.path().join("rollout-broken.jsonl.zst"), "invalid zstd").unwrap();

        let mut visited = Vec::new();
        let summary = connector
            .scan_streaming(&roots, None, &mut |conversation| {
                visited.push(conversation.messages[0].content.clone());
                Ok(())
            })
            .unwrap();
        visited.sort();
        assert_eq!(visited, ["first", "second"]);
        assert_eq!(
            summary,
            ScanSummary {
                conversations: 2,
                complete: false,
            }
        );

        let mut calls = 0;
        let error = connector
            .scan_streaming(&roots, None, &mut |_| {
                calls += 1;
                anyhow::bail!("visitor stopped")
            })
            .unwrap_err();
        assert_eq!(calls, 1);
        assert_eq!(error.to_string(), "visitor stopped");
    }

    #[test]
    fn test_flatten_json_content_string() {
        let val = Value::String("hello".to_string());
        assert_eq!(flatten_json_content(&val), "hello");
    }

    #[test]
    fn test_flatten_json_content_array() {
        let val = serde_json::json!([
            {"type": "text", "text": "Hello"},
            {"type": "thinking", "thinking": "Thinking..."}
        ]);
        let result = flatten_json_content(&val);
        assert!(result.contains("Hello"));
        assert!(result.contains("Thinking..."));
    }

    #[test]
    fn test_flatten_json_content_nested() {
        let val = serde_json::json!([
            {"content": [{"type": "text", "text": "Nested"}]}
        ]);
        let result = flatten_json_content(&val);
        assert!(result.contains("Nested"));
    }

    #[test]
    fn test_flatten_json_content_plain_strings_in_array() {
        let val = serde_json::json!(["Hello", "World"]);
        let result = flatten_json_content(&val);
        assert!(result.contains("Hello"));
        assert!(result.contains("World"));
    }

    #[test]
    fn test_flatten_json_content_object_text() {
        let val = serde_json::json!({"text": "from object"});
        assert_eq!(flatten_json_content(&val), "from object");
    }

    #[test]
    fn test_flatten_json_content_object_message() {
        let val = serde_json::json!({"message": "from message field"});
        assert_eq!(flatten_json_content(&val), "from message field");
    }

    #[test]
    fn test_flatten_json_content_empty() {
        assert_eq!(flatten_json_content(&serde_json::json!(null)), "");
        assert_eq!(flatten_json_content(&serde_json::json!(42)), "");
        assert_eq!(flatten_json_content(&serde_json::json!(true)), "");
    }

    // ── parse_role ─────────────────────────────────────────

    #[test]
    fn test_parse_role_variants() {
        assert_eq!(parse_role("user"), Some(Role::User));
        assert_eq!(parse_role("assistant"), Some(Role::Assistant));
        assert_eq!(parse_role("tool"), Some(Role::Tool));
        assert_eq!(parse_role("toolresult"), Some(Role::Tool));
        assert_eq!(parse_role("tool_result"), Some(Role::Tool));
        assert_eq!(parse_role("system"), Some(Role::System));
    }

    #[test]
    fn test_parse_role_case_insensitive() {
        assert_eq!(parse_role("USER"), Some(Role::User));
        assert_eq!(parse_role("Assistant"), Some(Role::Assistant));
    }

    #[test]
    fn test_parse_role_unknown() {
        assert_eq!(parse_role("moderator"), None);
        assert_eq!(parse_role(""), None);
    }

    // ── file_modified_since ────────────────────────────────

    #[test]
    fn test_file_modified_since_no_filter() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("test.txt");
        std::fs::write(&path, "hello").unwrap();
        // since_ts = None means always include
        assert!(file_modified_since(&path, None));
    }

    #[test]
    fn test_file_modified_since_recent_file() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("test.txt");
        std::fs::write(&path, "hello").unwrap();
        // A very old since_ts should include a recently created file
        assert!(file_modified_since(&path, Some(0)));
    }

    #[test]
    fn test_file_modified_since_future() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("test.txt");
        std::fs::write(&path, "hello").unwrap();
        // A future timestamp should exclude the file
        let future_ts = chrono::Utc::now().timestamp_millis() + 100_000;
        assert!(!file_modified_since(&path, Some(future_ts)));
    }

    #[test]
    fn test_file_modified_since_nonexistent() {
        // Non-existent file should default to include
        assert!(file_modified_since(
            std::path::Path::new("/nonexistent/file"),
            None
        ));
    }

    // ── source_file ────────────────────────────────────────

    #[test]
    fn test_source_file_valid() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("test.txt");
        std::fs::write(&path, "hello world").unwrap();

        let sf = source_file(&path).unwrap();
        assert_eq!(sf.path, path);
        assert_eq!(sf.size, 11);
        assert!(sf.mtime > 0);
    }

    #[test]
    fn test_source_file_nonexistent() {
        let sf = source_file(std::path::Path::new("/nonexistent/file"));
        assert!(sf.is_none());
    }

    // ── all_connectors ─────────────────────────────────────

    #[test]
    fn test_all_connectors_returns_supported_agents() {
        let connectors = all_connectors();
        assert_eq!(connectors.len(), 12);

        let agents: Vec<Agent> = connectors.iter().map(|c| c.agent()).collect();
        assert!(agents.contains(&Agent::Antigravity));
        assert!(agents.contains(&Agent::ClaudeCode));
        assert!(agents.contains(&Agent::Codex));
        assert!(agents.contains(&Agent::Cursor));
        assert!(agents.contains(&Agent::Factory));
        assert!(agents.contains(&Agent::Hermes));
        assert!(agents.contains(&Agent::OhMyPi));
        assert!(agents.contains(&Agent::OpenCode));
        assert!(agents.contains(&Agent::PiAgent));
        assert!(agents.contains(&Agent::PrimeAgent));
        assert!(agents.contains(&Agent::S2Code));
        assert!(agents.contains(&Agent::Shuvlr));
    }
}
