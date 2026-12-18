use std::collections::{HashMap, HashSet};
use std::fs::File;
use std::io::{BufRead, BufReader, ErrorKind};
use std::path::{Path, PathBuf};
use std::sync::Mutex;

use anyhow::{Context, Result};
use serde_json::Value;
use walkdir::WalkDir;

use crate::connectors::{
    Connector, ConnectorScan, RootOrigin, ScanSummary, SourceRoot, file_modified_since,
    flatten_json_content, json_u64, normalized_token_total, parse_role, root_paths, s2code_homes,
    source_file,
};
use crate::model::{
    Agent, Conversation, ConversationMetadata, Message, Role, UsageMetadata, UsageRecord,
    source_fingerprint,
};

/// Revision 6: `source_path` is the transcript's canonical path.
const PARSER_REVISION: &str = "6";

pub struct ClaudeCodeConnector {
    home_dir: Option<PathBuf>,
    s2code_home: Option<PathBuf>,
    claude_config_dir: Option<PathBuf>,
    /// Relocated roots already discovered by the caller (source home views).
    relocated: Option<s2code_homes::ProviderRoots>,
    /// Canonical transcripts walked by the latest scan.
    walked: Mutex<HashSet<PathBuf>>,
}

impl ClaudeCodeConnector {
    pub fn new() -> Self {
        Self::with_homes(
            dirs::home_dir(),
            s2code_homes::env_home(),
            std::env::var_os("CLAUDE_CONFIG_DIR")
                .filter(|value| !value.is_empty())
                .map(PathBuf::from),
        )
    }

    pub(crate) fn with_homes(
        home_dir: Option<PathBuf>,
        s2code_home: Option<PathBuf>,
        claude_config_dir: Option<PathBuf>,
    ) -> Self {
        Self {
            home_dir,
            s2code_home,
            claude_config_dir,
            relocated: None,
            walked: Mutex::default(),
        }
    }

    /// A connector over an archived home that never consults the environment.
    pub(crate) fn for_view(home_dir: PathBuf, relocated: s2code_homes::ProviderRoots) -> Self {
        Self {
            relocated: Some(relocated),
            ..Self::with_homes(Some(home_dir), None, None)
        }
    }

    /// `~/.claude/projects`, then `$CLAUDE_CONFIG_DIR/projects`, then Claude
    /// homes that s2code assigns to its provider instances.
    fn projects_dirs(&self) -> Vec<SourceRoot> {
        let Some(home) = self.home_dir.as_ref() else {
            return Vec::new();
        };
        let mut roots = vec![SourceRoot::new(
            home.join(".claude/projects"),
            RootOrigin::Default,
        )];
        let config_dir = self
            .claude_config_dir
            .as_ref()
            .map(|dir| SourceRoot::new(dir.join("projects"), RootOrigin::Env));
        s2code_homes::merge_roots(&mut roots, config_dir);
        s2code_homes::merge_roots(
            &mut roots,
            s2code_homes::resolve(
                self.relocated.as_ref(),
                Some(home),
                self.s2code_home.as_deref(),
            )
            .claude_projects,
        );
        roots
    }

    /// Walk every root and parse matching transcripts. Each file is keyed by
    /// its canonical path, so a transcript reachable through several root
    /// spellings (symlinked homes, `CLAUDE_CONFIG_DIR`, s2code manifests) is
    /// visited once and indexed under one stable `source_path`. Subagent files
    /// are separate files and keep their own keys.
    ///
    /// `should_parse` receives the walked path and the canonical source path.
    /// Returns the scan and every canonical transcript walked.
    fn scan_matching(
        &self,
        roots: &[PathBuf],
        scan_kind: &'static str,
        should_parse: &dyn Fn(&Path, &Path) -> Result<bool>,
    ) -> Result<(ConnectorScan, HashSet<PathBuf>)> {
        let mut conversations = Vec::new();
        let mut complete = true;
        let mut walked = HashSet::new();

        for root in roots {
            if !root.exists() {
                continue;
            }

            for entry in WalkDir::new(root).follow_links(true) {
                let entry = match entry {
                    Ok(entry) => entry,
                    Err(error) => {
                        complete = false;
                        tracing::warn!(
                            agent = Agent::ClaudeCode.slug(),
                            root = %root.display(),
                            scan_kind,
                            error = %error,
                            "Failed to traverse Claude Code session storage"
                        );
                        continue;
                    }
                };
                if !entry.file_type().is_file()
                    || entry
                        .path()
                        .extension()
                        .is_none_or(|extension| extension != "jsonl")
                {
                    continue;
                }
                let path = entry.path();
                let source_path = match path.canonicalize() {
                    Ok(source_path) => source_path,
                    // Removed since it was listed.
                    Err(error) if error.kind() == ErrorKind::NotFound => continue,
                    Err(error) => {
                        complete = false;
                        tracing::warn!(
                            agent = Agent::ClaudeCode.slug(),
                            source_path = %path.display(),
                            scan_kind,
                            error = %error,
                            "Failed to resolve Claude Code session path"
                        );
                        continue;
                    }
                };
                if !walked.insert(source_path.clone()) || !should_parse(path, &source_path)? {
                    continue;
                }

                match parse_claude_session(&source_path) {
                    Ok(Some(conv)) => conversations.push(conv),
                    Ok(None) => {}
                    Err(error) => {
                        complete = false;
                        match self.on_parse_error(&source_path, &error) {
                            crate::connectors::ErrorAction::Skip => {
                                tracing::warn!(
                                    agent = Agent::ClaudeCode.slug(),
                                    source_path = %source_path.display(),
                                    scan_kind,
                                    error = %error,
                                    "Failed to parse Claude Code session"
                                );
                            }
                            crate::connectors::ErrorAction::Fail => return Err(error),
                            crate::connectors::ErrorAction::SkipAgent => {
                                tracing::warn!(
                                    scan_kind,
                                    "Skipping remaining Claude Code files due to error"
                                );
                                return Ok((ConnectorScan::new(conversations, false), walked));
                            }
                        }
                    }
                }
            }
        }

        Ok((ConnectorScan::new(conversations, complete), walked))
    }

    fn walked(&self) -> std::sync::MutexGuard<'_, HashSet<PathBuf>> {
        self.walked
            .lock()
            .expect("Claude Code source cache poisoned")
    }
}

impl Default for ClaudeCodeConnector {
    fn default() -> Self {
        Self::new()
    }
}

impl Connector for ClaudeCodeConnector {
    fn agent(&self) -> Agent {
        Agent::ClaudeCode
    }

    fn detect(&self) -> bool {
        self.projects_dirs().iter().any(|root| root.path.exists())
    }

    fn default_roots(&self) -> Vec<PathBuf> {
        root_paths(self.projects_dirs())
    }

    fn roots_with_origin(&self) -> Vec<SourceRoot> {
        self.projects_dirs()
    }

    fn scan(&self, roots: &[PathBuf], since_ts: Option<i64>) -> Result<ConnectorScan> {
        let (scan, walked) = self.scan_matching(roots, "mtime", &|path, _| {
            Ok(file_modified_since(path, since_ts))
        })?;
        *self.walked() = walked;
        Ok(scan)
    }

    fn scan_unindexed_sources(
        &self,
        roots: &[PathBuf],
        since_ts: Option<i64>,
        is_indexed: &dyn Fn(&Path) -> Result<bool>,
    ) -> Result<ConnectorScan> {
        let Some(_) = since_ts else {
            return Ok(ConnectorScan::new(Vec::new(), true));
        };

        let (scan, walked) =
            self.scan_matching(roots, "unindexed-backstop", &|path, source_path| {
                if file_modified_since(path, since_ts) {
                    return Ok(false);
                }
                Ok(!is_indexed(source_path)?)
            })?;
        self.walked().extend(walked);
        Ok(scan)
    }

    fn scan_paths_streaming(
        &self,
        roots: &[PathBuf],
        targets: &HashSet<PathBuf>,
        visitor: &mut dyn FnMut(Conversation) -> Result<()>,
    ) -> Result<ScanSummary> {
        let mut summary = ScanSummary {
            conversations: 0,
            complete: true,
        };
        let mut targets: Vec<_> = targets
            .iter()
            .filter(|path| {
                roots.iter().any(|root| path.starts_with(root))
                    && path
                        .extension()
                        .is_some_and(|extension| extension == "jsonl")
            })
            .collect();
        targets.sort();
        let mut seen = HashSet::new();
        for path in targets {
            let source_path = match path.canonicalize() {
                Ok(source_path) => source_path,
                Err(error) => {
                    summary.complete = false;
                    tracing::warn!(
                        agent = Agent::ClaudeCode.slug(),
                        source_path = %path.display(),
                        scan_kind = "paths",
                        error = %error,
                        "Failed to resolve Claude Code session path"
                    );
                    continue;
                }
            };
            if !seen.insert(source_path.clone()) {
                continue;
            }
            match parse_claude_session(&source_path) {
                Ok(Some(conv)) => {
                    summary.conversations += 1;
                    visitor(conv)?;
                }
                Ok(None) => {}
                Err(error) => {
                    summary.complete = false;
                    tracing::warn!(
                        agent = Agent::ClaudeCode.slug(),
                        source_path = %source_path.display(),
                        scan_kind = "paths",
                        error = %error,
                        "Failed to parse Claude Code session"
                    );
                }
            }
        }
        Ok(summary)
    }

    fn parser_revision(&self) -> Option<&'static str> {
        Some(PARSER_REVISION)
    }

    /// A row is live only under its canonical path. Another spelling of a
    /// transcript the last scan walked was indexed before paths were
    /// canonical (or through a symlinked root); reporting it missing lets the
    /// moved-source cleanup retire the duplicate.
    fn source_exists(&self, path: &Path) -> Result<bool> {
        let source_path = match path.canonicalize() {
            Ok(source_path) => source_path,
            Err(error) if error.kind() == ErrorKind::NotFound => return Ok(false),
            Err(error) => {
                return Err(error).with_context(|| format!("Could not resolve {}", path.display()));
            }
        };
        Ok(source_path == path || !self.walked().contains(&source_path))
    }

    fn inventory(&self, roots: &[PathBuf]) -> Result<crate::connectors::SourceInventory> {
        crate::connectors::inventory_files(|record| {
            self.scan_matching(roots, "inventory", &|path, _| record(path))
                .map(|(scan, _)| scan)
        })
    }
}

fn parse_claude_session(path: &Path) -> Result<Option<Conversation>> {
    let file = File::open(path).with_context(|| format!("Failed to open {}", path.display()))?;
    let reader = BufReader::new(file);

    let source_file = source_file(path)
        .with_context(|| format!("Failed to get source file info for {}", path.display()))?;

    let mut messages: Vec<Message> = Vec::new();
    let mut workspace: Option<PathBuf> = None;
    let mut external_id: Option<String> = None;
    let mut timestamps: Vec<i64> = Vec::new();
    let mut current_model: Option<String> = None;
    // Keyed by source event; the ordinal is the entry's first-seen line so
    // equal-timestamp turns keep transcript order after deduplication.
    let mut usage_by_message: HashMap<String, (usize, UsageRecord)> = HashMap::new();

    for (line_num, line) in reader.lines().enumerate() {
        let line = line.with_context(|| {
            format!(
                "Failed to read line {} from {}",
                line_num + 1,
                path.display()
            )
        })?;

        if line.trim().is_empty() {
            continue;
        }

        let value: Value = serde_json::from_str(&line).with_context(|| {
            format!(
                "Failed to parse JSON on line {} of {}",
                line_num + 1,
                path.display()
            )
        })?;

        // Skip non-message types
        let entry_type = value.get("type").and_then(|v| v.as_str());

        match entry_type {
            Some("file-history-snapshot") | Some("summary") | Some("files-read") => {
                // Skip these types
                continue;
            }
            Some("user") | Some("assistant") => {
                // Process message
            }
            _ => {
                // Try to detect if it's a message by looking for message field
                if value.get("message").is_none() {
                    continue;
                }
            }
        }

        // Extract session info from first user message
        if workspace.is_none() {
            if let Some(cwd) = value.get("cwd").and_then(|v| v.as_str()) {
                workspace = Some(PathBuf::from(cwd));
            }
        }

        if external_id.is_none() {
            if let Some(session_id) = value.get("sessionId").and_then(|v| v.as_str()) {
                external_id = Some(session_id.to_string());
            }
        }

        // Extract timestamp
        if let Some(ts) = value.get("timestamp").and_then(|v| {
            if let Some(s) = v.as_str() {
                // Try ISO 8601
                chrono::DateTime::parse_from_rfc3339(s)
                    .ok()
                    .map(|dt| dt.timestamp_millis())
            } else {
                v.as_i64()
            }
        }) {
            timestamps.push(ts);
        }

        // Extract message
        if let Some(message) = value.get("message") {
            let role = message
                .get("role")
                .and_then(|v| v.as_str())
                .and_then(parse_role)
                .or_else(|| {
                    // Fallback to entry type
                    entry_type.and_then(parse_role)
                })
                .unwrap_or(Role::User);

            // Extract content
            let content = if let Some(content) = message.get("content") {
                flatten_json_content(content)
            } else {
                String::new()
            };

            // Extract model for assistant messages
            if role == Role::Assistant {
                if let Some(model) = message.get("model").and_then(|v| v.as_str()) {
                    current_model = Some(model.to_string());
                }
                if let Some(raw_usage) = message.get("usage") {
                    let input = json_u64(raw_usage, &["/input_tokens"]);
                    let output = json_u64(raw_usage, &["/output_tokens"]);
                    let cache_read = json_u64(raw_usage, &["/cache_read_input_tokens"]);
                    let cache_write = json_u64(raw_usage, &["/cache_creation_input_tokens"]);
                    let total = normalized_token_total(0, input, output, cache_read, cache_write);
                    let source_event_id = message
                        .get("id")
                        .and_then(Value::as_str)
                        .map(|id| format!("message:{id}"))
                        .or_else(|| {
                            value
                                .get("requestId")
                                .and_then(Value::as_str)
                                .map(|id| format!("request:{id}"))
                        });
                    let mut record = UsageRecord {
                        timestamp: timestamps.last().copied(),
                        provider: message
                            .get("provider")
                            .and_then(Value::as_str)
                            .map(str::to_owned),
                        model: current_model.clone(),
                        source_event_id: source_event_id.clone(),
                        api_calls: 1,
                        input_tokens: input,
                        output_tokens: output,
                        cache_read_tokens: cache_read,
                        cache_write_tokens: cache_write,
                        reasoning_tokens: json_u64(raw_usage, &["/reasoning_tokens"]),
                        total_tokens: total,
                        actual_cost_usd: None,
                        estimated_cost_usd: None,
                        metadata: UsageMetadata {
                            reported_total_tokens: Some(total),
                            token_semantics: Some("claude-message-v1".to_string()),
                            ..Default::default()
                        },
                    };
                    record.enrich_metadata();
                    let synthetic_zero = record.total_tokens == 0
                        && record.reasoning_tokens == 0
                        && record.model.as_deref().is_some_and(|model| {
                            model
                                .trim_matches(&['<', '>'][..])
                                .eq_ignore_ascii_case("synthetic")
                        });
                    if record.has_usage() && !synthetic_zero {
                        let key = source_event_id.unwrap_or_else(|| format!("line-{line_num}"));
                        usage_by_message
                            .entry(key)
                            .and_modify(|(_, existing)| {
                                if (record.total_tokens, record.timestamp)
                                    > (existing.total_tokens, existing.timestamp)
                                {
                                    *existing = record.clone();
                                }
                            })
                            .or_insert((line_num, record));
                    }
                }
            }

            // Skip empty content
            if content.trim().is_empty() {
                continue;
            }

            messages.push(Message {
                idx: messages.len(),
                role,
                content,
                timestamp: timestamps.last().copied(),
                model: current_model.clone(),
            });
        }
    }

    let mut usage: Vec<_> = usage_by_message.into_values().collect();
    usage.sort_by_key(|(ordinal, record)| (record.timestamp, *ordinal));
    let usage: Vec<UsageRecord> = usage.into_iter().map(|(_, record)| record).collect();
    if messages.is_empty() && usage.is_empty() {
        return Ok(None);
    }

    // Sort messages by index (they should already be in order)
    messages.sort_by_key(|m| m.idx);

    let title = messages
        .iter()
        .find(|message| message.role == Role::User)
        .map(|message| message.content.clone());

    let started_at = timestamps.iter().min().copied();
    let ended_at = timestamps.iter().max().copied();

    let source_files = vec![source_file];
    let fingerprint = format!(
        "claude-v{PARSER_REVISION}:{}",
        source_fingerprint(&source_files)
    );
    let is_child = path
        .components()
        .any(|component| component.as_os_str() == "subagents");
    let logical_session_id = external_id.clone();
    Ok(Some(Conversation {
        agent: Agent::ClaudeCode,
        external_id,
        title,
        workspace,
        source_path: path.to_path_buf(),
        source_files,
        source_fingerprint: fingerprint,
        started_at,
        ended_at,
        messages,
        usage,
        links: vec![],
        metadata: ConversationMetadata {
            logical_session_id: logical_session_id.clone(),
            parent_external_id: is_child.then_some(logical_session_id).flatten(),
            record_kind: Some(if is_child {
                "child_agent".to_string()
            } else {
                "top_level".to_string()
            }),
            is_synthetic: false,
        },
        host: crate::model::default_host(),
        logical_source_key: None,
        source_digests: Vec::new(),
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn connector_for(home: &Path) -> ClaudeCodeConnector {
        ClaudeCodeConnector::with_homes(Some(home.to_path_buf()), None, None)
    }
    use std::fs::{FileTimes, OpenOptions};
    use std::io::Write;
    use std::time::{Duration, SystemTime};
    use tempfile::{NamedTempFile, TempDir};

    #[test]
    fn test_parse_claude_session() {
        let jsonl_content = r#"
{"type":"file-history-snapshot","files":[]}
{"type":"user","sessionId":"test-session","cwd":"/home/user/project","message":{"role":"user","content":"Hello, can you help me?"},"timestamp":"2024-01-15T10:00:00Z"}
{"type":"assistant","message":{"role":"assistant","content":"Sure! I'd be happy to help.","model":"claude-opus-4"},"timestamp":"2024-01-15T10:00:05Z"}
"#;

        let mut temp_file = NamedTempFile::new().unwrap();
        temp_file.write_all(jsonl_content.as_bytes()).unwrap();

        let result = parse_claude_session(temp_file.path()).unwrap();
        assert!(result.is_some());

        let conv = result.unwrap();
        assert_eq!(conv.agent, Agent::ClaudeCode);
        assert_eq!(conv.messages.len(), 2);
        assert_eq!(conv.workspace, Some(PathBuf::from("/home/user/project")));
        assert_eq!(conv.external_id, Some("test-session".to_string()));
        assert!(conv.started_at.is_some());
        assert!(conv.ended_at.is_some());
        assert!(conv.started_at.unwrap() <= conv.ended_at.unwrap());
    }

    #[test]
    fn test_parse_claude_usage_deduplicates_response_rows() {
        let content = r#"{"type":"user","cwd":"/test","message":{"role":"user","content":"Hello"},"timestamp":"2024-01-15T10:00:00Z"}
{"type":"assistant","message":{"id":"msg-usage","role":"assistant","content":[{"type":"thinking","thinking":"hidden"}],"provider":"vertex","model":"claude-test","usage":{"input_tokens":10,"output_tokens":20,"cache_read_input_tokens":30,"cache_creation_input_tokens":40}},"timestamp":"2024-01-15T10:00:05Z"}
{"type":"assistant","message":{"id":"msg-usage","role":"assistant","content":[{"type":"text","text":"Done"}],"provider":"vertex","model":"claude-test","usage":{"input_tokens":10,"output_tokens":20,"cache_read_input_tokens":30,"cache_creation_input_tokens":40}},"timestamp":"2024-01-15T10:00:06Z"}
"#;
        let mut temp_file = NamedTempFile::new().unwrap();
        temp_file.write_all(content.as_bytes()).unwrap();

        let conversation = parse_claude_session(temp_file.path()).unwrap().unwrap();
        assert_eq!(conversation.usage.len(), 1);
        let usage = &conversation.usage[0];
        assert_eq!(usage.provider.as_deref(), Some("vertex"));
        assert_eq!(usage.model.as_deref(), Some("claude-test"));
        assert_eq!(usage.source_event_id.as_deref(), Some("message:msg-usage"));
        assert_eq!(usage.api_calls, 1);
        assert_eq!(usage.input_tokens, 10);
        assert_eq!(usage.output_tokens, 20);
        assert_eq!(usage.cache_read_tokens, 30);
        assert_eq!(usage.cache_write_tokens, 40);
        assert_eq!(usage.total_tokens, 100);
    }

    /// Two distinct turns logged in the same millisecond: a large cached read
    /// followed by a small fresh turn, plus a later richer copy of the first.
    const SAME_MILLISECOND_TURNS: &str = r#"{"type":"user","sessionId":"same-ms","cwd":"/test","message":{"role":"user","content":"Hello"},"timestamp":"2024-01-15T10:00:00.000Z"}
{"type":"assistant","sessionId":"same-ms","message":{"id":"msg-cached","role":"assistant","content":"cached","model":"claude-test","usage":{"input_tokens":10,"output_tokens":50,"cache_read_input_tokens":100000,"cache_creation_input_tokens":0}},"timestamp":"2024-01-15T10:00:05.123Z"}
{"type":"assistant","sessionId":"same-ms","message":{"id":"msg-fresh","role":"assistant","content":"fresh","model":"claude-test","usage":{"input_tokens":90,"output_tokens":10,"cache_read_input_tokens":0,"cache_creation_input_tokens":0}},"timestamp":"2024-01-15T10:00:05.123Z"}
{"type":"assistant","sessionId":"same-ms","message":{"id":"msg-cached","role":"assistant","content":"cached more","model":"claude-test","usage":{"input_tokens":10,"output_tokens":60,"cache_read_input_tokens":100000,"cache_creation_input_tokens":0}},"timestamp":"2024-01-15T10:00:05.123Z"}
"#;

    #[test]
    fn equal_timestamp_usage_keeps_first_seen_source_order() {
        let mut temp_file = NamedTempFile::new().unwrap();
        temp_file
            .write_all(SAME_MILLISECOND_TURNS.as_bytes())
            .unwrap();

        let conversation = parse_claude_session(temp_file.path()).unwrap().unwrap();
        let order: Vec<_> = conversation
            .usage
            .iter()
            .map(|usage| (usage.source_event_id.as_deref(), usage.total_tokens))
            .collect();
        assert_eq!(
            order,
            vec![
                (Some("message:msg-cached"), 100_070),
                (Some("message:msg-fresh"), 100),
            ],
            "the richer duplicate wins but keeps its first-seen position"
        );
        assert!(
            conversation
                .source_fingerprint
                .starts_with(&format!("claude-v{PARSER_REVISION}:"))
        );
    }

    #[test]
    fn equal_timestamp_read_drop_survives_indexing_into_usage_report() {
        let dir = TempDir::new().unwrap();
        std::fs::write(dir.path().join("session.jsonl"), SAME_MILLISECOND_TURNS).unwrap();
        let scan = connector_for(dir.path())
            .scan(&[dir.path().to_path_buf()], None)
            .unwrap();
        assert_eq!(scan.len(), 1);

        let db = NamedTempFile::new().unwrap();
        let mut storage = crate::storage::Storage::new(db.path()).unwrap();
        storage.upsert_conversation(&scan[0]).unwrap();

        let dataset = storage.usage_dataset().unwrap();
        let stored: Vec<_> = dataset
            .events
            .iter()
            .map(|event| (event.idx, event.tokens.cache_read, event.tokens.total))
            .collect();
        assert_eq!(stored, vec![(0, 100_000, 100_070), (1, 0, 100)]);

        let report = crate::usage::build_report(&dataset, &crate::usage::UsageFilters::default());
        let attribution = &report.cache_health.attribution;
        assert_eq!(report.cache_health.eligible_turns, 2);
        assert_eq!(attribution.initial_turns, 1);
        assert_eq!(attribution.mid_session_turns, 1);
        assert_eq!(
            attribution.read_drops, 1,
            "the mid-session cache-read drop must not be hidden"
        );
        assert_eq!(attribution.cache_breaks, 1);
    }

    #[test]
    fn synthetic_zero_usage_is_not_counted_as_an_api_call() {
        let content = r#"{"type":"user","message":{"role":"user","content":"Hello"}}
{"type":"assistant","message":{"id":"synthetic","role":"assistant","content":"bookkeeping","model":"<synthetic>","usage":{"input_tokens":0,"output_tokens":0}}}
"#;
        let mut temp_file = NamedTempFile::new().unwrap();
        temp_file.write_all(content.as_bytes()).unwrap();

        let conversation = parse_claude_session(temp_file.path()).unwrap().unwrap();
        assert!(conversation.usage.is_empty());
    }

    #[test]
    fn usage_only_session_is_preserved() {
        let content = r#"{"type":"assistant","message":{"id":"usage-only","role":"assistant","content":"","model":"claude-test","usage":{"input_tokens":10,"output_tokens":5}},"timestamp":"2024-01-15T10:00:05Z"}
"#;
        let mut temp_file = NamedTempFile::new().unwrap();
        temp_file.write_all(content.as_bytes()).unwrap();

        let conversation = parse_claude_session(temp_file.path()).unwrap().unwrap();
        assert!(conversation.messages.is_empty());
        assert_eq!(conversation.usage.len(), 1);
        assert_eq!(conversation.usage[0].total_tokens, 15);
    }

    #[test]
    fn test_parse_claude_empty_file() {
        let mut temp_file = NamedTempFile::new().unwrap();
        temp_file.write_all(b"").unwrap();

        let result = parse_claude_session(temp_file.path()).unwrap();
        assert!(result.is_none());
    }

    #[test]
    fn test_parse_claude_only_snapshots() {
        let content = r#"{"type":"file-history-snapshot","files":[]}
{"type":"summary","content":"some summary"}
"#;
        let mut temp_file = NamedTempFile::new().unwrap();
        temp_file.write_all(content.as_bytes()).unwrap();

        let result = parse_claude_session(temp_file.path()).unwrap();
        assert!(result.is_none()); // No user/assistant messages
    }

    #[test]
    fn test_parse_claude_content_array() {
        let content = r#"{"type":"user","cwd":"/test","message":{"role":"user","content":[{"type":"text","text":"Hello from array"}]},"timestamp":"2024-01-15T10:00:00Z"}
{"type":"assistant","message":{"role":"assistant","content":[{"type":"thinking","thinking":"Deep thought"},{"type":"text","text":"Response"}]},"timestamp":"2024-01-15T10:00:05Z"}
"#;
        let mut temp_file = NamedTempFile::new().unwrap();
        temp_file.write_all(content.as_bytes()).unwrap();

        let conv = parse_claude_session(temp_file.path()).unwrap().unwrap();
        assert_eq!(conv.messages.len(), 2);
        assert!(conv.messages[0].content.contains("Hello from array"));
        assert!(conv.messages[1].content.contains("Response"));
    }

    #[test]
    fn test_parse_claude_skips_empty_content() {
        let content = r#"{"type":"user","cwd":"/test","message":{"role":"user","content":""},"timestamp":"2024-01-15T10:00:00Z"}
{"type":"user","cwd":"/test","message":{"role":"user","content":"  "},"timestamp":"2024-01-15T10:00:01Z"}
{"type":"user","cwd":"/test","message":{"role":"user","content":"Actual message"},"timestamp":"2024-01-15T10:00:02Z"}
"#;
        let mut temp_file = NamedTempFile::new().unwrap();
        temp_file.write_all(content.as_bytes()).unwrap();

        let conv = parse_claude_session(temp_file.path()).unwrap().unwrap();
        assert_eq!(conv.messages.len(), 1);
        assert_eq!(conv.messages[0].content, "Actual message");
    }

    #[test]
    fn test_parse_claude_derives_title() {
        let content = r#"{"type":"user","cwd":"/test","message":{"role":"user","content":"Fix the login bug\nMore details here"},"timestamp":"2024-01-15T10:00:00Z"}
"#;
        let mut temp_file = NamedTempFile::new().unwrap();
        temp_file.write_all(content.as_bytes()).unwrap();

        let conv = parse_claude_session(temp_file.path()).unwrap().unwrap();
        assert_eq!(
            conv.title.as_deref(),
            Some("Fix the login bug\nMore details here")
        );
    }

    #[test]
    fn test_parse_claude_source_fingerprint() {
        let content = r#"{"type":"user","cwd":"/test","message":{"role":"user","content":"Hello"},"timestamp":"2024-01-15T10:00:00Z"}
"#;
        let mut temp_file = NamedTempFile::new().unwrap();
        temp_file.write_all(content.as_bytes()).unwrap();

        let conv = parse_claude_session(temp_file.path()).unwrap().unwrap();
        assert!(!conv.source_fingerprint.is_empty());
        assert_eq!(conv.source_files.len(), 1);
        assert_eq!(conv.source_files[0].path, temp_file.path());
    }

    #[test]
    fn test_claude_connector_scan() {
        let dir = TempDir::new().unwrap();
        let session_file = dir.path().join("session.jsonl");
        std::fs::write(&session_file, r#"{"type":"user","cwd":"/test","message":{"role":"user","content":"Hello"},"timestamp":"2024-01-15T10:00:00Z"}
"#).unwrap();

        let connector = connector_for(dir.path());

        let conversations = connector.scan(&[dir.path().to_path_buf()], None).unwrap();
        assert_eq!(conversations.len(), 1);
    }

    #[test]
    fn test_claude_connector_scan_nonexistent_root() {
        let home = TempDir::new().unwrap();
        let connector = connector_for(home.path());
        let conversations = connector
            .scan(&[PathBuf::from("/totally/nonexistent")], None)
            .unwrap();
        assert!(conversations.is_empty());
    }

    #[cfg(unix)]
    #[test]
    fn traversal_error_marks_claude_scan_incomplete() {
        let dir = TempDir::new().unwrap();
        std::os::unix::fs::symlink(dir.path().join("missing"), dir.path().join("broken")).unwrap();
        let connector = connector_for(dir.path());

        let scan = connector.scan(&[dir.path().to_path_buf()], None).unwrap();
        assert!(!scan.complete);
    }

    #[test]
    fn test_claude_connector_scan_with_since() {
        let dir = TempDir::new().unwrap();
        let session_file = dir.path().join("session.jsonl");
        std::fs::write(&session_file, r#"{"type":"user","cwd":"/test","message":{"role":"user","content":"Hello"},"timestamp":"2024-01-15T10:00:00Z"}
"#).unwrap();

        let connector = connector_for(dir.path());

        // Very far future timestamp should return nothing
        let future_ts = chrono::Utc::now().timestamp_millis() + 1_000_000;
        let conversations = connector
            .scan(&[dir.path().to_path_buf()], Some(future_ts))
            .unwrap();
        assert!(conversations.is_empty());
    }

    /// `real/projects/-repo/{s1.jsonl, s1/subagents/agent-a.jsonl}` plus an
    /// `alias` symlink to `real`. Returns `(real, alias)`.
    #[cfg(unix)]
    fn symlinked_claude_home(dir: &Path) -> (PathBuf, PathBuf) {
        let real = dir.join("real");
        let project = real.join("projects/-repo");
        std::fs::create_dir_all(project.join("s1/subagents")).unwrap();
        std::fs::write(
            project.join("s1.jsonl"),
            r#"{"type":"user","sessionId":"s1","cwd":"/repo","message":{"role":"user","content":"Parent"},"timestamp":"2024-01-15T10:00:00Z"}
"#,
        )
        .unwrap();
        std::fs::write(
            project.join("s1/subagents/agent-a.jsonl"),
            r#"{"type":"user","sessionId":"s1","cwd":"/repo","message":{"role":"user","content":"Subagent"},"timestamp":"2024-01-15T10:00:01Z"}
"#,
        )
        .unwrap();
        let alias = dir.join("alias");
        std::os::unix::fs::symlink(&real, &alias).unwrap();
        (real.canonicalize().unwrap(), alias)
    }

    #[cfg(unix)]
    #[test]
    fn symlinked_roots_share_canonical_sources_and_keep_subagents() {
        let dir = TempDir::new().unwrap();
        let (real, alias) = symlinked_claude_home(dir.path());
        let parent = real.join("projects/-repo/s1.jsonl");
        let child = real.join("projects/-repo/s1/subagents/agent-a.jsonl");
        let connector = connector_for(dir.path());

        for roots in [
            vec![alias.join("projects")],
            vec![real.join("projects")],
            vec![alias.join("projects"), real.join("projects")],
        ] {
            let mut scan = connector.scan(&roots, None).unwrap().conversations;
            scan.sort_by(|left, right| left.source_path.cmp(&right.source_path));
            let paths: Vec<_> = scan.iter().map(|conv| conv.source_path.clone()).collect();
            assert_eq!(paths, [child.clone(), parent.clone()], "roots {roots:?}");
            assert_eq!(scan[0].source_files[0].path, child);
            assert_eq!(scan[0].metadata.record_kind.as_deref(), Some("child_agent"));
            assert_eq!(scan[1].metadata.record_kind.as_deref(), Some("top_level"));
            assert_eq!(scan[0].external_id, scan[1].external_id);
        }

        let inventory = connector
            .inventory(&[alias.join("projects"), real.join("projects")])
            .unwrap();
        assert_eq!(inventory.entries.len(), 2);
        assert!(
            inventory
                .entries
                .iter()
                .all(|entry| entry.path.starts_with(alias.join("projects")))
        );
    }

    #[cfg(unix)]
    #[test]
    fn other_spellings_of_walked_transcripts_are_not_live_sources() {
        let dir = TempDir::new().unwrap();
        let (real, alias) = symlinked_claude_home(dir.path());
        let canonical = real.join("projects/-repo/s1.jsonl");
        let spelled = alias.join("projects/-repo/s1.jsonl");

        // Before a scan has walked the transcript, a spelling that resolves
        // is kept.
        let connector = connector_for(dir.path());
        assert!(connector.source_exists(&spelled).unwrap());
        connector.scan(&[alias.join("projects")], None).unwrap();
        assert!(connector.source_exists(&canonical).unwrap());
        assert!(!connector.source_exists(&spelled).unwrap());
        assert!(
            !connector
                .source_exists(&real.join("projects/-repo/gone.jsonl"))
                .unwrap()
        );
    }

    #[cfg(unix)]
    #[test]
    fn unindexed_backstop_checks_canonical_source_paths() {
        let dir = TempDir::new().unwrap();
        let (real, alias) = symlinked_claude_home(dir.path());
        let connector = connector_for(dir.path());
        let roots = [alias.join("projects")];
        let future = chrono::Utc::now().timestamp_millis() + 1_000_000;
        let checked = std::cell::RefCell::new(Vec::new());

        let recovered = connector
            .scan_unindexed_sources(&roots, Some(future), &|path| {
                checked.borrow_mut().push(path.to_path_buf());
                Ok(path.ends_with("s1.jsonl"))
            })
            .unwrap();
        let mut checked = checked.into_inner();
        checked.sort();
        assert_eq!(
            checked,
            [
                real.join("projects/-repo/s1/subagents/agent-a.jsonl"),
                real.join("projects/-repo/s1.jsonl"),
            ]
        );
        assert_eq!(recovered.len(), 1);
        assert_eq!(
            recovered[0].source_path,
            real.join("projects/-repo/s1/subagents/agent-a.jsonl")
        );
    }

    #[test]
    fn preserved_mtime_import_is_recovered_by_unknown_source_scan() {
        let dir = TempDir::new().unwrap();
        let session_file = dir.path().join("imported.jsonl");
        std::fs::write(
            &session_file,
            r#"{"type":"user","sessionId":"imported","cwd":"/test","message":{"role":"user","content":"Imported session"},"timestamp":"2024-01-15T10:00:00Z"}
"#,
        )
        .unwrap();
        OpenOptions::new()
            .write(true)
            .open(&session_file)
            .unwrap()
            .set_times(
                FileTimes::new().set_modified(SystemTime::UNIX_EPOCH + Duration::from_secs(10)),
            )
            .unwrap();

        let connector = connector_for(dir.path());
        let roots = vec![dir.path().to_path_buf()];
        let since_ts = 20_000;
        assert!(connector.scan(&roots, Some(since_ts)).unwrap().is_empty());

        let recovered = connector
            .scan_unindexed_sources(&roots, Some(since_ts), &|_| Ok(false))
            .unwrap();
        assert_eq!(recovered.len(), 1);
        assert_eq!(
            recovered[0].source_path,
            session_file.canonicalize().unwrap()
        );

        let already_indexed = connector
            .scan_unindexed_sources(&roots, Some(since_ts), &|_| Ok(true))
            .unwrap();
        assert!(already_indexed.is_empty());
    }
}
