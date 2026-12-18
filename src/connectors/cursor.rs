//! Cursor agent transcripts.
//!
//! The Cursor IDE agent, the `cursor-agent` CLI and Cursor SDK runs all write
//! one JSONL transcript per chat under
//! `~/.cursor/projects/<project>/agent-transcripts/`, with subagents nested in
//! `<chat>/subagents/`. When a chat is compacted, the JSONL keeps only the
//! recent turns and the earlier history moves to `<chat>/compaction/
//! segment_NNN.md`; those segments are prepended in order. Records carry no
//! timestamps, so times come from the
//! chat's `~/.cursor/chats/*/<id>/meta.json` when present, else the file mtime.

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};

use anyhow::{Context, Result};
use serde_json::Value;
use walkdir::WalkDir;

use crate::connectors::{
    Connector, ConnectorScan, ScanSummary, SourceInventory, SourceKind, SourceRole,
    file_modified_since, inventory_files, source_file,
};
use crate::model::{
    Agent, Conversation, ConversationMetadata, Message, Role, cursor_chat_id, source_fingerprint,
};

const PARSER_REVISION: &str = "3";
pub(crate) const COMPACTION_DIR: &str = "compaction";
pub(crate) const TRANSCRIPTS_DIR: &str = "agent-transcripts";
const MAX_TOOL_INPUT_CHARS: usize = 2_000;

pub struct CursorConnector {
    home_dir: Option<PathBuf>,
}

impl CursorConnector {
    pub fn new() -> Self {
        Self::with_homes(dirs::home_dir())
    }

    pub(crate) fn with_homes(home_dir: Option<PathBuf>) -> Self {
        Self { home_dir }
    }

    fn projects_dir(&self) -> Option<PathBuf> {
        self.home_dir
            .as_ref()
            .map(|home| home.join(".cursor").join("projects"))
    }

    fn scan_matching(
        &self,
        roots: &[PathBuf],
        scan_kind: &'static str,
        should_parse: &dyn Fn(&Path) -> Result<bool>,
    ) -> Result<ConnectorScan> {
        let mut conversations = Vec::new();
        let mut complete = true;

        for root in roots {
            if !root.exists() {
                continue;
            }
            let chats = load_chat_meta(&chats_dir_for(root));
            let mut discovered = 0usize;
            let mut parse_errors = 0usize;

            for path in transcript_files(root, &mut complete) {
                discovered += 1;
                if !should_parse(&path)? {
                    continue;
                }
                match parse_cursor_transcript(&path, &chats) {
                    Ok(Some(conversation)) => conversations.push(conversation),
                    Ok(None) => {}
                    Err(error) => {
                        complete = false;
                        parse_errors += 1;
                        tracing::warn!(
                            agent = Agent::Cursor.slug(),
                            source_path = %path.display(),
                            scan_kind,
                            error = %error,
                            "Failed to parse Cursor transcript"
                        );
                    }
                }
            }
            tracing::info!(
                agent = Agent::Cursor.slug(),
                root = %root.display(),
                scan_kind,
                discovered,
                parse_errors,
                "Completed Cursor transcript scan"
            );
        }

        Ok(ConnectorScan::new(conversations, complete))
    }
}

impl Default for CursorConnector {
    fn default() -> Self {
        Self::new()
    }
}

impl Connector for CursorConnector {
    fn agent(&self) -> Agent {
        Agent::Cursor
    }

    fn auxiliary_read_roots(&self, roots: &[PathBuf]) -> Vec<PathBuf> {
        roots.iter().map(|root| chats_dir_for(root)).collect()
    }

    fn detect(&self) -> bool {
        self.projects_dir().is_some_and(|dir| dir.is_dir())
    }

    fn default_roots(&self) -> Vec<PathBuf> {
        self.projects_dir().into_iter().collect()
    }

    fn scan(&self, roots: &[PathBuf], since_ts: Option<i64>) -> Result<ConnectorScan> {
        self.scan_matching(roots, "mtime", &|path| {
            Ok(file_modified_since(path, since_ts))
        })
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
        self.scan_matching(roots, "unindexed-backstop", &|path| {
            if file_modified_since(path, since_ts) {
                return Ok(false);
            }
            Ok(!is_indexed(path)?)
        })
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
        for root in roots {
            let mut owned: Vec<_> = targets
                .iter()
                .filter(|path| {
                    path.starts_with(root)
                        && path.extension().is_some_and(|ext| ext == "jsonl")
                        && path
                            .components()
                            .any(|part| part.as_os_str() == TRANSCRIPTS_DIR)
                })
                .collect();
            if owned.is_empty() {
                continue;
            }
            owned.sort();
            let chats = load_chat_meta(&chats_dir_for(root));
            for path in owned {
                match parse_cursor_transcript(path, &chats) {
                    Ok(Some(conversation)) => {
                        summary.conversations += 1;
                        visitor(conversation)?;
                    }
                    Ok(None) => {}
                    Err(error) => {
                        summary.complete = false;
                        tracing::warn!(
                            agent = Agent::Cursor.slug(),
                            source_path = %path.display(),
                            scan_kind = "paths",
                            error = %error,
                            "Failed to parse Cursor transcript"
                        );
                    }
                }
            }
        }
        Ok(summary)
    }

    fn parser_revision(&self) -> Option<&'static str> {
        Some(PARSER_REVISION)
    }

    fn inventory(&self, roots: &[PathBuf]) -> Result<SourceInventory> {
        let mut inventory =
            inventory_files(|record| self.scan_matching(roots, "inventory", record))?;
        let transcripts: Vec<PathBuf> = inventory
            .entries
            .iter()
            .map(|entry| entry.path.clone())
            .collect();
        for transcript in transcripts {
            for segment in compaction_segments(&transcript) {
                inventory.push(segment, SourceKind::File, SourceRole::Indexable);
            }
        }
        for root in roots {
            let Ok(workspaces) = std::fs::read_dir(chats_dir_for(root)) else {
                continue;
            };
            for workspace in workspaces.flatten() {
                let Ok(chats) = std::fs::read_dir(workspace.path()) else {
                    continue;
                };
                for chat in chats.flatten() {
                    let meta = chat.path().join("meta.json");
                    if meta.is_file() {
                        inventory.push(meta, SourceKind::File, SourceRole::Auxiliary);
                    }
                    let store = chat.path().join("store.db");
                    if store.is_file() {
                        inventory.push(store, SourceKind::Sqlite, SourceRole::ArchiveOnly);
                    }
                }
            }
        }
        Ok(inventory)
    }
}

/// `~/.cursor/projects` → `~/.cursor/chats`.
pub(crate) fn chats_dir_for(projects_root: &Path) -> PathBuf {
    projects_root
        .parent()
        .unwrap_or(projects_root)
        .join("chats")
}

/// Every `*.jsonl` under `<project>/agent-transcripts/`. Only the transcript
/// trees are walked; the rest of `projects/` (MCP caches, canvases,
/// node_modules) can be gigabytes.
fn transcript_files(root: &Path, complete: &mut bool) -> Vec<PathBuf> {
    let Ok(projects) = std::fs::read_dir(root) else {
        *complete = false;
        return Vec::new();
    };
    let mut files = Vec::new();
    for project in projects.flatten() {
        let transcripts = project.path().join(TRANSCRIPTS_DIR);
        if !transcripts.is_dir() {
            continue;
        }
        for entry in WalkDir::new(&transcripts).follow_links(true) {
            match entry {
                Ok(entry)
                    if entry.file_type().is_file()
                        && entry.path().extension().is_some_and(|ext| ext == "jsonl") =>
                {
                    files.push(entry.into_path());
                }
                Ok(_) => {}
                Err(error) => {
                    *complete = false;
                    tracing::warn!(
                        agent = Agent::Cursor.slug(),
                        root = %transcripts.display(),
                        error = %error,
                        "Failed to traverse Cursor transcripts"
                    );
                }
            }
        }
    }
    files.sort();
    files
}

#[derive(Debug, Default, Clone)]
struct ChatMeta {
    /// The `meta.json` these fields came from.
    path: Option<PathBuf>,
    cwd: Option<PathBuf>,
    created_at: Option<i64>,
    updated_at: Option<i64>,
}

/// Map chat id → `meta.json` from `~/.cursor/chats/<workspace-hash>/<id>/`.
fn load_chat_meta(chats_dir: &Path) -> HashMap<String, ChatMeta> {
    let mut chats = HashMap::new();
    let Ok(workspaces) = std::fs::read_dir(chats_dir) else {
        return chats;
    };
    for workspace in workspaces.flatten() {
        let Ok(entries) = std::fs::read_dir(workspace.path()) else {
            continue;
        };
        for entry in entries.flatten() {
            let meta_path = entry.path().join("meta.json");
            let Ok(raw) = std::fs::read_to_string(&meta_path) else {
                continue;
            };
            let Ok(value) = serde_json::from_str::<Value>(&raw) else {
                continue;
            };
            chats.insert(
                entry.file_name().to_string_lossy().into_owned(),
                ChatMeta {
                    path: Some(meta_path),
                    cwd: value.get("cwd").and_then(Value::as_str).map(PathBuf::from),
                    created_at: value.get("createdAtMs").and_then(Value::as_i64),
                    updated_at: value.get("updatedAtMs").and_then(Value::as_i64),
                },
            );
        }
    }
    chats
}

fn parse_cursor_transcript(
    path: &Path,
    chats: &HashMap<String, ChatMeta>,
) -> Result<Option<Conversation>> {
    let raw = std::fs::read_to_string(path)
        .with_context(|| format!("Failed to read {}", path.display()))?;
    let source = source_file(path).with_context(|| format!("Failed to stat {}", path.display()))?;
    let segments = compaction_segments(path);

    let stem = path
        .file_stem()
        .map(|stem| stem.to_string_lossy().into_owned())
        .unwrap_or_default();
    let external_id = cursor_chat_id(&stem).to_string();

    // <project>/agent-transcripts/<chat>/subagents/<id>.jsonl
    let parent_id = path
        .parent()
        .filter(|dir| dir.file_name().is_some_and(|name| name == "subagents"))
        .and_then(Path::parent)
        .and_then(Path::file_name)
        .map(|name| cursor_chat_id(&name.to_string_lossy()).to_string());
    let logical_id = parent_id.clone().unwrap_or_else(|| external_id.clone());

    let mut messages = Vec::new();
    let mut segment_files = Vec::new();
    for segment in &segments {
        let text = std::fs::read_to_string(segment)
            .with_context(|| format!("Failed to read {}", segment.display()))?;
        segment_files.push(
            source_file(segment)
                .with_context(|| format!("Failed to stat {}", segment.display()))?,
        );
        if text.trim().is_empty() {
            continue;
        }
        let name = segment
            .file_stem()
            .map(|stem| stem.to_string_lossy().into_owned())
            .unwrap_or_default();
        messages.push(Message {
            idx: messages.len(),
            role: Role::System,
            content: format!("[Compacted history: {name}]\n{text}"),
            timestamp: None,
            model: None,
        });
    }
    for (line_num, line) in raw.lines().enumerate() {
        if line.trim().is_empty() {
            continue;
        }
        let value: Value = serde_json::from_str(line).with_context(|| {
            format!(
                "Failed to parse JSON on line {} of {}",
                line_num + 1,
                path.display()
            )
        })?;
        let Some(role) = value.get("role").and_then(Value::as_str) else {
            continue;
        };
        let content = value
            .pointer("/message/content")
            .map(render_content)
            .unwrap_or_default();
        if content.trim().is_empty() {
            continue;
        }
        messages.push(Message {
            idx: messages.len(),
            role: crate::connectors::parse_role(role).unwrap_or(Role::User),
            content,
            timestamp: None,
            model: None,
        });
    }
    if messages.is_empty() {
        return Ok(None);
    }

    let meta = chats.get(&logical_id).cloned().unwrap_or_default();
    let project_dir = path
        .ancestors()
        .find(|dir| dir.file_name().is_some_and(|name| name == TRANSCRIPTS_DIR))
        .and_then(Path::parent);
    let first_user = messages
        .iter()
        .find(|message| message.role == Role::User)
        .map(|message| message.content.as_str());
    let workspace = meta
        .cwd
        .clone()
        .or_else(|| first_user.and_then(bridge_cwd))
        .or_else(|| {
            project_dir
                .and_then(Path::file_name)
                .and_then(|name| decode_project_dir(&name.to_string_lossy()))
        });

    let title = first_user
        .map(request_text)
        .map(|title| title.trim().to_string());

    let ended_at = meta.updated_at.unwrap_or(source.mtime).max(source.mtime);
    let started_at = meta
        .created_at
        .or_else(|| segment_files.iter().map(|file| file.mtime).min())
        .unwrap_or(ended_at);
    let mut source_files = vec![source];
    source_files.extend(segment_files);
    // Metadata-only edits (cwd, timestamps) must change the fingerprint.
    source_files.extend(meta.path.as_deref().and_then(|path| source_file(path)));
    let fingerprint = format!(
        "cursor-v{PARSER_REVISION}:{}",
        source_fingerprint(&source_files)
    );

    Ok(Some(Conversation {
        agent: Agent::Cursor,
        external_id: Some(external_id),
        title,
        workspace,
        source_path: path.to_path_buf(),
        source_files,
        source_fingerprint: fingerprint,
        started_at: Some(started_at),
        ended_at: Some(ended_at),
        messages,
        usage: Vec::new(),
        links: vec![],
        metadata: ConversationMetadata {
            logical_session_id: Some(logical_id),
            parent_external_id: parent_id.clone(),
            record_kind: Some(
                if parent_id.is_some() {
                    "child_agent"
                } else {
                    "top_level"
                }
                .to_string(),
            ),
            is_synthetic: false,
        },
        host: crate::model::default_host(),
        logical_source_key: None,
        source_digests: Vec::new(),
    }))
}

/// `<chat>/compaction/segment_*.md` for a top-level transcript, in order.
pub(crate) fn compaction_segments(transcript: &Path) -> Vec<PathBuf> {
    let Some(dir) = transcript.parent().map(|chat| chat.join(COMPACTION_DIR)) else {
        return Vec::new();
    };
    let Ok(entries) = std::fs::read_dir(&dir) else {
        return Vec::new();
    };
    let mut segments: Vec<_> = entries
        .flatten()
        .map(|entry| entry.path())
        .filter(|path| {
            path.extension().is_some_and(|ext| ext == "md")
                && path
                    .file_name()
                    .is_some_and(|name| name.to_string_lossy().starts_with("segment_"))
        })
        .collect();
    segments.sort();
    segments
}

fn render_content(content: &Value) -> String {
    let Some(blocks) = content.as_array() else {
        return crate::connectors::flatten_json_content(content);
    };
    blocks
        .iter()
        .filter_map(|block| match block.get("type").and_then(Value::as_str) {
            Some("tool_use") => {
                let name = block
                    .get("name")
                    .and_then(Value::as_str)
                    .unwrap_or("unknown");
                let input = block
                    .get("input")
                    .map(|input| truncate_chars(&input.to_string(), MAX_TOOL_INPUT_CHARS))
                    .unwrap_or_default();
                Some(format!("[Tool: {name}] {input}").trim_end().to_string())
            }
            _ => {
                let text =
                    crate::connectors::flatten_json_content(&Value::Array(vec![block.clone()]));
                (!text.trim().is_empty()).then_some(text)
            }
        })
        .collect::<Vec<_>>()
        .join("\n")
}

fn truncate_chars(text: &str, max: usize) -> String {
    match text.char_indices().nth(max) {
        Some((end, _)) => format!("{}…", &text[..end]),
        None => text.to_string(),
    }
}

/// The person's request inside harness wrappers: pi's bridge preamble, T3
/// Code's `<user_request>` block, or the message minus tagged context blocks.
fn request_text(content: &str) -> String {
    if let Some(prompt) = bridge_prompt(content) {
        return prompt.to_string();
    }
    if let Some(request) = tag_body(content, "user_request") {
        return request.to_string();
    }
    strip_context_blocks(content)
}

fn tag_body<'a>(content: &'a str, name: &str) -> Option<&'a str> {
    let open = format!("<{name}>");
    let start = content.find(&open)? + open.len();
    let end = content[start..]
        .find(&format!("</{name}>"))
        .map_or(content.len(), |end| start + end);
    Some(content[start..end].trim())
}

/// Drop `<tag>…</tag>` blocks (instructions, timestamps, runtime info) but
/// keep what is inside `<user_query>`.
fn strip_context_blocks(content: &str) -> String {
    let mut out = String::new();
    let mut rest = content;
    while let Some(open) = rest.find('<') {
        let after = &rest[open + 1..];
        let name_len = after
            .find(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))
            .unwrap_or(after.len());
        let name = &after[..name_len];
        let is_tag = !name.is_empty() && after[name_len..].starts_with('>');
        if !is_tag {
            out.push_str(&rest[..=open]);
            rest = &rest[open + 1..];
            continue;
        }
        out.push_str(&rest[..open]);
        if name == "user_query" {
            rest = &rest[open + name_len + 2..];
            continue;
        }
        let close = format!("</{name}>");
        rest = match rest[open..].find(&close) {
            Some(end) => &rest[open + end + close.len()..],
            None => "",
        };
    }
    out.push_str(rest);
    out.replace("</user_query>", "")
}

/// pi's Cursor SDK bridge sends its whole system prompt as the first user
/// message; the person's request follows the last `User:` line.
fn bridge_prompt(content: &str) -> Option<&str> {
    let start = content.rfind("\nUser: ")? + "\nUser: ".len();
    let rest = &content[start..];
    let end = rest
        .find("\nAnswer the latest user request above")
        .unwrap_or(rest.len());
    Some(rest[..end].trim())
}

fn bridge_cwd(content: &str) -> Option<PathBuf> {
    content
        .lines()
        .find_map(|line| line.strip_prefix("Current working directory: "))
        .map(|dir| PathBuf::from(dir.trim()))
        .filter(|dir| dir.is_absolute())
}

/// Cursor names project directories after the workspace path with `/` (and
/// `.`) replaced by `-`, which is lossy. Rebuild the path by walking the
/// filesystem, preferring the longest existing directory at each step. Returns
/// `None` when no existing directory matches (e.g. on an archive host).
fn decode_project_dir(name: &str) -> Option<PathBuf> {
    let parts: Vec<&str> = name.split('-').filter(|part| !part.is_empty()).collect();
    if parts.is_empty() {
        return None;
    }
    fn walk(base: &Path, parts: &[&str]) -> Option<PathBuf> {
        if parts.is_empty() {
            return Some(base.to_path_buf());
        }
        for take in (1..=parts.len()).rev() {
            let joined = parts[..take].join("-");
            for candidate in [joined.clone(), format!(".{joined}")] {
                let next = base.join(&candidate);
                if next.is_dir()
                    && let Some(found) = walk(&next, &parts[take..])
                {
                    return Some(found);
                }
            }
        }
        None
    }
    walk(Path::new("/"), &parts)
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    const TRANSCRIPT: &str = r#"{"role":"user","message":{"content":[{"type":"text","text":"<timestamp>Monday</timestamp>\n<user_query>\nFix the flaky login test\n</user_query>"}]}}
{"role":"assistant","message":{"content":[{"type":"text","text":"Looking at the test."},{"type":"tool_use","name":"read_file","input":{"path":"tests/login.rs"}}]}}
{"type":"turn_ended","status":"success"}
{"role":"assistant","message":{"content":[{"type":"text","text":"Fixed."}]}}"#;

    fn connector(home: &Path) -> CursorConnector {
        CursorConnector {
            home_dir: Some(home.to_path_buf()),
        }
    }

    fn write(path: &Path, content: &str) {
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, content).unwrap();
    }

    #[test]
    fn parses_transcripts_subagents_and_chat_meta() {
        let home = TempDir::new().unwrap();
        let project = home
            .path()
            .join(".cursor/projects/home-x-repo/agent-transcripts");
        let chat = project.join("agent-abc/agent-abc.jsonl");
        write(&chat, TRANSCRIPT);
        write(
            &project.join("agent-abc/subagents/sub1.jsonl"),
            r#"{"role":"user","message":{"content":[{"type":"text","text":"subtask"}]}}"#,
        );
        write(&project.join("agent-abc/compaction/INDEX.md"), "# ignored");
        write(
            &project.join("agent-abc/compaction/segment_001.md"),
            "second segment",
        );
        write(
            &project.join("agent-abc/compaction/segment_000.md"),
            "first segment",
        );
        write(
            &home.path().join(".cursor/chats/ws1/abc/meta.json"),
            r#"{"schemaVersion":1,"createdAtMs":1000,"updatedAtMs":2000,"cwd":"/work/repo"}"#,
        );
        write(
            &home
                .path()
                .join(".cursor/projects/home-x-repo/mcps/big.jsonl"),
            r#"{"role":"user","message":{"content":"not a transcript"}}"#,
        );

        let connector = connector(home.path());
        assert!(connector.detect());
        let scan = connector.scan(&connector.default_roots(), None).unwrap();
        assert!(scan.complete);
        assert_eq!(scan.len(), 2);

        let top = scan.iter().find(|c| c.source_path == chat).unwrap();
        assert_eq!(top.agent, Agent::Cursor);
        assert_eq!(top.external_id.as_deref(), Some("abc"));
        assert_eq!(top.title.as_deref(), Some("Fix the flaky login test"));
        assert_eq!(top.workspace, Some(PathBuf::from("/work/repo")));
        assert_eq!(top.started_at, Some(1000));
        assert_eq!(top.messages.len(), 5);
        assert!(top.messages[0].content.contains("first segment"));
        assert!(top.messages[1].content.contains("second segment"));
        assert_eq!(top.source_files.len(), 4);
        assert!(top.messages[3].content.contains("[Tool: read_file]"));
        assert!(top.messages[3].content.contains("tests/login.rs"));
        assert_eq!(top.metadata.record_kind.as_deref(), Some("top_level"));

        let child = scan.iter().find(|c| c.source_path != chat).unwrap();
        assert_eq!(child.metadata.parent_external_id.as_deref(), Some("abc"));
        assert_eq!(child.metadata.logical_session_id.as_deref(), Some("abc"));
        assert_eq!(child.workspace, Some(PathBuf::from("/work/repo")));
    }

    #[test]
    fn pi_bridge_preamble_is_skipped_for_title_and_workspace() {
        let home = TempDir::new().unwrap();
        let path = home
            .path()
            .join(".cursor/projects/p/agent-transcripts/s/s.jsonl");
        let text = "<user_query>\nCursor SDK tool boundary:\nlots of rules\nCurrent working directory: /work/bridge\n\nUser: earlier ask\n\nUser: review PR 237 please\n\nAnswer the latest user request above using Cursor SDK.\n</user_query>";
        let line = serde_json::json!({"role": "user", "message": {"content": [{"type": "text", "text": text}]}});
        write(&path, &line.to_string());
        let connector = connector(home.path());
        let scan = connector.scan(&connector.default_roots(), None).unwrap();
        assert_eq!(scan[0].title.as_deref(), Some("review PR 237 please"));
        assert_eq!(scan[0].workspace, Some(PathBuf::from("/work/bridge")));
    }

    #[test]
    fn request_text_skips_harness_wrappers() {
        let t3 = "<timestamp>Mon</timestamp>\n<user_query>\n<t3_code_orchestration_instructions>## T3\nrules</t3_code_orchestration_instructions>\n\n<user_request>\nRebrand the app\n</user_request>\n<runtime_info>x</runtime_info>\n</user_query>";
        assert_eq!(request_text(t3), "Rebrand the app");
        let plain = "<timestamp>Mon</timestamp>\n<user_query>\nFix the bug\n</user_query>";
        assert_eq!(request_text(plain).trim(), "Fix the bug");
        assert_eq!(request_text("a < b and c"), "a < b and c");
    }

    #[test]
    fn malformed_line_marks_scan_incomplete() {
        let home = TempDir::new().unwrap();
        let project = home.path().join(".cursor/projects/p/agent-transcripts");
        write(&project.join("good/good.jsonl"), TRANSCRIPT);
        write(&project.join("bad/bad.jsonl"), "{not json");
        let connector = connector(home.path());
        let scan = connector.scan(&connector.default_roots(), None).unwrap();
        assert!(!scan.complete);
        assert_eq!(scan.len(), 1);
    }

    #[test]
    fn decodes_project_dir_against_filesystem() {
        let root = TempDir::new().unwrap();
        let repo = root.path().join("my-repo/.config");
        std::fs::create_dir_all(&repo).unwrap();
        let encoded = format!(
            "{}-my-repo-config",
            root.path()
                .to_string_lossy()
                .trim_start_matches('/')
                .replace('/', "-")
        );
        assert_eq!(decode_project_dir(&encoded), Some(repo));
        assert_eq!(decode_project_dir("empty-window-does-not-exist"), None);
    }
}
