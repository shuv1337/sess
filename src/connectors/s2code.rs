//! Reader for s2code's per-thread `s2code-thread-export.v1` archives.
//!
//! Export files are an unredacted trust boundary. Keep diagnostics structural:
//! paths, line numbers, record types, and error categories only.

use std::cell::RefCell;
use std::collections::HashSet;
use std::fs::File;
use std::io::{self, BufRead, BufReader, Read};
use std::path::{Path, PathBuf};
use std::rc::Rc;

use anyhow::Result;
use serde_json::Value;
use sha2::{Digest, Sha256};

use super::{
    Connector, ConnectorScan, ScanSummary, SourceInventory, SourceKind, SourceRole, SourceRoot,
    file_modified_since, parse_role, root_paths, s2code_homes, source_file,
};
use crate::model::{
    Agent, Conversation, ConversationMetadata, Message, Role, normalize_native_id, parse_timestamp,
};

const SCHEMA_VERSION: &str = "s2code-thread-export.v1";
const PARSER_REVISION: &str = "1";
const MAX_LINE_BYTES: usize = 32 * 1024 * 1024;
const MAX_DECOMPRESSED_BYTES: usize = 512 * 1024 * 1024;
const MAX_MESSAGE_TEXT_BYTES: usize = 64 * 1024 * 1024;
const ZSTD_WINDOW_LOG_MAX: u32 = 25;
const FOUR_KIB: usize = 4 * 1024;
const EIGHT_KIB: usize = 8 * 1024;

pub struct S2CodeConnector {
    home_dir: Option<PathBuf>,
    s2code_home: Option<PathBuf>,
    /// Relocated roots already discovered by the caller (source home views).
    relocated: Option<s2code_homes::ProviderRoots>,
}

impl S2CodeConnector {
    pub fn new() -> Self {
        Self::with_homes(dirs::home_dir(), s2code_homes::env_home())
    }

    pub(crate) fn with_homes(home_dir: Option<PathBuf>, s2code_home: Option<PathBuf>) -> Self {
        Self {
            home_dir,
            s2code_home,
            relocated: None,
        }
    }

    /// A connector over an archived home that never consults the environment.
    pub(crate) fn for_view(home_dir: PathBuf, relocated: s2code_homes::ProviderRoots) -> Self {
        Self {
            relocated: Some(relocated),
            ..Self::with_homes(Some(home_dir), None)
        }
    }

    fn files_in_root(root: &Path) -> Result<Vec<PathBuf>> {
        let mut files = Vec::new();
        if !root.is_dir() {
            return Ok(files);
        }
        for entry in std::fs::read_dir(root)? {
            let entry = entry?;
            let name = entry.file_name();
            let name = name.to_string_lossy();
            if name.starts_with('.') || !name.ends_with(".jsonl.zst") {
                continue;
            }
            if entry.path().is_file() {
                files.push(entry.path());
            }
        }
        files.sort();
        Ok(files)
    }

    fn scan_matching_streaming(
        &self,
        roots: &[PathBuf],
        since_ts: Option<i64>,
        scan_kind: &'static str,
        should_parse: &dyn Fn(&Path) -> Result<bool>,
        visitor: &mut dyn FnMut(Conversation) -> Result<()>,
    ) -> Result<ScanSummary> {
        let mut conversations = 0usize;
        let mut complete = true;

        for root in roots {
            let files = match Self::files_in_root(root) {
                Ok(files) => files,
                Err(_) => {
                    complete = false;
                    tracing::warn!(
                        agent = Agent::S2Code.slug(),
                        source_path = %root.display(),
                        line = 0,
                        record_type = "directory",
                        error_category = "enumeration",
                        "Failed to enumerate s2code exports"
                    );
                    continue;
                }
            };
            let files_discovered = files.len();
            let mut files_parsed = 0usize;
            let mut parse_errors = 0usize;
            let mut seen_ids = HashSet::new();

            for path in files {
                if !should_parse(&path)? {
                    continue;
                }
                match parse_export(&path) {
                    Ok(conversation) => {
                        files_parsed += 1;
                        let external_id = conversation
                            .external_id
                            .as_deref()
                            .expect("a valid export always has a thread ID");
                        if !seen_ids.insert(external_id.to_string()) {
                            tracing::warn!(
                                agent = Agent::S2Code.slug(),
                                source_path = %path.display(),
                                line = 1,
                                record_type = "header",
                                error_category = "duplicate_thread_id",
                                "Conflicting s2code thread export"
                            );
                        }
                        visitor(conversation)?;
                        conversations += 1;
                    }
                    Err(failure) => {
                        complete = false;
                        parse_errors += 1;
                        tracing::warn!(
                            agent = Agent::S2Code.slug(),
                            source_path = %path.display(),
                            line = failure.line,
                            record_type = failure.record_type,
                            error_category = failure.category,
                            "Failed to parse s2code export"
                        );
                    }
                }
            }

            tracing::debug!(
                agent = Agent::S2Code.slug(),
                root = %root.display(),
                since_ts,
                scan_kind,
                files_discovered,
                files_parsed,
                parse_errors,
                "Completed s2code export scan"
            );
        }

        Ok(ScanSummary {
            conversations,
            complete,
        })
    }
}

impl Default for S2CodeConnector {
    fn default() -> Self {
        Self::new()
    }
}

impl Connector for S2CodeConnector {
    fn agent(&self) -> Agent {
        Agent::S2Code
    }

    fn detect(&self) -> bool {
        self.roots_with_origin()
            .iter()
            .any(|root| root.path.is_dir())
    }

    fn default_roots(&self) -> Vec<PathBuf> {
        root_paths(self.roots_with_origin())
    }

    fn roots_with_origin(&self) -> Vec<SourceRoot> {
        s2code_homes::resolve(
            self.relocated.as_ref(),
            self.home_dir.as_deref(),
            self.s2code_home.as_deref(),
        )
        .transcripts
    }

    fn scan(&self, roots: &[PathBuf], since_ts: Option<i64>) -> Result<ConnectorScan> {
        let mut rows = Vec::new();
        let summary = self.scan_streaming(roots, since_ts, &mut |row| {
            rows.push(row);
            Ok(())
        })?;
        Ok(ConnectorScan::new(rows, summary.complete))
    }

    fn scan_streaming(
        &self,
        roots: &[PathBuf],
        since_ts: Option<i64>,
        visitor: &mut dyn FnMut(Conversation) -> Result<()>,
    ) -> Result<ScanSummary> {
        self.scan_matching_streaming(
            roots,
            since_ts,
            "mtime",
            &|path| Ok(file_modified_since(path, since_ts)),
            visitor,
        )
    }

    fn scan_unindexed_sources(
        &self,
        roots: &[PathBuf],
        since_ts: Option<i64>,
        is_indexed: &dyn Fn(&Path) -> Result<bool>,
    ) -> Result<ConnectorScan> {
        let mut rows = Vec::new();
        let summary =
            self.scan_unindexed_sources_streaming(roots, since_ts, is_indexed, &mut |row| {
                rows.push(row);
                Ok(())
            })?;
        Ok(ConnectorScan::new(rows, summary.complete))
    }

    fn scan_unindexed_sources_streaming(
        &self,
        roots: &[PathBuf],
        since_ts: Option<i64>,
        is_indexed: &dyn Fn(&Path) -> Result<bool>,
        visitor: &mut dyn FnMut(Conversation) -> Result<()>,
    ) -> Result<ScanSummary> {
        let Some(_) = since_ts else {
            return Ok(ScanSummary {
                conversations: 0,
                complete: true,
            });
        };
        self.scan_matching_streaming(
            roots,
            since_ts,
            "unindexed-backstop",
            &|path| {
                if file_modified_since(path, since_ts) {
                    return Ok(false);
                }
                Ok(!is_indexed(path)?)
            },
            visitor,
        )
    }

    fn scan_paths_streaming(
        &self,
        roots: &[PathBuf],
        targets: &HashSet<PathBuf>,
        visitor: &mut dyn FnMut(Conversation) -> Result<()>,
    ) -> Result<ScanSummary> {
        self.scan_matching_streaming(
            roots,
            None,
            "paths",
            &|path| Ok(targets.contains(path)),
            visitor,
        )
    }

    fn parser_revision(&self) -> Option<&'static str> {
        Some(PARSER_REVISION)
    }

    fn inventory(&self, roots: &[PathBuf]) -> Result<SourceInventory> {
        let mut inventory = SourceInventory {
            complete: true,
            ..Default::default()
        };
        for root in roots {
            match Self::files_in_root(root) {
                Ok(files) => {
                    for path in files {
                        inventory.push(path, SourceKind::File, SourceRole::Indexable);
                    }
                }
                Err(_) => inventory.complete = false,
            }
        }
        Ok(inventory)
    }
}

#[derive(Debug)]
struct ParseFailure {
    line: usize,
    record_type: &'static str,
    category: &'static str,
}

impl ParseFailure {
    fn new(line: usize, record_type: &'static str, category: &'static str) -> Self {
        Self {
            line,
            record_type,
            category,
        }
    }
}

struct HashingReader<R> {
    inner: R,
    hasher: Rc<RefCell<Sha256>>,
}

impl<R: Read> Read for HashingReader<R> {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        let read = self.inner.read(buffer)?;
        self.hasher.borrow_mut().update(&buffer[..read]);
        Ok(read)
    }
}

struct LimitedReader<R> {
    inner: R,
    bytes_read: usize,
    limit: usize,
    limit_exceeded: bool,
}

impl<R> LimitedReader<R> {
    fn new(inner: R, limit: usize) -> Self {
        Self {
            inner,
            bytes_read: 0,
            limit,
            limit_exceeded: false,
        }
    }
}

impl<R: Read> Read for LimitedReader<R> {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        if self.bytes_read == self.limit {
            let mut probe = [0u8; 1];
            let read = self.inner.read(&mut probe)?;
            if read == 0 {
                return Ok(0);
            }
            self.limit_exceeded = true;
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "decompressed byte limit exceeded",
            ));
        }
        let allowed = buffer.len().min(self.limit - self.bytes_read);
        let read = self.inner.read(&mut buffer[..allowed])?;
        self.bytes_read += read;
        Ok(read)
    }
}

enum GuardedLine {
    Eof,
    Line(Vec<u8>),
    TooLong,
}

fn read_guarded_line(reader: &mut impl BufRead) -> io::Result<GuardedLine> {
    let mut line = Vec::new();
    let mut too_long = false;
    let mut saw_bytes = false;
    loop {
        let available = reader.fill_buf()?;
        if available.is_empty() {
            return if !saw_bytes {
                Ok(GuardedLine::Eof)
            } else if too_long {
                Ok(GuardedLine::TooLong)
            } else {
                Ok(GuardedLine::Line(line))
            };
        }
        saw_bytes = true;
        let take = available
            .iter()
            .position(|byte| *byte == b'\n')
            .map_or(available.len(), |position| position + 1);
        let ended = available[..take].last() == Some(&b'\n');
        let content_bytes = take - usize::from(ended);
        if !too_long {
            if line.len().saturating_add(content_bytes) > MAX_LINE_BYTES {
                too_long = true;
                line = Vec::new();
            } else {
                line.extend_from_slice(&available[..take]);
            }
        }
        reader.consume(take);
        if ended {
            return if too_long {
                Ok(GuardedLine::TooLong)
            } else {
                Ok(GuardedLine::Line(line))
            };
        }
    }
}

fn parse_export(path: &Path) -> std::result::Result<Conversation, ParseFailure> {
    parse_export_with_limits(path, MAX_DECOMPRESSED_BYTES, MAX_MESSAGE_TEXT_BYTES)
}

fn parse_export_with_limits(
    path: &Path,
    max_decompressed_bytes: usize,
    max_message_text_bytes: usize,
) -> std::result::Result<Conversation, ParseFailure> {
    let file = File::open(path).map_err(|_| ParseFailure::new(0, "file", "open"))?;
    let hasher = Rc::new(RefCell::new(Sha256::new()));
    let hashing_reader = HashingReader {
        inner: file,
        hasher: Rc::clone(&hasher),
    };
    let mut decoder =
        zstd::Decoder::new(hashing_reader).map_err(|_| ParseFailure::new(0, "zstd", "decode"))?;
    decoder
        .window_log_max(ZSTD_WINDOW_LOG_MAX)
        .map_err(|_| ParseFailure::new(0, "zstd", "window_limit"))?;
    // Concatenated frames are valid RFC 8878 streams (for example, a trailing
    // empty checksummed frame). The decoder verifies every frame's checksum and
    // fails on truncated frames or non-zstd trailing bytes while reading to EOF.
    let limited = LimitedReader::new(decoder, max_decompressed_bytes);
    let mut reader = BufReader::new(limited);
    let mut header: Option<Value> = None;
    let mut messages = Vec::new();
    let mut message_text_bytes = 0usize;
    let mut line_number = 0usize;

    loop {
        line_number += 1;
        let line = read_guarded_line(&mut reader).map_err(|_| {
            let category = if reader.get_ref().limit_exceeded {
                "decompressed_limit"
            } else {
                "decode"
            };
            ParseFailure::new(line_number, "zstd", category)
        })?;
        let line = match line {
            GuardedLine::Eof => break,
            GuardedLine::TooLong => {
                if line_number == 1 {
                    return Err(ParseFailure::new(1, "header", "line_too_long"));
                }
                tracing::warn!(
                    agent = Agent::S2Code.slug(),
                    source_path = %path.display(),
                    line = line_number,
                    record_type = "unknown",
                    error_category = "line_too_long",
                    "Skipped oversized s2code export record"
                );
                continue;
            }
            GuardedLine::Line(line) => line,
        };

        let value: Value = serde_json::from_slice(&line)
            .map_err(|_| ParseFailure::new(line_number, "unknown", "invalid_json"))?;
        let record_type = value
            .get("recordType")
            .and_then(Value::as_str)
            .unwrap_or("unknown");

        if line_number == 1 {
            if record_type != "header" {
                return Err(ParseFailure::new(
                    line_number,
                    static_record_type(record_type),
                    "header_not_first",
                ));
            }
            if value.get("schemaVersion").and_then(Value::as_str) != Some(SCHEMA_VERSION) {
                return Err(ParseFailure::new(
                    line_number,
                    "header",
                    "unknown_schema_version",
                ));
            }
            if value
                .get("threadId")
                .and_then(Value::as_str)
                .is_none_or(|thread_id| thread_id.trim().is_empty())
            {
                return Err(ParseFailure::new(line_number, "header", "invalid_header"));
            }
            header = Some(value);
            continue;
        }

        if record_type == "header" {
            return Err(ParseFailure::new(line_number, "header", "header_not_first"));
        }
        match record_type {
            "message" => {
                let Some(text) = value.get("text").and_then(Value::as_str) else {
                    log_skipped_record(path, line_number, "message", "invalid_record");
                    continue;
                };
                let Some(role) = value
                    .get("role")
                    .and_then(Value::as_str)
                    .and_then(parse_role)
                else {
                    log_skipped_record(path, line_number, "message", "unknown_role");
                    continue;
                };
                let idx = messages.len();
                push_message(
                    &mut messages,
                    &mut message_text_bytes,
                    max_message_text_bytes,
                    Message {
                        idx,
                        role,
                        content: text.to_string(),
                        timestamp: value.get("createdAt").and_then(parse_timestamp),
                        model: None,
                    },
                    line_number,
                    "message",
                )?;
            }
            "turn_item" => {
                let item_type = value
                    .get("type")
                    .and_then(Value::as_str)
                    .unwrap_or("unknown");
                if let Some(content) = reduce_turn_item(item_type, value.get("payload")) {
                    let idx = messages.len();
                    push_message(
                        &mut messages,
                        &mut message_text_bytes,
                        max_message_text_bytes,
                        Message {
                            idx,
                            role: Role::Tool,
                            content,
                            timestamp: value.get("updatedAt").and_then(parse_timestamp),
                            model: None,
                        },
                        line_number,
                        "turn_item",
                    )?;
                }
            }
            _ => {}
        }
    }
    let limited = reader.into_inner();
    let decoder = limited.inner;
    let mut compressed = decoder.finish();
    // The multi-frame decoder reads through every frame to EOF (hashing all
    // compressed bytes). Keep a final guard against any unread trailing bytes.
    if !compressed
        .fill_buf()
        .map_err(|_| ParseFailure::new(line_number, "zstd", "decode"))?
        .is_empty()
    {
        return Err(ParseFailure::new(line_number, "zstd", "trailing_data"));
    }

    let header = header.ok_or_else(|| ParseFailure::new(0, "header", "missing_header"))?;
    let source = source_file(path).ok_or_else(|| ParseFailure::new(0, "file", "metadata"))?;
    let digest = hasher.borrow().clone().finalize();
    let thread_id = header
        .get("threadId")
        .and_then(Value::as_str)
        .expect("validated header thread ID")
        .to_string();
    let lineage = header.get("lineage");
    let parent_external_id = lineage
        .and_then(|lineage| lineage.get("parentThreadId"))
        .and_then(Value::as_str)
        .map(str::to_string);
    let logical_session_id = lineage
        .and_then(|lineage| lineage.get("rootThreadId"))
        .and_then(Value::as_str)
        .map(str::to_string);
    let child = lineage
        .and_then(|lineage| lineage.get("relationshipToParent"))
        .and_then(Value::as_str)
        == Some("subagent")
        || header
            .get("delegatedFrom")
            .is_some_and(|value| !value.is_null());
    let started_at = header.get("createdAt").and_then(parse_timestamp);
    let ended_at = header.get("updatedAt").and_then(parse_timestamp);
    let mut links: Vec<_> = header
        .get("providerThreads")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(|provider_thread| {
            normalize_native_id(
                provider_thread.get("driver")?.as_str()?,
                provider_thread.get("nativeId").and_then(Value::as_str),
            )
        })
        .collect();
    links.sort_by(|left, right| {
        left.agent
            .slug()
            .cmp(right.agent.slug())
            .then_with(|| left.external_id.cmp(&right.external_id))
    });
    links.dedup();

    Ok(Conversation {
        agent: Agent::S2Code,
        external_id: Some(thread_id),
        title: header
            .get("title")
            .and_then(Value::as_str)
            .map(str::to_string),
        workspace: header
            .get("worktreePath")
            .and_then(Value::as_str)
            .or_else(|| header.get("projectPath").and_then(Value::as_str))
            .map(PathBuf::from),
        source_path: path.to_path_buf(),
        source_files: vec![source],
        source_fingerprint: format!("s2code:{PARSER_REVISION}:{digest:x}"),
        started_at,
        ended_at,
        messages,
        usage: Vec::new(),
        metadata: ConversationMetadata {
            logical_session_id,
            parent_external_id,
            record_kind: Some(if child { "child_agent" } else { "top_level" }.to_string()),
            is_synthetic: false,
        },
        links,
        host: crate::model::default_host(),
        logical_source_key: None,
        source_digests: Vec::new(),
    })
}

fn push_message(
    messages: &mut Vec<Message>,
    message_text_bytes: &mut usize,
    max_message_text_bytes: usize,
    message: Message,
    line: usize,
    record_type: &'static str,
) -> std::result::Result<(), ParseFailure> {
    let total = message_text_bytes.saturating_add(message.content.len());
    if total > max_message_text_bytes {
        return Err(ParseFailure::new(line, record_type, "message_text_limit"));
    }
    *message_text_bytes = total;
    messages.push(message);
    Ok(())
}

fn static_record_type(record_type: &str) -> &'static str {
    match record_type {
        "header" => "header",
        "message" => "message",
        "run" => "run",
        "turn_item" => "turn_item",
        _ => "unknown",
    }
}

fn log_skipped_record(path: &Path, line: usize, record_type: &'static str, category: &'static str) {
    tracing::warn!(
        agent = Agent::S2Code.slug(),
        source_path = %path.display(),
        line,
        record_type,
        error_category = category,
        "Skipped invalid s2code export record"
    );
}

fn reduce_turn_item(item_type: &str, payload: Option<&Value>) -> Option<String> {
    let payload = payload?.as_object()?;
    match item_type {
        "command_execution" => {
            let command = payload.get("input").map(render_value).unwrap_or_default();
            let exit_code = payload
                .get("exitCode")
                .map(render_value)
                .unwrap_or_else(|| "unknown".to_string());
            let output = payload.get("output").map(render_value).unwrap_or_default();
            Some(format!(
                "command_execution\ncommand: {command}\nexit_code: {exit_code}\noutput:\n{}",
                cap_head_tail(&output, FOUR_KIB)
            ))
        }
        "dynamic_tool" => {
            let name = payload
                .get("toolName")
                .and_then(Value::as_str)
                .unwrap_or("unknown");
            let arguments = payload.get("input").map(render_value).unwrap_or_default();
            let result = payload.get("output").map(render_value).unwrap_or_default();
            Some(format!(
                "dynamic_tool\nname: {name}\narguments:\n{}\nresult:\n{}",
                arguments,
                cap_prefix(&result, FOUR_KIB)
            ))
        }
        "file_change" => {
            let mut paths = Vec::new();
            if let Some(path) = payload.get("fileName").and_then(Value::as_str) {
                paths.push(path.to_string());
            }
            if let Some(changes) = payload.get("changes").and_then(Value::as_array) {
                paths.extend(changes.iter().filter_map(|change| {
                    change
                        .get("path")
                        .and_then(Value::as_str)
                        .map(str::to_string)
                }));
            }
            paths.sort();
            paths.dedup();
            let additions = payload
                .get("additions")
                .and_then(Value::as_u64)
                .unwrap_or(0);
            let deletions = payload
                .get("deletions")
                .and_then(Value::as_u64)
                .unwrap_or(0);
            Some(format!(
                "file_change\npaths:\n{}\nadditions: {additions}\ndeletions: {deletions}",
                paths.join("\n")
            ))
        }
        "reasoning" => payload
            .get("text")
            .and_then(Value::as_str)
            .map(|text| format!("reasoning\n{}", cap_prefix(text, EIGHT_KIB))),
        _ => None,
    }
}

fn render_value(value: &Value) -> String {
    value
        .as_str()
        .map(str::to_string)
        .unwrap_or_else(|| serde_json::to_string(value).unwrap_or_default())
}

fn cap_head_tail(text: &str, cap: usize) -> String {
    if text.len() <= cap.saturating_mul(2) {
        return text.to_string();
    }
    format!(
        "{}\n… output truncated …\n{}",
        cap_prefix(text, cap),
        cap_suffix(text, cap)
    )
}

fn cap_prefix(text: &str, cap: usize) -> String {
    if text.len() <= cap {
        return text.to_string();
    }
    let hard = floor_char_boundary(text, cap);
    let prefix = &text[..hard];
    let cut = prefix
        .rfind('\n')
        .map(|index| index + 1)
        .filter(|index| *index > 0)
        .or_else(|| {
            prefix
                .char_indices()
                .rev()
                .find(|(_, ch)| ch.is_whitespace())
                .map(|(index, ch)| index + ch.len_utf8())
        })
        .unwrap_or(hard);
    text[..cut].to_string()
}

fn cap_suffix(text: &str, cap: usize) -> String {
    if text.len() <= cap {
        return text.to_string();
    }
    let start = ceil_char_boundary(text, text.len().saturating_sub(cap));
    let suffix = &text[start..];
    if start == 0 || text.as_bytes()[start - 1] == b'\n' {
        return suffix.to_string();
    }
    let offset = suffix
        .find('\n')
        .map(|index| index + 1)
        .or_else(|| {
            suffix
                .char_indices()
                .find(|(_, ch)| ch.is_whitespace())
                .map(|(index, ch)| index + ch.len_utf8())
        })
        .unwrap_or(0);
    text[start + offset..].to_string()
}

fn floor_char_boundary(text: &str, mut index: usize) -> usize {
    index = index.min(text.len());
    while index > 0 && !text.is_char_boundary(index) {
        index -= 1;
    }
    index
}

fn ceil_char_boundary(text: &str, mut index: usize) -> usize {
    index = index.min(text.len());
    while index < text.len() && !text.is_char_boundary(index) {
        index += 1;
    }
    index
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::Storage;
    use std::io::Write;
    use tempfile::TempDir;

    fn connector() -> S2CodeConnector {
        S2CodeConnector::with_homes(None, None)
    }

    fn encode_lines(lines: &[&str], checksum: bool) -> Vec<u8> {
        let mut encoder = zstd::Encoder::new(Vec::new(), 1).unwrap();
        encoder.include_checksum(checksum).unwrap();
        for line in lines {
            writeln!(encoder, "{line}").unwrap();
        }
        encoder.finish().unwrap()
    }

    fn minimal_header(thread_id: &str) -> String {
        format!(
            r#"{{"recordType":"header","schemaVersion":"{SCHEMA_VERSION}","threadId":"{thread_id}","title":"Test","createdAt":"2026-01-01T00:00:00Z","updatedAt":"2026-01-01T00:00:01Z","lineage":{{"rootThreadId":"{thread_id}"}}}}"#
        )
    }

    fn scan_export_with_limits(
        path: &Path,
        max_decompressed_bytes: usize,
        max_message_text_bytes: usize,
        visitor: &mut dyn FnMut(Conversation) -> Result<()>,
    ) -> Result<ScanSummary> {
        match parse_export_with_limits(path, max_decompressed_bytes, max_message_text_bytes) {
            Ok(conversation) => {
                visitor(conversation)?;
                Ok(ScanSummary {
                    conversations: 1,
                    complete: true,
                })
            }
            Err(_) => Ok(ScanSummary {
                conversations: 0,
                complete: false,
            }),
        }
    }

    #[test]
    fn fixture_maps_threads_and_bounded_tool_records() {
        let root =
            PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/s2code-export-v1");
        let scan = connector().scan(&[root], None).unwrap();
        assert!(scan.complete);
        assert_eq!(scan.conversations.len(), 3);
        let top = scan
            .conversations
            .iter()
            .find(|row| row.external_id.as_deref() == Some("019a0000-0000-7000-8000-000000000001"))
            .unwrap();
        let compressed = std::fs::read(&top.source_path).unwrap();
        let expected_digest = Sha256::digest(compressed);
        assert_eq!(
            top.source_fingerprint,
            format!("s2code:{PARSER_REVISION}:{expected_digest:x}")
        );
        assert_eq!(top.metadata.record_kind.as_deref(), Some("top_level"));
        assert_eq!(
            top.workspace.as_deref(),
            Some(Path::new("/fixture/worktrees/harbor-retry"))
        );
        assert!(top.usage.is_empty());
        assert_eq!(
            top.messages
                .iter()
                .filter(|message| message.role == Role::User)
                .count(),
            2
        );
        assert_eq!(
            top.messages
                .iter()
                .filter(|message| message.role == Role::Assistant)
                .count(),
            2
        );
        assert!(
            top.messages
                .iter()
                .any(|message| message.content.contains("output truncated"))
        );
        assert!(
            !top.messages
                .iter()
                .any(|message| message.content.contains("checkpoint"))
        );

        let child = scan
            .conversations
            .iter()
            .find(|row| row.metadata.record_kind.as_deref() == Some("child_agent"))
            .unwrap();
        assert_eq!(
            child.metadata.parent_external_id.as_deref(),
            Some("019a0000-0000-7000-8000-000000000001")
        );
        assert_eq!(
            child.metadata.logical_session_id.as_deref(),
            Some("019a0000-0000-7000-8000-000000000001")
        );

        let unsettled = scan
            .conversations
            .iter()
            .find(|row| row.external_id.as_deref() == Some("019a0000-0000-7000-8000-000000000003"))
            .unwrap();
        assert_eq!(
            unsettled.workspace.as_deref(),
            Some(Path::new("/fixture/projects/harbor"))
        );
        assert_eq!(unsettled.links.len(), 6);
    }

    #[test]
    fn caps_prefer_complete_lines_then_whitespace_then_utf8() {
        assert_eq!(cap_prefix("first line\nsecond line", 12), "first line\n");
        assert_eq!(cap_prefix("alpha beta gamma", 10), "alpha ");
        assert_eq!(cap_prefix("éééé", 5), "éé");
        assert_eq!(cap_suffix("first line\nsecond line", 12), "second line");
        assert_eq!(cap_suffix("prefix\nwhole line", 10), "whole line");
    }

    #[test]
    fn tool_reduction_preserves_full_commands_and_arguments_over_four_kib() {
        let long = "argument-without-secret ".repeat(240);
        assert!(long.len() > FOUR_KIB);
        let command = serde_json::json!({
            "input": long,
            "exitCode": 0,
            "output": "ok"
        });
        let reduced = reduce_turn_item("command_execution", Some(&command)).unwrap();
        assert!(reduced.contains(command["input"].as_str().unwrap()));

        let arguments = serde_json::json!({"value": "x".repeat(5 * 1024)});
        let dynamic = serde_json::json!({
            "toolName": "fixture_tool",
            "input": arguments,
            "output": "ok"
        });
        let reduced = reduce_turn_item("dynamic_tool", Some(&dynamic)).unwrap();
        assert!(reduced.contains(&serde_json::to_string(&arguments).unwrap()));
    }

    #[test]
    fn ignores_dotfiles_and_other_suffixes_and_ambient_home() {
        let temp = TempDir::new().unwrap();
        for name in [".hidden.jsonl.zst", "statev2.sqlite", "plain.jsonl"] {
            std::fs::write(temp.path().join(name), b"ignored").unwrap();
        }
        assert!(connector().default_roots().is_empty());
        let inventory = connector().inventory(&[temp.path().to_path_buf()]).unwrap();
        assert!(inventory.entries.is_empty());
    }

    #[test]
    fn bad_files_are_incomplete_and_good_file_still_streams() {
        let temp = TempDir::new().unwrap();
        std::fs::write(temp.path().join("broken.jsonl.zst"), b"not zstd").unwrap();
        let fixture = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("tests/fixtures/s2code-export-v1/019a0000-0000-7000-8000-000000000003__7edfd5def42701a65ecd267246abf619.jsonl.zst");
        std::fs::copy(fixture, temp.path().join("good.jsonl.zst")).unwrap();
        let scan = connector()
            .scan(&[temp.path().to_path_buf()], None)
            .unwrap();
        assert!(!scan.complete);
        assert_eq!(scan.conversations.len(), 1);
    }

    #[test]
    fn invalid_json_schema_and_missing_header_fail_their_files() {
        let temp = TempDir::new().unwrap();
        let cases = [
            ("bad-json.jsonl.zst", "{bad json"),
            (
                "new-schema.jsonl.zst",
                r#"{"recordType":"header","schemaVersion":"s2code-thread-export.v2","threadId":"new"}"#,
            ),
            (
                "missing-header.jsonl.zst",
                r#"{"recordType":"message","role":"user","text":"no header"}"#,
            ),
            (
                "blank-thread-id.jsonl.zst",
                r#"{"recordType":"header","schemaVersion":"s2code-thread-export.v1","threadId":"  "}"#,
            ),
        ];
        for (name, line) in cases {
            let file = File::create(temp.path().join(name)).unwrap();
            let mut encoder = zstd::Encoder::new(file, 1).unwrap();
            writeln!(encoder, "{line}").unwrap();
            encoder.finish().unwrap();
        }

        let scan = connector()
            .scan(&[temp.path().to_path_buf()], None)
            .unwrap();
        assert!(!scan.complete);
        assert!(scan.conversations.is_empty());
    }

    #[test]
    fn oversized_first_line_fails_as_a_header_error() {
        let temp = TempDir::new().unwrap();
        let path = temp.path().join("large-header.jsonl.zst");
        let file = File::create(&path).unwrap();
        let mut encoder = zstd::Encoder::new(file, 1).unwrap();
        encoder.write_all(&vec![b'x'; MAX_LINE_BYTES + 1]).unwrap();
        writeln!(encoder).unwrap();
        encoder.finish().unwrap();

        let failure = parse_export(&path).unwrap_err();
        assert_eq!(failure.line, 1);
        assert_eq!(failure.record_type, "header");
        assert_eq!(failure.category, "line_too_long");
    }

    #[test]
    fn truncated_checksum_frame_is_incomplete_and_emits_nothing() {
        let temp = TempDir::new().unwrap();
        let fixture = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("tests/fixtures/s2code-export-v1/019a0000-0000-7000-8000-000000000003__7edfd5def42701a65ecd267246abf619.jsonl.zst");
        let mut bytes = std::fs::read(fixture).unwrap();
        bytes.truncate(bytes.len() - 1);
        std::fs::write(temp.path().join("truncated.jsonl.zst"), bytes).unwrap();

        let scan = connector()
            .scan(&[temp.path().to_path_buf()], None)
            .unwrap();
        assert!(!scan.complete);
        assert!(scan.conversations.is_empty());
    }

    const EMPTY_ZSTD_FRAME: [u8; 13] = [
        0x28, 0xb5, 0x2f, 0xfd, 0x24, 0x00, 0x01, 0x00, 0x00, 0x99, 0xe9, 0xd8, 0x51,
    ];

    #[test]
    fn accepts_empty_trailing_zstd_frame_and_hashes_full_file() {
        let temp = TempDir::new().unwrap();
        let header = minimal_header("empty-trailer");
        let message = r#"{"recordType":"message","role":"assistant","text":"kept"}"#;
        let mut bytes = encode_lines(&[&header, message], true);
        bytes.extend(EMPTY_ZSTD_FRAME);
        let path = temp.path().join("empty-trailer.jsonl.zst");
        std::fs::write(&path, &bytes).unwrap();

        let conversation = parse_export(&path).unwrap();
        assert_eq!(conversation.messages.len(), 1);
        assert_eq!(conversation.messages[0].content, "kept");
        assert_eq!(
            conversation.source_fingerprint,
            format!("s2code:{PARSER_REVISION}:{:x}", Sha256::digest(&bytes))
        );
    }

    #[test]
    fn accepts_nonempty_multiframe_and_enforces_limit_across_frames() {
        let temp = TempDir::new().unwrap();
        let header = minimal_header("multi-frame");
        let message = r#"{"recordType":"message","role":"assistant","text":"from frame two"}"#;
        let mut bytes = encode_lines(&[&header], true);
        bytes.extend(encode_lines(&[message], true));
        let path = temp.path().join("multi-frame.jsonl.zst");
        std::fs::write(&path, &bytes).unwrap();

        let conversation = parse_export(&path).unwrap();
        assert_eq!(conversation.messages.len(), 1);
        assert_eq!(conversation.messages[0].content, "from frame two");

        let frame_one_decompressed = format!("{header}\n").len();
        let failure =
            parse_export_with_limits(&path, frame_one_decompressed, MAX_MESSAGE_TEXT_BYTES)
                .unwrap_err();
        assert_eq!(failure.category, "decompressed_limit");
    }

    #[test]
    fn rejects_trailing_garbage_after_valid_frame() {
        let temp = TempDir::new().unwrap();
        let header = minimal_header("trailing-garbage");
        let mut bytes = encode_lines(&[&header], true);
        bytes.extend(b"junk");
        let path = temp.path().join("trailing.jsonl.zst");
        std::fs::write(&path, bytes).unwrap();
        assert_eq!(parse_export(&path).unwrap_err().category, "decode");
    }

    #[test]
    fn rejects_truncated_second_frame_and_bad_second_frame_checksum() {
        let temp = TempDir::new().unwrap();
        let header = minimal_header("second-frame");
        let first = encode_lines(&[&header], true);
        let second = encode_lines(&[r#"{"recordType":"unknown"}"#], true);

        let mut truncated = first.clone();
        let mut cut = second.clone();
        cut.truncate(cut.len() - 1);
        truncated.extend(cut);
        let truncated_path = temp.path().join("truncated-second.jsonl.zst");
        std::fs::write(&truncated_path, truncated).unwrap();
        assert_eq!(
            parse_export(&truncated_path).unwrap_err().category,
            "decode"
        );

        let mut corrupt = first;
        let mut bad_second = second;
        *bad_second.last_mut().unwrap() ^= 0x01;
        corrupt.extend(bad_second);
        let corrupt_path = temp.path().join("checksum-second.jsonl.zst");
        std::fs::write(&corrupt_path, corrupt).unwrap();
        assert_eq!(parse_export(&corrupt_path).unwrap_err().category, "decode");
    }

    #[test]
    fn compressed_bomb_is_incomplete_and_preserves_existing_storage_row() {
        let temp = TempDir::new().unwrap();
        let export = temp.path().join("bomb.jsonl.zst");
        let data = temp.path().join("data");
        let header = minimal_header("bomb-thread");
        let initial_message = r#"{"recordType":"message","role":"user","text":"preserved"}"#;
        std::fs::write(&export, encode_lines(&[&header, initial_message], true)).unwrap();

        let mut storage = Storage::new(&data.join("sess.db")).unwrap();
        let initial =
            scan_export_with_limits(&export, 1024 * 1024, 1024 * 1024, &mut |conversation| {
                storage.upsert_conversation(&conversation)?;
                Ok(())
            })
            .unwrap();
        assert!(initial.complete);

        let file = File::create(&export).unwrap();
        let mut encoder = zstd::Encoder::new(file, 1).unwrap();
        writeln!(encoder, "{header}").unwrap();
        for _ in 0..40_000 {
            writeln!(encoder, "{{\"recordType\":\"unknown\"}}").unwrap();
        }
        encoder.finish().unwrap();
        assert!(std::fs::metadata(&export).unwrap().len() < 16 * 1024);

        let bomb = scan_export_with_limits(&export, 64 * 1024, 1024 * 1024, &mut |_| {
            anyhow::bail!("bomb must not reach visitor")
        })
        .unwrap();
        assert!(!bomb.complete);
        assert_eq!(bomb.conversations, 0);
        let stored = storage.get_all_conversations().unwrap();
        assert_eq!(stored.len(), 1);
        let conversation = storage.get_conversation(stored[0].id).unwrap().unwrap();
        assert_eq!(conversation.messages[0].content, "preserved");
    }

    #[test]
    fn accumulated_message_text_limit_fails_before_emitting() {
        let temp = TempDir::new().unwrap();
        let export = temp.path().join("message-limit.jsonl.zst");
        let header = minimal_header("message-limit");
        let first = serde_json::json!({
            "recordType": "message",
            "role": "user",
            "text": "a".repeat(40)
        })
        .to_string();
        let second = serde_json::json!({
            "recordType": "message",
            "role": "assistant",
            "text": "b".repeat(40)
        })
        .to_string();
        std::fs::write(&export, encode_lines(&[&header, &first, &second], true)).unwrap();

        let failure = parse_export_with_limits(&export, 1024 * 1024, 64).unwrap_err();
        assert_eq!(failure.line, 3);
        assert_eq!(failure.record_type, "message");
        assert_eq!(failure.category, "message_text_limit");
    }

    #[test]
    fn old_mtime_unindexed_backstop_streams_only_unknown_file() {
        let root =
            PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/s2code-export-v1");
        let mut visited = Vec::new();
        let summary = connector()
            .scan_unindexed_sources_streaming(
                &[root],
                Some(i64::MAX),
                &|path| Ok(!path.file_name().unwrap().to_string_lossy().contains("0003")),
                &mut |row| {
                    visited.push(row.external_id.unwrap());
                    Ok(())
                },
            )
            .unwrap();
        assert!(summary.complete);
        assert_eq!(visited, ["019a0000-0000-7000-8000-000000000003"]);
    }

    #[test]
    fn oversized_non_header_line_is_skipped() {
        let temp = TempDir::new().unwrap();
        let path = temp.path().join("large.jsonl.zst");
        let file = File::create(&path).unwrap();
        let mut encoder = zstd::Encoder::new(file, 1).unwrap();
        writeln!(encoder, "{{\"recordType\":\"header\",\"schemaVersion\":\"{SCHEMA_VERSION}\",\"threadId\":\"large\",\"title\":\"Large\",\"createdAt\":\"2026-01-01T00:00:00Z\",\"updatedAt\":\"2026-01-01T00:00:01Z\",\"lineage\":{{\"rootThreadId\":\"large\"}}}}") .unwrap();
        write!(encoder, "{{\"recordType\":\"unknown\",\"body\":\"").unwrap();
        encoder.write_all(&vec![b'x'; MAX_LINE_BYTES]).unwrap();
        writeln!(encoder, "\"}}").unwrap();
        writeln!(
            encoder,
            "{{\"recordType\":\"message\",\"role\":\"user\",\"text\":\"after\"}}"
        )
        .unwrap();
        encoder.finish().unwrap();

        let conversation = parse_export(&path).unwrap();
        assert_eq!(conversation.messages.len(), 1);
        assert_eq!(conversation.messages[0].content, "after");
    }
}
