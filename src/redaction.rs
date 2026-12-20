use std::borrow::Cow;
use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::OnceLock;

use anyhow::{Context, Result};
use regex::{Captures, Regex};
use serde::{Deserialize, Serialize};

use crate::model::Conversation;

/// Bump whenever the built-in redaction behavior changes.
pub const REDACTOR_VERSION: u32 = 6;
pub const EXTRA_PATTERNS_FILE: &str = "redaction-patterns.txt";

#[derive(Debug, Clone)]
enum Replacement {
    Whole,
    PreservePrefix,
    /// `regex` matches only the `KEY <op>` head; `value` is anchored at the
    /// head's end and parses the assigned value.
    SecretAssignment {
        value: Regex,
    },
    UrlPassword,
}

#[derive(Debug, Clone)]
struct Rule {
    kind: String,
    regex: Regex,
    replacement: Replacement,
}

#[derive(Debug, Clone)]
pub struct Redactor {
    rules: Vec<Rule>,
    fingerprint: String,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RedactionCounts {
    pub by_type: BTreeMap<String, usize>,
}

impl RedactionCounts {
    #[cfg(test)]
    pub fn total(&self) -> usize {
        self.by_type.values().sum()
    }

    pub fn merge(&mut self, other: &Self) {
        for (kind, count) in &other.by_type {
            *self.by_type.entry(kind.clone()).or_default() += count;
        }
    }

    fn record(&mut self, kind: &str, count: usize) {
        if count > 0 {
            *self.by_type.entry(kind.to_string()).or_default() += count;
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RedactedText {
    pub text: String,
    pub counts: RedactionCounts,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ConversationRedaction {
    pub counts: RedactionCounts,
    pub title_changed: bool,
    pub messages_changed: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct RedactionMigrationState {
    pub version: u32,
    pub fingerprint: String,
    pub completed_at: i64,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RedactionMigrationReport {
    pub conversations_scanned: usize,
    pub conversations_changed: usize,
    pub titles_changed: usize,
    pub messages_changed: usize,
    pub counts: RedactionCounts,
    pub rebuilt_tantivy: bool,
}

impl Redactor {
    pub fn load_default() -> Result<Self> {
        let path = dirs::config_dir().map(|dir| dir.join("sess").join(EXTRA_PATTERNS_FILE));
        Self::from_optional_file(path.as_deref())
    }

    pub fn from_optional_file(path: Option<&Path>) -> Result<Self> {
        let extra = match path {
            Some(path)
                if path.try_exists().with_context(|| {
                    format!(
                        "Failed to inspect extra redaction patterns at {}",
                        path.display()
                    )
                })? =>
            {
                Some(fs::read(path).with_context(|| {
                    format!(
                        "Failed to read extra redaction patterns at {}",
                        path.display()
                    )
                })?)
            }
            _ => None,
        };
        Self::from_extra_bytes(path.map(Path::to_path_buf), extra.as_deref())
    }

    #[cfg(test)]
    pub fn without_extra_patterns() -> Result<Self> {
        Self::from_extra_bytes(None, None)
    }

    fn from_extra_bytes(path: Option<PathBuf>, extra: Option<&[u8]>) -> Result<Self> {
        let mut rules = builtin_rules()?;
        if let Some(bytes) = extra {
            let contents = std::str::from_utf8(bytes)
                .context("Extra redaction patterns must be UTF-8 text in TYPE<TAB>REGEX format")?;
            rules.extend(parse_extra_rules(contents, path.as_deref())?);
        }

        let mut hasher = blake3::Hasher::new();
        hasher.update(b"sess-redactor-fingerprint-v1\0");
        hasher.update(&REDACTOR_VERSION.to_le_bytes());
        match extra {
            Some(bytes) => {
                hasher.update(b"present\0");
                hasher.update(bytes);
            }
            None => {
                hasher.update(b"absent\0");
            }
        };

        Ok(Self {
            rules,
            fingerprint: format!("v{}:{}", REDACTOR_VERSION, hasher.finalize().to_hex()),
        })
    }

    pub fn fingerprint(&self) -> &str {
        &self.fingerprint
    }

    pub fn source_fingerprint(&self, source_fingerprint: &str) -> String {
        let mut hasher = blake3::Hasher::new();
        hasher.update(b"sess-redacted-source-v1\0");
        hasher.update(source_fingerprint.as_bytes());
        hasher.update(b"\0");
        hasher.update(self.fingerprint.as_bytes());
        hasher.finalize().to_hex().to_string()
    }

    pub fn redact(&self, text: &str) -> RedactedText {
        let mut output = Cow::Borrowed(text);
        let mut counts = RedactionCounts::default();
        for rule in &self.rules {
            if let Some((next, count)) = apply_rule(&output, rule) {
                output = Cow::Owned(next);
                counts.record(&rule.kind, count);
            }
        }
        if let Some(next) = redact_marker_fallbacks(&output, &mut counts) {
            output = Cow::Owned(next);
        }
        RedactedText {
            text: output.into_owned(),
            counts,
        }
    }

    pub fn redact_conversation(&self, conversation: &mut Conversation) -> ConversationRedaction {
        let mut result = ConversationRedaction::default();

        if let Some(title) = conversation.title.as_mut() {
            let redacted = self.redact(title);
            let normalized = redacted
                .text
                .lines()
                .map(str::trim)
                .find(|line| !line.is_empty())
                .unwrap_or("")
                .to_string();
            result.title_changed = normalized != *title;
            result.counts.merge(&redacted.counts);
            *title = normalized;
        }

        for message in &mut conversation.messages {
            let redacted = self.redact(&message.content);
            if redacted.text != message.content {
                result.messages_changed += 1;
            }
            result.counts.merge(&redacted.counts);
            message.content = redacted.text;
        }

        for usage in &mut conversation.usage {
            for value in [
                &mut usage.metadata.task,
                &mut usage.metadata.billing_base_url,
            ] {
                if let Some(text) = value.as_mut() {
                    let redacted = self.redact(text);
                    result.counts.merge(&redacted.counts);
                    *text = redacted.text;
                }
            }
        }

        conversation.source_fingerprint = self.source_fingerprint(&conversation.source_fingerprint);
        result
    }
}

fn builtin_rules() -> Result<Vec<Rule>> {
    let value = Regex::new(&assignment_value_pattern())
        .context("Invalid built-in assignment value pattern")?;
    let definitions = [
        (
            "private_key",
            r"(?m)[ \t]*-----BEGIN (?:(?:RSA |EC |DSA |OPENSSH |ENCRYPTED )?PRIVATE KEY|PGP PRIVATE KEY BLOCK)-----[ \t]*(?:\r?\n|\\n)(?:(?:[ \t]*[A-Za-z][A-Za-z0-9-]*:[^\r\n]*(?:\r?\n|\\n))|(?:[ \t]*[A-Za-z0-9+/=]{1,80}[ \t]*(?:\r?\n|\\n))|(?:[ \t]*(?:\r?\n|\\n)))*[ \t]*-----END (?:(?:RSA |EC |DSA |OPENSSH |ENCRYPTED )?PRIVATE KEY|PGP PRIVATE KEY BLOCK)-----".to_string(),
            Replacement::Whole,
        ),
        (
            "private_key",
            r"(?m)[ \t]*-----BEGIN (?:(?:RSA |EC |DSA |OPENSSH |ENCRYPTED )?PRIVATE KEY|PGP PRIVATE KEY BLOCK)-----[ \t]*(?:\r?\n|\\n)(?:(?:[ \t]*[A-Za-z][A-Za-z0-9-]*:[^\r\n]*(?:\r?\n|\\n))|(?:[ \t]*(?:\r?\n|\\n)))*?(?:[ \t]*[A-Za-z0-9+/=]{16,80}[ \t]*(?:(?:\r?\n|\\n)|$)){1,}".to_string(),
            Replacement::Whole,
        ),
        // Legacy fallback titles were truncated to their first line before the
        // redaction boundary, leaving only the BEGIN header. Replace that
        // precise header without consuming any surrounding prose.
        (
            "private_key",
            r"-----BEGIN (?:RSA |EC |DSA |OPENSSH |ENCRYPTED )?PRIVATE KEY-----|-----BEGIN PGP PRIVATE KEY BLOCK-----".to_string(),
            Replacement::Whole,
        ),
        (
            "bearer_token",
            r#"(?i)(?P<prefix>Authorization\\?[\"']?[ \t]*:[ \t]*\\?[\"']?Bearer[ \t]+)[A-Za-z0-9._~+/=-]{8,}"#.to_string(),
            Replacement::PreservePrefix,
        ),
        (
            "basic_auth",
            r#"(?i)(?P<prefix>Authorization\\?[\"']?[ \t]*:[ \t]*\\?[\"']?Basic[ \t]+)[A-Za-z0-9+/=]{8,}"#.to_string(),
            Replacement::PreservePrefix,
        ),
        (
            "anthropic_api_key",
            r"(?P<prefix>^|[^A-Za-z0-9_-])sk-ant-[A-Za-z0-9_-]{16,}".to_string(),
            Replacement::PreservePrefix,
        ),
        (
            "stripe_key",
            r"(?P<prefix>^|[^A-Za-z0-9_-])(?:sk|rk)_live_[A-Za-z0-9]{16,}".to_string(),
            Replacement::PreservePrefix,
        ),
        (
            "slack_token",
            r"(?P<prefix>^|[^A-Za-z0-9_-])xox[baprs]-[A-Za-z0-9-]{16,}".to_string(),
            Replacement::PreservePrefix,
        ),
        (
            "google_api_key",
            r"(?P<prefix>^|[^A-Za-z0-9_-])AIza[A-Za-z0-9_-]{20,}".to_string(),
            Replacement::PreservePrefix,
        ),
        (
            "npm_token",
            r"(?P<prefix>^|[^A-Za-z0-9_-])npm_[A-Za-z0-9]{20,}".to_string(),
            Replacement::PreservePrefix,
        ),
        (
            "gitlab_token",
            r"(?P<prefix>^|[^A-Za-z0-9_-])glpat-[A-Za-z0-9_-]{16,}".to_string(),
            Replacement::PreservePrefix,
        ),
        (
            "openai_api_key",
            r"(?P<prefix>^|[^A-Za-z0-9_-])sk-[A-Za-z0-9_-]{15,}[A-Za-z0-9]".to_string(),
            Replacement::PreservePrefix,
        ),
        (
            "github_token",
            r"(?P<prefix>^|[^A-Za-z0-9_-])(?:gh[opusr]_[A-Za-z0-9]{20,}|github_pat_[A-Za-z0-9_]{20,})".to_string(),
            Replacement::PreservePrefix,
        ),
        (
            "aws_secret_access_key",
            assignment_pattern("(?P<key>aws_secret_access_key)"),
            Replacement::SecretAssignment {
                value: value.clone(),
            },
        ),
        (
            "aws_access_key_id",
            r"\b(?:AKIA|ASIA)[A-Z0-9]{16}\b".to_string(),
            Replacement::Whole,
        ),
        (
            "jwt",
            r"(?P<prefix>^|[^A-Za-z0-9_-])eyJ[A-Za-z0-9_-]{5,}\.[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{16,}"
                .to_string(),
            Replacement::PreservePrefix,
        ),
        (
            "jwt",
            r"(?P<prefix>^|[^A-Za-z0-9_-])eyJ[A-Za-z0-9_-]{5,}\.[A-Za-z0-9_-]{8,}(?:\.[A-Za-z0-9_-]{0,15})?"
                .to_string(),
            Replacement::PreservePrefix,
        ),
        (
            "url_password",
            r"(?i)(?P<prefix>\b[a-z][a-z0-9+.-]*://[^/\s:@]+:)(?P<secret>[^@\s/]+)(?P<suffix>@)"
                .to_string(),
            Replacement::UrlPassword,
        ),
        (
            "credential",
            assignment_pattern(
                "(?P<key>[A-Z0-9_.-]*(?:TOKEN|SECRET|PASSWORD|PASSWD|API[_-]?KEY|APIKEY|PRIVATE[_-]?KEY|CREDENTIAL)[A-Z0-9_.-]*)",
            ),
            Replacement::SecretAssignment {
                value: value.clone(),
            },
        ),
        (
            "credential",
            r"(?i)--(?P<key>[A-Z0-9-]*(?:TOKEN|SECRET|PASSWORD|PASSWD|API-?KEY|APIKEY|PRIVATE-?KEY|CREDENTIAL)[A-Z0-9-]*)(?:[ \t]*=[ \t]*|[ \t]+)"
                .to_string(),
            Replacement::SecretAssignment {
                value: value.clone(),
            },
        ),
    ];

    definitions
        .into_iter()
        .map(|(kind, pattern, replacement)| {
            Ok(Rule {
                kind: kind.to_string(),
                regex: Regex::new(&pattern)
                    .with_context(|| format!("Invalid built-in {kind} redaction pattern"))?,
                replacement,
            })
        })
        .collect()
}

fn parse_extra_rules(contents: &str, path: Option<&Path>) -> Result<Vec<Rule>> {
    let display = path
        .map(|path| path.display().to_string())
        .unwrap_or_else(|| "extra redaction patterns".to_string());
    let mut rules = Vec::new();

    for (index, raw_line) in contents.lines().enumerate() {
        let line_number = index + 1;
        let line = raw_line.strip_suffix('\r').unwrap_or(raw_line);
        if line.trim().is_empty() || line.trim_start().starts_with('#') {
            continue;
        }
        let (kind, pattern) = line.split_once('\t').ok_or_else(|| {
            anyhow::anyhow!(
                "Invalid extra redaction pattern at {display}:{line_number}: expected TYPE<TAB>REGEX"
            )
        })?;
        if kind.is_empty()
            || !kind
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-'))
        {
            anyhow::bail!(
                "Invalid redaction type at {display}:{line_number}: use only letters, numbers, _ or -"
            );
        }
        if pattern.is_empty() {
            anyhow::bail!("Empty regex at {display}:{line_number}");
        }
        let regex = Regex::new(pattern).with_context(|| {
            format!("Invalid regex in extra redaction pattern at {display}:{line_number}")
        })?;
        if regex.is_match("") {
            anyhow::bail!(
                "Invalid regex in extra redaction pattern at {display}:{line_number}: pattern must not match the empty string"
            );
        }
        rules.push(Rule {
            kind: kind.to_string(),
            regex,
            replacement: Replacement::Whole,
        });
    }

    Ok(rules)
}

/// One ANSI/VT100 CSI escape sequence, such as an SGR color (`ESC[32m`).
/// Terminal output captured in transcripts can wrap a credential key or value
/// in these, so assignment rules treat them as transparent padding.
const ANSI_CSI: &str = r"\x1b\[[0-?]*[ -/]*[@-~]";
const DOUBLE_QUOTED: &str = r#""(?:\\[^\r\n]|[^"\\\r\n])*""#;
const SINGLE_QUOTED: &str = r#"'(?:\\[^\r\n]|[^'\\\r\n])*'"#;
const BACKTICK_QUOTED: &str = r#"`(?:\\[^\r\n]|[^`\\\r\n])*`"#;

/// Build the `KEY <op>` head of an assignment rule around a `key` group. The
/// value is parsed separately (see [`assignment_value_pattern`]) so a scan can
/// step into a non-secret key's value without re-matching it.
fn assignment_pattern(key: &str) -> String {
    let gap = format!(r"(?:[ \t]|{ANSI_CSI})*");
    format!(
        r#"(?im)(?:^|[^A-Z0-9_.-]|{ANSI_CSI})(?:export[ \t]+)?\\?["']?{key}\\?["']?{gap}(?P<op>:=|!?={{1,3}}|:{{1,2}}){gap}"#
    )
}

/// The value half of an assignment, anchored at the end of its head:
/// escaped-JSON, double-, or single-quoted strings (an unterminated one runs to
/// the end of the line, so truncated input over-redacts instead of leaking),
/// an unquoted reference with a quoted `||`/`??` fallback literal, or a bare
/// token.
fn assignment_value_pattern() -> String {
    let (dq, sq, bt) = (DOUBLE_QUOTED, SINGLE_QUOTED, BACKTICK_QUOTED);
    // A JSON string serialized inside another JSON string (`\"...\"`). Each
    // backslash run is consumed in aligned units so the parity of a run decides
    // what follows it: four backslashes are one literal backslash, three plus a
    // quote are an escaped quote, and one plus a quote closes the value. A run
    // of two before a quote is malformed (the outer string ended); it stays
    // inside the value so truncated input over-redacts instead of leaking.
    let edq_open = r#"\\"(?:\\\\\\\\|\\\\\\"|\\\\"|\\{1,3}[^\\"\r\n]|[^\\\r\n])*"#;
    let dq_open = r#""(?:\\[^\r\n]|[^"\\\r\n])*"#;
    let sq_open = r#"'(?:\\[^\r\n]|[^'\\\r\n])*"#;
    let bare_char = format!(r#"(?:{ANSI_CSI}|[^\s,;"'&])"#);
    format!(
        r#"^(?:(?P<edq>{edq_open}\\")|(?P<edqu>{edq_open})|(?P<dq>{dq})|(?P<sq>{sq})|(?P<dqu>{dq_open})|(?P<squ>{sq_open})|(?P<fbref>{bare_char}+?)[ \t]*(?:\|\||\?\?)[ \t]*(?:(?P<fdq>{dq})|(?P<fsq>{sq})|(?P<fbt>{bt}))|(?P<bare>{bare_char}+))"#
    )
}

fn marker_regex() -> &'static Regex {
    static MARKER: OnceLock<Regex> = OnceLock::new();
    MARKER.get_or_init(|| Regex::new(r"\*\*\*REDACTED:[A-Za-z0-9_-]+\*\*\*").unwrap())
}

fn marker(kind: &str) -> String {
    format!("***REDACTED:{kind}***")
}

/// Split `text` into `(unprotected, protected)` pairs. Existing markers (and
/// the quotes or backslashes hugging them) are protected so no rule rewrites a
/// previous redaction; the final pair's protected part is empty.
fn segments(text: &str) -> impl Iterator<Item = (&str, &str)> + '_ {
    let bytes = text.as_bytes();
    let mut markers = marker_regex().find_iter(text);
    let mut last = 0;
    let mut done = false;
    std::iter::from_fn(move || {
        if done {
            return None;
        }
        let Some(existing) = markers.next() else {
            done = true;
            return Some((&text[last..], ""));
        };
        let mut start = existing.start();
        while start > last && matches!(bytes[start - 1], b'\\' | b'"' | b'\'') {
            start -= 1;
        }
        let mut end = existing.end();
        while end < text.len() && matches!(bytes[end], b'\\' | b'"' | b'\'') {
            end += 1;
        }
        let pair = (&text[last..start], &text[start..end]);
        last = end;
        Some(pair)
    })
}

/// Apply one rule outside existing markers. Returns `None`, without
/// allocating, when the rule matches no unprotected segment.
fn apply_rule(text: &str, rule: &Rule) -> Option<(String, usize)> {
    if !segments(text).any(|(segment, _)| rule.regex.is_match(segment)) {
        return None;
    }
    let replacement = marker(&rule.kind);
    let mut output = String::with_capacity(text.len());
    let mut count = 0;
    for (segment, protected) in segments(text) {
        count += apply_rule_to_segment(segment, rule, &replacement, &mut output);
        output.push_str(protected);
    }
    Some((output, count))
}

fn apply_rule_to_segment(text: &str, rule: &Rule, replacement: &str, output: &mut String) -> usize {
    if let Replacement::SecretAssignment { value } = &rule.replacement {
        return redact_assignments(text, &rule.regex, value, replacement, output);
    }
    let mut count = 0;
    let replaced = rule.regex.replace_all(text, |captures: &Captures<'_>| {
        count += 1;
        let prefix = captures.name("prefix").map_or("", |value| value.as_str());
        match rule.replacement {
            Replacement::Whole => Cow::Borrowed(replacement),
            Replacement::PreservePrefix => Cow::Owned(format!("{prefix}{replacement}")),
            Replacement::UrlPassword => {
                let suffix = captures.name("suffix").map_or("", |value| value.as_str());
                Cow::Owned(format!("{prefix}{replacement}{suffix}"))
            }
            Replacement::SecretAssignment { .. } => unreachable!("handled above"),
        }
    });
    output.push_str(&replaced);
    count
}

/// Redact every `KEY <op> VALUE` assignment in one forward pass.
///
/// A non-secret key (`token_url`, `max_tokens`) can still hold a nested secret
/// (`token_url=https://...?client_secret=...`), so instead of skipping its
/// value the scan resumes at the key's operator and looks for further heads
/// inside it. Nothing recurses, and every byte is visited a bounded number of
/// times, so adversarial chains like `token_url=token_url=...` stay linear.
fn redact_assignments(
    text: &str,
    head: &Regex,
    value_regex: &Regex,
    replacement: &str,
    output: &mut String,
) -> usize {
    let mut count = 0;
    let mut last = 0;
    let mut pos = 0;
    while pos < text.len() {
        let Some(captures) = head.captures_at(text, pos) else {
            break;
        };
        let whole = captures.get(0).expect("every match has a full span");
        let value_start = whole.end();
        let key = captures.name("key").map_or("", |value| value.as_str());
        let operator = captures.name("op");
        // Resume on the operator's last byte: it is never a key character, so
        // a head starting right after it (`a_url=password=...`) still matches.
        let resume = operator
            .map_or(value_start, |op| op.end())
            .saturating_sub(1)
            .max(whole.start() + 1);
        if is_non_secret_key(key) {
            pos = resume;
            continue;
        }
        let Some(value) = value_regex.captures(&text[value_start..]) else {
            pos = resume;
            continue;
        };
        let value_end = value_start + value.get(0).expect("full span").end();
        if matches!(operator.map_or("=", |op| op.as_str()), "=" | ":") {
            for (start, end, quoted) in value_slots(&value).into_iter().flatten() {
                let (start, end) = (value_start + start, value_start + end);
                if !is_non_secret_value(key, &text[start..end], quoted) {
                    output.push_str(&text[last..start]);
                    output.push_str(replacement);
                    last = end;
                    count += 1;
                }
            }
        }
        pos = value_end;
    }
    output.push_str(&text[last..]);
    count
}

/// Byte ranges (relative to the value match) of the secret-bearing parts of an
/// assignment value, without quotes or trailing delimiters, and whether each
/// was quoted. A fallback form (`ref || 'literal'`) yields both parts.
fn value_slots(value: &Captures<'_>) -> [Option<(usize, usize, bool)>; 2] {
    let bare = |name: &str| {
        value.name(name).map(|matched| {
            let (kept, _) = split_bare_suffix(matched.as_str());
            (matched.start(), matched.start() + kept.len(), false)
        })
    };
    let quoted = |name: &str, open: usize, close: usize| {
        value
            .name(name)
            .map(|matched| (matched.start() + open, matched.end() - close, true))
    };
    if value.name("fbref").is_some() {
        let literal = quoted("fdq", 1, 1)
            .or_else(|| quoted("fsq", 1, 1))
            .or_else(|| quoted("fbt", 1, 1));
        return [bare("fbref"), literal];
    }
    let single = bare("bare")
        .or_else(|| quoted("edq", 2, 2))
        .or_else(|| quoted("edqu", 2, 0))
        .or_else(|| quoted("dq", 1, 1))
        .or_else(|| quoted("sq", 1, 1))
        .or_else(|| quoted("dqu", 1, 0))
        .or_else(|| quoted("squ", 1, 0));
    [single, None]
}

/// Redact quoted fallback literals that follow an existing marker. Rows
/// redacted before the fallback rule existed hold exactly these shapes, and
/// marker protection keeps the per-rule scans from seeing the assignment
/// across the marker:
///
/// - `***REDACTED:credential*** || 'literal'` (and `??`, chains, or a quoted
///   reference such as `"***REDACTED:credential***" ?? "literal"`);
/// - `***REDACTED:credential***'literal'`, left when a bare value swallowed a
///   compact `ref||'literal'` operator. A marker that is itself quoted never
///   takes this adjacent form, so `"***...***" and "x"` stays unchanged.
///
/// Replacements always use the fixed `credential` kind, so output stays
/// linear however long a stored marker's kind is.
fn redact_marker_fallbacks(text: &str, counts: &mut RedactionCounts) -> Option<String> {
    const KIND: &str = "credential";
    static AFTER_OPERATOR: OnceLock<Regex> = OnceLock::new();
    static ADJACENT: OnceLock<Regex> = OnceLock::new();
    static LITERAL: OnceLock<Regex> = OnceLock::new();
    if !text.contains("***REDACTED:") {
        return None;
    }
    let quoted_literal = || format!(r"(?:{DOUBLE_QUOTED}|{SINGLE_QUOTED}|{BACKTICK_QUOTED})");
    let after_operator = AFTER_OPERATOR.get_or_init(|| {
        let literal = quoted_literal();
        Regex::new(&format!(
            r#"^(?:\\?["'`])?(?P<chain>(?:[ \t]*(?:\|\||\?\?)[ \t]*{literal})+)"#
        ))
        .unwrap()
    });
    let adjacent = ADJACENT.get_or_init(|| {
        let literal = quoted_literal();
        Regex::new(&format!(
            r"^(?P<chain>{literal}(?:[ \t]*(?:\|\||\?\?)[ \t]*{literal})*)"
        ))
        .unwrap()
    });
    let literal_regex = LITERAL.get_or_init(|| {
        let literal = quoted_literal();
        Regex::new(&format!(
            r"(?:[ \t]*(?:\|\||\?\?)[ \t]*)?(?P<literal>{literal})"
        ))
        .unwrap()
    });

    let bytes = text.as_bytes();
    let replacement = marker(KIND);
    let mut output = String::new();
    let mut last = 0;
    let mut scanned_to = 0;
    for existing in marker_regex().find_iter(text) {
        if existing.start() < scanned_to {
            continue;
        }
        let after = &text[existing.end()..];
        let quoted_marker =
            existing.start() > 0 && matches!(bytes[existing.start() - 1], b'"' | b'\'' | b'`');
        let chain = after_operator
            .captures(after)
            .or_else(|| (!quoted_marker).then(|| adjacent.captures(after)).flatten());
        let Some(chain) = chain.and_then(|captures| captures.name("chain")) else {
            continue;
        };
        let chain_start = existing.end() + chain.start();
        scanned_to = existing.end() + chain.end();
        for found in literal_regex.captures_iter(chain.as_str()) {
            let found = found.name("literal").expect("literal group");
            let (start, end) = (
                chain_start + found.start() + 1,
                chain_start + found.end() - 1,
            );
            let value = &text[start..end];
            let is_marker = marker_regex()
                .find(value)
                .is_some_and(|inner| inner.range() == (0..value.len()));
            if is_marker || is_non_secret_value("", value, true) {
                continue;
            }
            output.push_str(&text[last..start]);
            output.push_str(&replacement);
            last = end;
            counts.record(KIND, 1);
        }
    }
    if last == 0 {
        return None;
    }
    output.push_str(&text[last..]);
    Some(output)
}

/// Split trailing closing brackets and ANSI escape sequences off a bare value
/// so they survive redaction of the value itself. One backward pass: each step
/// strips the bytes it inspects or stops.
fn split_bare_suffix(bare: &str) -> (&str, &str) {
    let bytes = bare.as_bytes();
    let mut end = bytes.len();
    while end > 0 {
        if matches!(bytes[end - 1], b'}' | b']') {
            end -= 1;
        } else if let Some(start) = trailing_csi_start(&bytes[..end]) {
            end = start;
        } else {
            break;
        }
    }
    bare.split_at(end)
}

/// Start of a CSI sequence (`ESC [ params intermediates final`) that ends
/// exactly at the end of `bytes`.
fn trailing_csi_start(bytes: &[u8]) -> Option<usize> {
    let mut index = bytes.len().checked_sub(1)?;
    if !(0x40..=0x7e).contains(&bytes[index]) {
        return None;
    }
    while index > 0 && (0x20..=0x2f).contains(&bytes[index - 1]) {
        index -= 1;
    }
    while index > 0 && (0x30..=0x3f).contains(&bytes[index - 1]) {
        index -= 1;
    }
    (index >= 2 && bytes[index - 1] == b'[' && bytes[index - 2] == 0x1b).then(|| index - 2)
}

fn normalized_key(key: &str) -> String {
    let mut normalized = String::with_capacity(key.len());
    let mut previous = None;
    for character in key.chars() {
        if character.is_ascii_uppercase()
            && previous.is_some_and(|previous: char| {
                previous.is_ascii_lowercase() || previous.is_ascii_digit()
            })
        {
            normalized.push('_');
        }
        normalized.push(if character == '-' {
            '_'
        } else {
            character.to_ascii_lowercase()
        });
        previous = Some(character);
    }
    normalized
}

fn is_non_secret_key(key: &str) -> bool {
    let key = normalized_key(key);
    let leaf = key.rsplit('.').next().unwrap_or(&key);
    let compact_leaf = leaf.replace('_', "");
    let leaf_is_secret_name = [
        "token",
        "secret",
        "password",
        "passwd",
        "api_key",
        "apikey",
        "private_key",
        "credential",
    ]
    .iter()
    .any(|part| compact_leaf.contains(&part.replace('_', "")));
    if !leaf_is_secret_name {
        return true;
    }
    let compact: String = key
        .chars()
        .filter(|character| character.is_ascii_alphanumeric())
        .collect();
    [
        "has_", "is_", "use_", "max_", "min_", "num_", "pad_", "eos_", "bos_", "cancel_",
        "remove_", "delete_", "import_", "mask_",
    ]
    .iter()
    .any(|prefix| leaf.starts_with(prefix))
        || [
            "_name",
            "_path",
            "_file",
            "_dir",
            "_env",
            "_var",
            "_header",
            "_field",
            "_url",
            "_id",
            "_ids",
            "_len",
            "_count",
            "_type",
            "_kind",
            "_limit",
            "_budget",
            "_usage",
            "_index",
            "_ttl",
            "_expiry",
            "_format",
            "_hash",
            "_endpoint",
            "_module",
            "_options",
            "_runtime",
            "_source",
            "_payload",
            "_writeback",
            "_expires_at",
            "_autocomplete_value",
            "_ref",
            "_policy",
            "_strategy",
            "_provider",
            "_description",
        ]
        .iter()
        .any(|suffix| {
            leaf.ends_with(suffix) && !(*suffix == "_id" && compact_leaf.ends_with("secretid"))
        })
        || matches!(leaf, "1password" | "1_password" | "persist_credentials")
        || key.contains("tokenizer")
        || key.contains("tiktoken")
        || key.contains("tokens")
        || [
            "tokencount",
            "tokenusage",
            "tokenbudget",
            "tokenlimit",
            "tokenlength",
            "tokenestimate",
            "tokenindex",
            "tokentype",
        ]
        .iter()
        .any(|metric| compact.contains(metric))
}

fn is_non_secret_value(key: &str, value: &str, quoted: bool) -> bool {
    let value = value.trim();
    let lower = value.to_ascii_lowercase();
    let normalized_key = normalized_key(key);
    let key_leaf = normalized_key.rsplit('.').next().unwrap_or(&normalized_key);
    value.is_empty()
        || matches!(
            lower.as_str(),
            "null"
                | "none"
                | "true"
                | "false"
                | "undefined"
                | "string"
                | "str"
                | "&str"
                | "changeme"
                | "change_me"
                | "example"
                | "your_api_key"
                | "redacted"
                | "<redacted>"
        )
        || (value.len() >= 2
            && matches!(value.as_bytes()[0], b'*' | b'x' | b'X' | b'.')
            && value.bytes().all(|byte| byte == value.as_bytes()[0]))
        || (key_leaf == "credentials"
            && matches!(lower.as_str(), "include" | "same-origin" | "omit"))
        || (key_leaf == "secrets" && lower == "inherit")
        || (!quoted
            && (matches!(value, "{" | "[" | "|" | ">" | "|-" | "&")
                || value == "Option<String>)"
                || lower == normalized_key
                || lower == key_leaf))
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    fn redactor() -> Redactor {
        Redactor::without_extra_patterns().unwrap()
    }

    #[test]
    fn redacts_builtin_token_patterns() {
        let cases = [
            (
                "Authorization: Bearer abcdefghijklmnopqrstuvwxyz012345",
                "Authorization: Bearer ***REDACTED:bearer_token***",
            ),
            (
                "key sk-proj-abcdefghijklmnopqrstuvwxyz012345",
                "key ***REDACTED:openai_api_key***",
            ),
            (
                "ghp_abcdefghijklmnopqrstuvwxyz0123456789",
                "***REDACTED:github_token***",
            ),
            (
                "github_pat_abcdefghijklmnopqrstuvwxyz_0123456789",
                "***REDACTED:github_token***",
            ),
            ("AKIAIOSFODNN7EXAMPLE", "***REDACTED:aws_access_key_id***"),
            (
                "aws_secret_access_key=abcdefghijklmnopqrstuvwxyz0123456789ABCD",
                "aws_secret_access_key=***REDACTED:aws_secret_access_key***",
            ),
            (
                "eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiIxMjM0NTY3ODkwIn0.abcdefghijklmnopqrstuvwxyz012345",
                "***REDACTED:jwt***",
            ),
        ];

        for (input, expected) in cases {
            assert_eq!(redactor().redact(input).text, expected, "input: {input}");
        }
    }

    #[test]
    fn redacts_assignments_and_preserves_context() {
        let input = concat!(
            "API_KEY=abcdefghijklmnopqrstuvwxyz\n",
            "{\"password\": \"correct horse battery staple\", ",
            "'service_token': 'abcdefghijklmnopqrstuvwxyz'}\n",
            "command --env db_password=hunter2safe"
        );
        let output = redactor().redact(input);
        assert_eq!(output.counts.by_type.get("credential"), Some(&4));
        assert!(output.text.contains("API_KEY=***REDACTED:credential***"));
        assert!(
            output
                .text
                .contains("\"password\": \"***REDACTED:credential***\"")
        );
        assert!(
            output
                .text
                .contains("'service_token': '***REDACTED:credential***'")
        );
        assert!(
            output
                .text
                .contains("--env db_password=***REDACTED:credential***")
        );
    }

    #[test]
    fn redacts_multiline_private_key() {
        let input =
            "before\n-----BEGIN PRIVATE KEY-----\nabc123\ndef456\n-----END PRIVATE KEY-----\nafter";
        let output = redactor().redact(input);
        assert_eq!(output.counts.by_type.get("private_key"), Some(&1));
        assert_eq!(output.text, "before\n***REDACTED:private_key***\nafter");
    }

    #[test]
    fn leaves_common_near_misses_unchanged() {
        let inputs = [
            "commit 0123456789abcdef0123456789abcdef01234567",
            "request id 550e8400-e29b-41d4-a716-446655440000",
            "blob YWJjZGVmZ2hpamtsbW5vcHFyc3R1dnd4eXo=",
            "the token parser handles words in prose",
            "sk-short",
            "AKIA-not-an-access-key",
            "object.method.part",
            "input_tokens=12345",
            r#"{"total_tokens": 67890}"#,
            r#"tokenizer="cl100k_base""#,
            "token_count: 42",
            "inputTokenCount=12345",
            r#"{"cachedContentTokenCount": 67890}"#,
        ];
        for input in inputs {
            let output = redactor().redact(input);
            assert_eq!(output.text, input, "input: {input}");
            assert_eq!(output.counts.total(), 0, "input: {input}");
        }
    }

    #[test]
    fn token_metrics_are_ignored_but_secret_tokens_are_redacted() {
        let input = concat!(
            "input_tokens=123\n",
            "{\"total_tokens\": 456, \"access_token\": \"abcdefghijklmno\"}\n",
            "token=abcdefghijklmnop"
        );
        let output = redactor().redact(input);
        assert!(output.text.contains("input_tokens=123"));
        assert!(output.text.contains("\"total_tokens\": 456"));
        assert!(
            output
                .text
                .contains("\"access_token\": \"***REDACTED:credential***\"")
        );
        assert!(output.text.contains("token=***REDACTED:credential***"));
        assert_eq!(output.counts.by_type.get("credential"), Some(&2));
    }

    #[test]
    fn leaves_non_secret_assignment_probes_unchanged() {
        let probes = [
            "password: string",
            "fn login(user: &str, password: &str, token: Option<String>)",
            "self.password = password;",
            "has_password=false",
            r#"{"password": null}"#,
            r#"secret_name="my-k8s-secret""#,
            r#"secret_path="/etc/secrets/tls.key""#,
            r#"api_key_env="OPENAI_API_KEY""#,
            "--token-file=/etc/auth/token",
            "cancel_token=ctx.cancellation_token",
            "pad_token_id=0",
            "max_token=4096",
            "max_tokens=4096",
            r#"password="xxx""#,
            r#"api_key="<redacted>""#,
            "PASSWORD=changeme",
            r#"if api_key == "abcdefgh12345678""#,
            r#"if api_key === "fixture-value""#,
            r#"if api_key != "fixture-value""#,
            r#"api_key := "fixture-value""#,
            r#"credentials: "include""#,
            "secrets: inherit",
            "persist_credentials: false",
            r#"credential_ref="vault-item-7""#,
            r#"password_policy="min-12-chars""#,
            "1Password: use the CLI",
            "1Password: authenticate with the desktop app",
            "maxTokens=4096",
            "padTokenId=0",
            r#"secretName="my-k8s-secret""#,
            "hasPassword=false",
        ];
        for probe in probes {
            assert_eq!(redactor().redact(probe).text, probe, "probe: {probe}");
        }
    }

    #[test]
    fn invariant_secret_assignments_are_fully_redacted_and_idempotent() {
        let probes = [
            r#"{\"password\": \"abc\\\"defghijkl\"}"#.to_string(),
            r#"{\"password\": \"secret1\\\"secret2\"}"#.to_string(),
            r"API_KEY='it\'s-a-long-secret-value'".to_string(),
            r#"{\"api_key\": \"abc\\\"defghijkl123\"}"#.to_string(),
            "aws_secret_access_key=/wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY".to_string(),
            r#"aws_secret_access_key="/wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY""#.to_string(),
            r#"API_SECRET="/9aBcDeFgHiJkLmNoPqRsTuVwXyZ0123456789ab""#.to_string(),
            [
                "SENDGRID_API_KEY=SG.",
                "aBcDeFgHiJkLmNoPqRsTuV.wXyZ0123456789aBcDeFgHiJkLmNoPqRsTuVwXyZ01234",
            ]
            .concat(),
            [
                "DISCORD_TOKEN=MTAxMjM0NTY3ODkwMTIzNDU2.",
                "GaBcDe.fGhIjKlMnOpQrStUvWxYz0123456789abcdef",
            ]
            .concat(),
            "--token v4.local.aBcDeFgHiJkLmNoPqRsTuVwXyZ0123456789".to_string(),
            r#"curl -H "X-Api-Key: SG.aBcDeFgHiJkLmNoPqRsTuV.wXyZ0123456789aBcDeFgHiJ""#
                .to_string(),
            r#"password="$2b$12$abcdefghijklmnopqrstuuABCDEFGHIJKLMNOPQRSTUVWXYZ012345""#
                .to_string(),
            r#"secret="$ANSIBLE_VAULT;1.1;AES256;6162636465666768""#.to_string(),
            r#"password="$uperSecret123!""#.to_string(),
            r#"DB_PASSWORD='$ecretPass99!'"#.to_string(),
            "DB_PASSWORD=p@ss(word)123".to_string(),
            "password: Tr0ub4dor.3x".to_string(),
            r#"password="aB3$x""#.to_string(),
            r#"password="password""#.to_string(),
            r#"password="123456""#.to_string(),
            "DB_PASSWORD=847261".to_string(),
            r#"old_password="MyOldRealPassword123!""#.to_string(),
            "VAULT_SECRET_ID=98765432-abcd-4321-abcd-0123456789ab".to_string(),
            r#"token_auth="my-actual-secret-token-123""#.to_string(),
            r#"token_url="https://api.example.invalid/oauth?client_secret=real-secret-value-123""#
                .to_string(),
            r#"token_payload='{\"access_token\": \"real-secret-value-123\"}'"#.to_string(),
            ["password=$", "{PREFIX}RealSecret123456"].concat(),
            "password={{PREFIX}}RealSecret123456".to_string(),
            "password=<PREFIX>RealSecret123456".to_string(),
            "token={{ vars.a }} password=RealSecret123456 end={{ vars.b }}".to_string(),
            "token=<foo password=RealSecret123456>".to_string(),
            ["token=$", "{foo password=RealSecret123456}"].concat(),
            ["password=\"$", "{A}RealSecret123456$", "{B}\""].concat(),
            r#"password="{{A}}RealSecret123456{{B}}""#.to_string(),
            r#"password="<A>RealSecret123456<B>""#.to_string(),
            r#"password="$12345678""#.to_string(),
            r#"PaSsWoRd="SyntheticSecret123!""#.to_string(),
            r#"--ToKeN="v4.local.SyntheticSecret123456""#.to_string(),
            "APIKEY=SyntheticSecret123456".to_string(),
            r#"ApiKey: "SyntheticSecret123456""#.to_string(),
            "prod_aws_secret_access_key=/wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY".to_string(),
            ["DB_PASSWORD=$", "{DB_PASSWORD:-RealSecret123456}"].concat(),
            r#"token="<foo password: RealSecret123456>""#.to_string(),
            r#"token="{{foo password: RealSecret123456}}""#.to_string(),
            "PaSsWoRd=847261".to_string(),
            "vault_SeCrEtId=98765432-abcd-4321-abcd-0123456789ab".to_string(),
            "AWSSECRETACCESSKEY=/wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY".to_string(),
            ["password=$", "{{A}}SyntheticSecret123456"].concat(),
            ["password={{$", "{A}}}SyntheticSecret123456"].concat(),
            "password={{A}SyntheticSecret123456".to_string(),
        ];
        for probe in probes {
            let once = redactor().redact(&probe).text;
            assert!(once.contains("***REDACTED:"), "probe: {probe}");
            assert_ne!(once, probe, "probe: {probe}");
            for leaked_tail in [
                "defghijkl",
                "secret2",
                "long-secret-value",
                "defghijkl123",
                "real-secret-value-123",
                "RealSecret123456",
                "SyntheticSecret123",
                "$12345678",
                "847261",
                "98765432-abcd",
                "/wJalrXUtnFEMI",
            ] {
                assert!(!once.contains(leaked_tail), "probe: {probe}");
            }
            assert_eq!(redactor().redact(&once).text, once, "probe: {probe}");
        }
    }

    #[test]
    fn incomplete_template_matches_stay_linear() {
        let input = "token={{a ".repeat(50_000);
        let started = std::time::Instant::now();
        let output = redactor().redact(&input);
        assert!(
            started.elapsed() < std::time::Duration::from_secs(5),
            "500 KB incomplete-template probe exceeded five seconds"
        );
        assert_eq!(output.counts.by_type.get("credential"), Some(&50_000));
    }

    #[test]
    fn redacts_assignment_cli_header_and_url_forms() {
        let probes = [
            r#"  "api_key": "fixture-secret-value-123""#,
            "  password: fixture-secret-value-123",
            r#"{\"api_key\": \"fixture-secret-value-123\"}"#,
            r#"API_KEY=\"fixture-secret-value-123\""#,
            r#"curl -H "X-Api-Key: fixture-secret-value-123" example.invalid"#,
            "--token fixture-secret-value-123",
            "--password=fixture-secret-value-123",
            "--api-key fixture-secret-value-123",
            "--secret fixture-secret-value-123",
            "Authorization: Basic Zml4dHVyZS11c2VyOmZpeHR1cmUtcGFzcw==",
            r#"{"Authorization": "Bearer fixture-bearer-token-123"}"#,
            "https://fixture-user:fixture-password-123@example.invalid/path",
        ];
        for probe in probes {
            let output = redactor().redact(probe).text;
            assert!(output.contains("***REDACTED:"), "probe: {probe}");
            assert!(
                !output.contains("fixture-secret-value-123"),
                "probe: {probe}"
            );
            assert!(!output.contains("fixture-password-123"), "probe: {probe}");
        }
    }

    #[test]
    fn redacts_vendor_token_families_before_generic_rules() {
        let probes = [
            ("slack_token", "xoxb-1234567890abcdefghijklmnop".to_string()),
            (
                "stripe_key",
                ["sk_", "live_1234567890abcdefghijklmnop"].concat(),
            ),
            (
                "stripe_key",
                ["rk_", "live_1234567890abcdefghijklmnop"].concat(),
            ),
            (
                "google_api_key",
                "AIza1234567890abcdefghijklmnop".to_string(),
            ),
            ("npm_token", "npm_1234567890abcdefghijklmnop".to_string()),
            (
                "gitlab_token",
                "glpat-1234567890abcdefghijklmnop".to_string(),
            ),
            (
                "anthropic_api_key",
                "sk-ant-1234567890abcdefghijklmnop".to_string(),
            ),
        ];
        for (kind, probe) in probes {
            let output = redactor().redact(&probe);
            assert_eq!(output.counts.by_type.get(kind), Some(&1), "probe: {probe}");
            assert_eq!(output.text, marker(kind));
        }
    }

    #[test]
    fn private_key_rules_are_bounded_and_cover_truncated_blocks() {
        let complete = concat!(
            "-----BEGIN PGP PRIVATE KEY BLOCK-----\n",
            "Version: fixture\n\n",
            "QUJDREVGR0hJSktMTU5PUFFSU1RVVldYWVo=\n",
            "-----END PGP PRIVATE KEY BLOCK-----",
        );
        assert_eq!(redactor().redact(complete).text, marker("private_key"));

        let truncated = concat!(
            "-----BEGIN PRIVATE KEY-----\n",
            "QUJDREVGR0hJSktMTU5PUFFSU1RVVldYWVo=\n",
        );
        assert_eq!(redactor().redact(truncated).text, marker("private_key"));

        let prose = concat!(
            "Mention -----BEGIN PRIVATE KEY----- in prose; punctuation stays.\n",
            "Much later mention -----END PRIVATE KEY----- too.",
        );
        assert_eq!(
            redactor().redact(prose).text,
            concat!(
                "Mention ***REDACTED:private_key*** in prose; punctuation stays.\n",
                "Much later mention -----END PRIVATE KEY----- too.",
            )
        );
        assert_eq!(
            redactor().redact("-----BEGIN PRIVATE KEY-----").text,
            marker("private_key")
        );

        let blocks = [
            concat!(
                "    -----BEGIN PRIVATE KEY-----\n",
                "    QUJDREVGR0hJSktMTU5PUFFSU1RVVldYWVo=\n",
                "    -----END PRIVATE KEY-----",
            ),
            concat!(
                "-----BEGIN RSA PRIVATE KEY-----\n",
                "Proc-Type: 4,ENCRYPTED\n",
                "DEK-Info: AES-256-CBC,0123456789ABCDEF\n\n",
                "QUJDREVGR0hJSktMTU5PUFFSU1RVVldYWVo=\n",
            ),
            concat!(
                "-----BEGIN PGP PRIVATE KEY BLOCK-----\n",
                "Charset: UTF-8\nHash: SHA256\n\n",
                "QUJDREVGR0hJSktMTU5PUFFSU1RVVldYWVo=\n",
                "-----END PGP PRIVATE KEY BLOCK-----",
            ),
            concat!(
                "-----BEGIN PGP PRIVATE KEY BLOCK-----\n",
                "Version: fixture\n\n",
                "QUJDREVGR0hJSktMTU5PUFFSU1RVVldYWVo=\n",
            ),
        ];
        for block in blocks {
            let once = redactor().redact(block).text;
            assert_eq!(once, marker("private_key"), "block: {block}");
            assert_eq!(redactor().redact(&once).text, once);
        }
    }

    #[test]
    fn new_rules_remain_idempotent() {
        let input = concat!(
            "--password fixture-secret-value-123\n",
            "https://user:fixture-password-123@example.invalid\n",
            "xoxb-1234567890abcdefghijklmnop",
        );
        let once = redactor().redact(input).text;
        assert_eq!(redactor().redact(&once).text, once);
    }

    #[test]
    fn redaction_is_idempotent() {
        let once = redactor()
            .redact("API_TOKEN=abcdefghijklmnopqrstuvwxyz and sk-abcdefghijklmnopqrstuvwxyz012345");
        let twice = redactor().redact(&once.text);
        assert_eq!(twice.text, once.text);
        assert_eq!(twice.counts.total(), 0);
    }

    #[test]
    fn specific_token_inside_assignment_keeps_specific_type() {
        let output =
            redactor().redact(r#"{"api_key": "sk-proj-abcdefghijklmnopqrstuvwxyz012345"}"#);
        assert_eq!(output.counts.by_type.get("openai_api_key"), Some(&1));
        assert_eq!(output.counts.by_type.get("credential"), None);
        assert_eq!(
            output.text,
            r#"{"api_key": "***REDACTED:openai_api_key***"}"#
        );
    }

    fn assert_redacts_exactly(cases: &[(&str, &str)]) {
        for (input, expected) in cases {
            let once = redactor().redact(input).text;
            assert_eq!(&once, expected, "input: {input:?}");
            assert_eq!(redactor().redact(&once).text, once, "input: {input:?}");
        }
    }

    #[test]
    fn unquoted_excluded_key_values_still_scan_nested_secrets() {
        assert_redacts_exactly(&[
            (
                "token_url=https://api.example.invalid/oauth?client_secret=real-secret-value-123",
                "token_url=https://api.example.invalid/oauth?client_secret=***REDACTED:credential***",
            ),
            (
                "secret_path=/run/x?api_key=real-secret-value-123}",
                "secret_path=/run/x?api_key=***REDACTED:credential***}",
            ),
            (
                "token_url=https://api.example.invalid/oauth/token",
                "token_url=https://api.example.invalid/oauth/token",
            ),
        ]);
    }

    #[test]
    fn fallback_literals_after_references_are_redacted() {
        assert_redacts_exactly(&[
            (
                "const apiKey = process.env.API_KEY || 'real-secret-value-123';",
                "const apiKey = ***REDACTED:credential*** || '***REDACTED:credential***';",
            ),
            (
                r#"const token = process.env.TOKEN ?? "real-secret-value-123";"#,
                r#"const token = ***REDACTED:credential*** ?? "***REDACTED:credential***";"#,
            ),
            (
                "apiKey: process.env.API_KEY||'real-secret-value-123',",
                "apiKey: ***REDACTED:credential***||'***REDACTED:credential***',",
            ),
            (
                "password = env.PASSWORD || `real-secret-value-123`",
                "password = ***REDACTED:credential*** || `***REDACTED:credential***`",
            ),
            (
                "api_key_env = opts.name || 'OPENAI_API_KEY'",
                "api_key_env = opts.name || 'OPENAI_API_KEY'",
            ),
            (
                r#"password = opts.password || """#,
                r#"password = ***REDACTED:credential*** || """#,
            ),
        ]);
    }

    #[test]
    fn fallback_literals_after_existing_markers_are_redacted() {
        assert_redacts_exactly(&[
            // Exactly what REDACTOR_VERSION 5 stored for a `||` fallback.
            (
                "token = ***REDACTED:credential*** || 'real-secret-value-123'",
                "token = ***REDACTED:credential*** || '***REDACTED:credential***'",
            ),
            (
                r#"token = "real-secret-ref-456" ?? "real-secret-value-123""#,
                r#"token = "***REDACTED:credential***" ?? "***REDACTED:credential***""#,
            ),
            // Compact v5 form: the bare value swallowed `||`.
            (
                "token=***REDACTED:credential***'real-secret-value-123'",
                "token=***REDACTED:credential***'***REDACTED:credential***'",
            ),
            (
                "k=***REDACTED:openai_api_key***\"real-secret-value-123\" ?? 'real-secret-b2'",
                "k=***REDACTED:openai_api_key***\"***REDACTED:credential***\" ?? '***REDACTED:credential***'",
            ),
            (
                r#"note "***REDACTED:credential***" and "plain text""#,
                r#"note "***REDACTED:credential***" and "plain text""#,
            ),
            (
                r#"token = env.TOKEN || 'real-secret-a1' ?? "real-secret-b2" || ''"#,
                r#"token = ***REDACTED:credential*** || '***REDACTED:credential***' ?? "***REDACTED:credential***" || ''"#,
            ),
        ]);
        let output = redactor().redact("x = ***REDACTED:credential*** || 'real-secret-value-123'");
        assert_eq!(output.counts.by_type.get("credential"), Some(&1));
        let long_kind = format!("***REDACTED:{}***", "k".repeat(10_000));
        let output = redactor().redact(&format!(
            "{long_kind} || 'real-secret-a1' || 'real-secret-b2'"
        ));
        assert_eq!(
            output.text,
            format!("{long_kind} || '***REDACTED:credential***' || '***REDACTED:credential***'")
        );
    }

    #[test]
    fn repeated_excluded_key_prefixes_scan_iteratively_in_linear_time() {
        let worker = std::thread::Builder::new()
            .stack_size(256 * 1024)
            .spawn(|| {
                let input = format!(
                    "{}client_secret=super-secret-value",
                    "token_url=".repeat(20_000)
                );
                let started = std::time::Instant::now();
                let output = redactor().redact(&input).text;
                let elapsed = started.elapsed();
                assert_eq!(
                    output,
                    format!(
                        "{}client_secret=***REDACTED:credential***",
                        "token_url=".repeat(20_000)
                    )
                );
                elapsed
            })
            .unwrap();
        let elapsed = worker.join().expect("no stack overflow");
        assert!(
            elapsed < std::time::Duration::from_secs(5),
            "200 KB excluded-key chain took {elapsed:?}"
        );
    }

    #[test]
    fn unterminated_quoted_values_redact_to_end_of_line() {
        assert_redacts_exactly(&[
            (
                r#"{\"password\":\"real-secret-value-123\\""#,
                r#"{\"password\":\"***REDACTED:credential***"#,
            ),
            (
                "{\\\"password\\\": \\\"real-secret-value-123\nnext line",
                "{\\\"password\\\": \\\"***REDACTED:credential***\nnext line",
            ),
            (
                "password=\"real-secret-value-123\nnext line",
                "password=\"***REDACTED:credential***\nnext line",
            ),
            (
                "API_KEY='real-secret-value-123",
                "API_KEY='***REDACTED:credential***",
            ),
            ("password = \"", "password = \""),
        ]);
    }

    #[test]
    fn repeated_trailing_ansi_sequences_split_in_linear_time() {
        let suffix = "\x1b[0m".repeat(50_000);
        let input = format!("API_KEY=real-secret-value-123{suffix} done");
        let started = std::time::Instant::now();
        let output = redactor().redact(&input).text;
        assert!(
            started.elapsed() < std::time::Duration::from_secs(5),
            "trailing ANSI suffix took {:?}",
            started.elapsed()
        );
        assert_eq!(
            output,
            format!("API_KEY=***REDACTED:credential***{suffix} done")
        );
    }

    #[test]
    fn escaped_json_value_ending_in_backslash_stops_at_its_closing_quote() {
        assert_redacts_exactly(&[
            (
                r#"{\"password\": \"abc\\\\\", \"user\": \"bob\"}"#,
                r#"{\"password\": \"***REDACTED:credential***\", \"user\": \"bob\"}"#,
            ),
            (
                r#"{\"password\": \"abc\\\\\\\\\", \"user\": \"bob\"}"#,
                r#"{\"password\": \"***REDACTED:credential***\", \"user\": \"bob\"}"#,
            ),
            (
                r#"{\"password\": \"a\\\\b\\\"c\\nd\", \"user\": \"bob\"}"#,
                r#"{\"password\": \"***REDACTED:credential***\", \"user\": \"bob\"}"#,
            ),
        ]);
    }

    #[test]
    fn ansi_wrapped_assignments_are_redacted_and_keep_escape_codes() {
        assert_redacts_exactly(&[
            (
                "\x1b[32mAPI_KEY\x1b[0m=real-secret-value-123",
                "\x1b[32mAPI_KEY\x1b[0m=***REDACTED:credential***",
            ),
            (
                "API_KEY=\x1b[31mreal-secret-value-123\x1b[0m done",
                "API_KEY=\x1b[31m***REDACTED:credential***\x1b[0m done",
            ),
            (
                "password=real-\x1b[1msecret-value-123",
                "password=***REDACTED:credential***",
            ),
            (
                "\x1b[34;1m\"api_key\"\x1b[0m\x1b[1;39m:\x1b[0m \x1b[0;32m\"real-secret-value-123\"\x1b[0m",
                "\x1b[34;1m\"api_key\"\x1b[0m\x1b[1;39m:\x1b[0m \x1b[0;32m\"***REDACTED:credential***\"\x1b[0m",
            ),
            (
                "\x1b[1mmax_tokens\x1b[0m: 4096",
                "\x1b[1mmax_tokens\x1b[0m: 4096",
            ),
            (
                "\x1b[1mhas_password\x1b[0m=\x1b[33mfalse\x1b[0m",
                "\x1b[1mhas_password\x1b[0m=\x1b[33mfalse\x1b[0m",
            ),
            (
                "\x1b[32mok\x1b[0m tests passed",
                "\x1b[32mok\x1b[0m tests passed",
            ),
        ]);
    }

    #[test]
    fn non_matching_rules_take_the_allocation_free_fast_path() {
        let redactor = redactor();
        for text in [
            "plain prose without any credentials",
            "already ***REDACTED:credential*** and nothing else",
        ] {
            for rule in &redactor.rules {
                assert!(apply_rule(text, rule).is_none(), "{}: {text}", rule.kind);
            }
            assert_eq!(redactor.redact(text).text, text);
        }
    }

    #[test]
    fn loads_extra_patterns_and_hashes_exact_contents() {
        let temp = TempDir::new().unwrap();
        let path = temp.path().join("redaction-patterns.txt");
        fs::write(&path, "internal_id\tACME-[0-9]{6}\n").unwrap();
        let first = Redactor::from_optional_file(Some(&path)).unwrap();
        let output = first.redact("ticket ACME-123456");
        assert_eq!(output.text, "ticket ***REDACTED:internal_id***");

        fs::write(&path, "internal_id\tACME-[0-9]{7}\n").unwrap();
        let second = Redactor::from_optional_file(Some(&path)).unwrap();
        assert_ne!(first.fingerprint(), second.fingerprint());
        assert_ne!(
            first.source_fingerprint("source"),
            second.source_fingerprint("source")
        );
    }

    #[test]
    fn rejects_bad_extra_pattern_file() {
        let temp = TempDir::new().unwrap();
        let path = temp.path().join("redaction-patterns.txt");
        fs::write(&path, "missing-tab\ninvalid\t([\n").unwrap();
        let error = Redactor::from_optional_file(Some(&path)).unwrap_err();
        assert!(error.to_string().contains("expected TYPE<TAB>REGEX"));
    }

    #[test]
    fn rejects_extra_pattern_that_matches_empty_string() {
        let temp = TempDir::new().unwrap();
        let path = temp.path().join("redaction-patterns.txt");
        fs::write(&path, "empty\t.*\n").unwrap();
        let error = Redactor::from_optional_file(Some(&path)).unwrap_err();
        let message = format!("{error:#}");
        assert!(message.contains(path.to_string_lossy().as_ref()));
        assert!(message.contains(":1"));
        assert!(message.contains("must not match the empty string"));
    }
}
