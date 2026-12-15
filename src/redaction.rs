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
pub const REDACTOR_VERSION: u32 = 1;
pub const EXTRA_PATTERNS_FILE: &str = "redaction-patterns.txt";

#[derive(Debug, Clone)]
enum Replacement {
    Whole,
    PreservePrefix,
    Assignment,
    SecretAssignment,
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
        let mut output = text.to_string();
        let mut counts = RedactionCounts::default();
        for rule in &self.rules {
            let (next, count) = apply_rule(&output, rule);
            output = next;
            counts.record(&rule.kind, count);
        }
        RedactedText {
            text: output,
            counts,
        }
    }

    pub fn redact_conversation(&self, conversation: &mut Conversation) -> ConversationRedaction {
        let mut result = ConversationRedaction::default();

        if let Some(title) = conversation.title.as_mut() {
            let redacted = self.redact(title);
            result.title_changed = redacted.text != *title;
            result.counts.merge(&redacted.counts);
            *title = redacted.text;
        }

        for message in &mut conversation.messages {
            let redacted = self.redact(&message.content);
            if redacted.text != message.content {
                result.messages_changed += 1;
            }
            result.counts.merge(&redacted.counts);
            message.content = redacted.text;
        }

        conversation.source_fingerprint = self.source_fingerprint(&conversation.source_fingerprint);
        result
    }
}

fn builtin_rules() -> Result<Vec<Rule>> {
    let definitions = [
        (
            "private_key",
            r"(?s)-----BEGIN (?:RSA |EC |DSA |OPENSSH |ENCRYPTED )?PRIVATE KEY-----.*?-----END (?:RSA |EC |DSA |OPENSSH |ENCRYPTED )?PRIVATE KEY-----",
            Replacement::Whole,
        ),
        (
            "bearer_token",
            r"(?i)(?P<prefix>Authorization[ \t]*:[ \t]*Bearer[ \t]+)[A-Za-z0-9._~+/=-]{8,}",
            Replacement::PreservePrefix,
        ),
        (
            "openai_api_key",
            r"(?P<prefix>^|[^A-Za-z0-9_-])sk-[A-Za-z0-9_-]{15,}[A-Za-z0-9]",
            Replacement::PreservePrefix,
        ),
        (
            "github_token",
            r"(?P<prefix>^|[^A-Za-z0-9_-])(?:gh[opusr]_[A-Za-z0-9]{20,}|github_pat_[A-Za-z0-9_]{20,})",
            Replacement::PreservePrefix,
        ),
        (
            "aws_secret_access_key",
            r#"(?im)(?P<prefix>(?:^|[^A-Z0-9_.-])(?:export[ \t]+)?["']?aws_secret_access_key["']?[ \t]*=[ \t]*)(?:(?P<dq>"[^"\r\n]+")|(?P<sq>'[^'\r\n]+')|(?P<bare>[^\s,;}\]"']+))"#,
            Replacement::Assignment,
        ),
        (
            "aws_secret_access_key",
            r#"(?im)(?P<prefix>(?:^|[,{][ \t]*)(?:export[ \t]+)?["']?aws_secret_access_key["']?[ \t]*:[ \t]*)(?:(?P<dq>"[^"\r\n]+")|(?P<sq>'[^'\r\n]+')|(?P<bare>[^\s,;}\]"']+))"#,
            Replacement::Assignment,
        ),
        (
            "aws_access_key_id",
            r"\b(?:AKIA|ASIA)[A-Z0-9]{16}\b",
            Replacement::Whole,
        ),
        (
            "jwt",
            r"(?P<prefix>^|[^A-Za-z0-9_-])eyJ[A-Za-z0-9_-]{5,}\.[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{16,}",
            Replacement::PreservePrefix,
        ),
        (
            "credential",
            r#"(?im)(?P<prefix>(?:^|[^A-Z0-9_.-])(?:export[ \t]+)?(?P<key>["']?[A-Z0-9_.-]*(?:TOKEN|SECRET|PASSWORD|PASSWD|API[_-]?KEY|APIKEY|PRIVATE[_-]?KEY|CREDENTIAL)[A-Z0-9_.-]*["']?)[ \t]*=[ \t]*)(?:(?P<dq>"[^"\r\n]+")|(?P<sq>'[^'\r\n]+')|(?P<bare>[^\s,;}\]"']+))"#,
            Replacement::SecretAssignment,
        ),
        (
            "credential",
            r#"(?im)(?P<prefix>(?:^|[,{][ \t]*)(?:export[ \t]+)?(?P<key>["']?[A-Z0-9_.-]*(?:TOKEN|SECRET|PASSWORD|PASSWD|API[_-]?KEY|APIKEY|PRIVATE[_-]?KEY|CREDENTIAL)[A-Z0-9_.-]*["']?)[ \t]*:[ \t]*)(?:(?P<dq>"[^"\r\n]+")|(?P<sq>'[^'\r\n]+')|(?P<bare>[^\s,;}\]"']+))"#,
            Replacement::SecretAssignment,
        ),
    ];

    definitions
        .into_iter()
        .map(|(kind, pattern, replacement)| {
            Ok(Rule {
                kind: kind.to_string(),
                regex: Regex::new(pattern)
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
        let line = raw_line.trim();
        if line.is_empty() || line.starts_with('#') {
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
        rules.push(Rule {
            kind: kind.to_string(),
            regex,
            replacement: Replacement::Whole,
        });
    }

    Ok(rules)
}

fn marker_regex() -> &'static Regex {
    static MARKER: OnceLock<Regex> = OnceLock::new();
    MARKER.get_or_init(|| Regex::new(r"\*\*\*REDACTED:[A-Za-z0-9_-]+\*\*\*").unwrap())
}

fn marker(kind: &str) -> String {
    format!("***REDACTED:{kind}***")
}

fn apply_rule(text: &str, rule: &Rule) -> (String, usize) {
    let mut output = String::with_capacity(text.len());
    let mut last = 0;
    let mut count = 0;

    for existing in marker_regex().find_iter(text) {
        let (segment, segment_count) = apply_rule_to_segment(&text[last..existing.start()], rule);
        output.push_str(&segment);
        output.push_str(existing.as_str());
        count += segment_count;
        last = existing.end();
    }
    let (segment, segment_count) = apply_rule_to_segment(&text[last..], rule);
    output.push_str(&segment);
    count += segment_count;

    (output, count)
}

fn apply_rule_to_segment(text: &str, rule: &Rule) -> (String, usize) {
    let mut count = 0;
    let replacement = marker(&rule.kind);
    let output = rule
        .regex
        .replace_all(text, |captures: &Captures<'_>| match rule.replacement {
            Replacement::Whole => {
                count += 1;
                Cow::Borrowed(replacement.as_str())
            }
            Replacement::PreservePrefix => {
                count += 1;
                let prefix = captures.name("prefix").map_or("", |value| value.as_str());
                Cow::Owned(format!("{prefix}{replacement}"))
            }
            Replacement::Assignment => {
                count += 1;
                Cow::Owned(redacted_assignment(captures, &replacement))
            }
            Replacement::SecretAssignment => {
                let key = captures.name("key").map_or("", |value| value.as_str());
                if is_non_secret_token_metric(key) {
                    Cow::Owned(
                        captures
                            .get(0)
                            .expect("every replacement has a full match")
                            .as_str()
                            .to_string(),
                    )
                } else {
                    count += 1;
                    Cow::Owned(redacted_assignment(captures, &replacement))
                }
            }
        });
    (output.into_owned(), count)
}

fn redacted_assignment(captures: &Captures<'_>, replacement: &str) -> String {
    let prefix = captures.name("prefix").map_or("", |value| value.as_str());
    let value = if captures.name("dq").is_some() {
        format!("\"{replacement}\"")
    } else if captures.name("sq").is_some() {
        format!("'{replacement}'")
    } else {
        replacement.to_string()
    };
    format!("{prefix}{value}")
}

fn is_non_secret_token_metric(key: &str) -> bool {
    let key = key
        .trim_matches(['\'', '"'])
        .to_ascii_lowercase()
        .replace('-', "_");
    let compact: String = key
        .chars()
        .filter(|character| character.is_ascii_alphanumeric())
        .collect();
    key.contains("tokenizer")
        || key.contains("tokens")
        || [
            "token_count",
            "token_usage",
            "token_budget",
            "token_limit",
            "token_length",
            "token_estimate",
            "token_index",
            "token_type",
        ]
        .iter()
        .any(|metric| key.contains(metric))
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
}
