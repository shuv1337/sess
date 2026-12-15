use std::collections::BTreeSet;
use std::fs::File;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};

use assert_cmd::cargo::CommandCargoExt;
use rusqlite::Connection;
use serde_json::Value;
use tempfile::TempDir;

const SECRET: &str = "s2code-fixture-Passw0rd-123";
type ConversationMetadataRow = (String, Option<String>, String, Option<String>, String);

struct Fixture {
    _temp: TempDir,
    s2code_home: PathBuf,
    transcripts: PathBuf,
    data_dir: PathBuf,
    home: PathBuf,
}

impl Fixture {
    fn new() -> Self {
        let temp = TempDir::new().unwrap();
        let s2code_home = temp.path().join("s2code");
        let transcripts = s2code_home.join("userdata/transcripts");
        let data_dir = temp.path().join("sess-data");
        let home = temp.path().join("home");
        std::fs::create_dir_all(&transcripts).unwrap();
        std::fs::create_dir_all(&home).unwrap();
        Self {
            _temp: temp,
            s2code_home,
            transcripts,
            data_dir,
            home,
        }
    }

    fn command(&self) -> Command {
        let mut command = Command::cargo_bin("sess").unwrap();
        command
            .env_remove("CLAUDE_CONFIG_DIR")
            .env_remove("CODEX_HOME")
            .env_remove("HERMES_HOME")
            .env_remove("OPENCLAW_HOME")
            .env_remove("OPENCODE_DB")
            .env_remove("OPENCODE_STORAGE_ROOT")
            .env_remove("PI_CODING_AGENT_DIR")
            .env_remove("SESS_OPENCODE_RECOVER_ORPHANS")
            .env_remove("SESS_PI_AGENT_DIRS")
            .env_remove("SHIV_AGENT_DIR")
            .env("S2CODE_HOME", &self.s2code_home)
            .env("HOME", &self.home)
            .env("XDG_CONFIG_HOME", self.home.join(".config"))
            .env("XDG_DATA_HOME", self.home.join(".local/share"))
            .arg("--data-dir")
            .arg(&self.data_dir)
            .arg("--no-semantic")
            .arg("--all");
        command
    }

    fn index_full(&self) -> Output {
        self.command().args(["index", "--full"]).output().unwrap()
    }

    fn enable_stale_cleanup(&self) {
        let output = self
            .command()
            .args(["config", "--stale-cleanup", "on"])
            .output()
            .unwrap();
        assert!(output.status.success());
    }

    fn connection(&self) -> Connection {
        Connection::open(self.data_dir.join("sess.db")).unwrap()
    }
}

fn copy_shared_exports(destination: &Path) {
    let source = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/s2code-export-v1");
    for entry in std::fs::read_dir(source).unwrap() {
        let entry = entry.unwrap();
        let name = entry.file_name();
        if name.to_string_lossy().ends_with(".jsonl.zst") {
            std::fs::copy(entry.path(), destination.join(name)).unwrap();
        }
    }
}

fn write_zstd(path: &Path, lines: &[&str]) {
    let file = File::create(path).unwrap();
    let mut encoder = zstd::Encoder::new(file, 1).unwrap();
    for line in lines {
        writeln!(encoder, "{line}").unwrap();
    }
    encoder.finish().unwrap();
}

fn valid_header(thread_id: &str, title: &str) -> String {
    serde_json::json!({
        "recordType": "header",
        "schemaVersion": "s2code-thread-export.v1",
        "threadId": thread_id,
        "title": title,
        "createdAt": "2026-01-05T10:00:00.000Z",
        "updatedAt": "2026-01-05T10:01:00.000Z",
        "projectPath": "/fixture/project",
        "worktreePath": null,
        "lineage": {
            "relationshipToParent": null,
            "parentThreadId": null,
            "rootThreadId": thread_id
        },
        "delegatedFrom": null
    })
    .to_string()
}

fn message(text: &str) -> String {
    serde_json::json!({
        "recordType": "message",
        "role": "user",
        "text": text,
        "createdAt": "2026-01-05T10:00:01.000Z"
    })
    .to_string()
}

#[test]
fn shared_fixture_indexes_redacted_into_sqlite_tantivy_and_view() {
    let fixture = Fixture::new();
    copy_shared_exports(&fixture.transcripts);

    let sources = fixture
        .command()
        .args(["sources", "--json"])
        .output()
        .unwrap();
    assert!(sources.status.success());
    let sources_json: Value = serde_json::from_slice(&sources.stdout).unwrap();
    let s2code_sources = sources_json["agents"]
        .as_array()
        .unwrap()
        .iter()
        .find(|agent| agent["agent"] == "s2code")
        .unwrap();
    assert_eq!(s2code_sources["sources"].as_array().unwrap().len(), 3);
    assert!(
        s2code_sources["sources"]
            .as_array()
            .unwrap()
            .iter()
            .all(|source| { source["kind"] == "file" && source["role"] == "indexable" })
    );

    let indexed = fixture.index_full();
    assert!(
        indexed.status.success(),
        "{}",
        String::from_utf8_lossy(&indexed.stderr)
    );

    let connection = fixture.connection();
    let count: i64 = connection
        .query_row(
            "SELECT COUNT(*) FROM conversations WHERE agent = 's2code'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(count, 3);

    let mut statement = connection
        .prepare(
            "SELECT external_id, workspace, logical_session_id, parent_external_id, record_kind
             FROM conversations WHERE agent = 's2code' ORDER BY external_id",
        )
        .unwrap();
    let rows: Vec<ConversationMetadataRow> = statement
        .query_map([], |row| {
            Ok((
                row.get(0)?,
                row.get(1)?,
                row.get(2)?,
                row.get(3)?,
                row.get(4)?,
            ))
        })
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    assert!(rows.iter().any(|row| {
        row.0 == "019a0000-0000-7000-8000-000000000003"
            && row.1.as_deref() == Some("/fixture/projects/harbor")
            && row.2 == row.0
            && row.4 == "top_level"
    }));
    assert!(rows.iter().any(|row| {
        row.0.starts_with("thread:delegated-task:")
            && row.1.as_deref() == Some("/fixture/worktrees/harbor-retry")
            && row.2 == "019a0000-0000-7000-8000-000000000001"
            && row.3.as_deref() == Some("019a0000-0000-7000-8000-000000000001")
            && row.4 == "child_agent"
    }));

    let mut link_statement = connection
        .prepare(
            "SELECT l.agent, l.external_id
             FROM conversation_links l
             JOIN conversations c ON c.id = l.conversation_id
             WHERE c.agent = 's2code' AND c.external_id = ?
             ORDER BY l.agent, l.external_id",
        )
        .unwrap();
    let links: BTreeSet<(String, String)> = link_statement
        .query_map(["019a0000-0000-7000-8000-000000000003"], |row| {
            Ok((row.get(0)?, row.get(1)?))
        })
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    let expected_links = BTreeSet::from([
        (
            "antigravity".to_string(),
            "22222222-2222-4222-8222-222222222222".to_string(),
        ),
        (
            "claude_code".to_string(),
            "11111111-1111-4111-8111-111111111111".to_string(),
        ),
        (
            "codex".to_string(),
            "019a0000-0000-7000-8000-0000000000c3".to_string(),
        ),
        (
            "cursor".to_string(),
            "44444444-4444-4444-8444-444444444444".to_string(),
        ),
        (
            "opencode".to_string(),
            "ses_fixture0000000000000003".to_string(),
        ),
        (
            "pi_agent".to_string(),
            "33333333-3333-4333-8333-333333333333".to_string(),
        ),
    ]);
    assert_eq!(links, expected_links);

    let stored_text: String = connection
        .query_row(
            "SELECT group_concat(m.content, '\n')
             FROM messages m JOIN conversations c ON c.id = m.conversation_id
             WHERE c.agent = 's2code'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert!(!stored_text.contains(SECRET));
    assert!(stored_text.contains("***REDACTED:credential***"));
    assert!(stored_text.contains("… output truncated …"));
    assert!(!stored_text.contains("checkpointId"));

    let role_counts: (i64, i64, i64) = connection
        .query_row(
            "SELECT
                SUM(m.role = 'user'), SUM(m.role = 'assistant'), SUM(m.role = 'tool')
             FROM messages m JOIN conversations c ON c.id = m.conversation_id
             WHERE c.agent = 's2code'",
            [],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .unwrap();
    assert_eq!(role_counts.0, 4);
    assert_eq!(role_counts.1, 3);
    assert!(role_counts.2 >= 6);

    let search = fixture
        .command()
        .args([
            "--no-auto-index",
            "search",
            SECRET,
            "--agent",
            "s2code",
            "--json",
        ])
        .output()
        .unwrap();
    assert!(search.status.success());
    let search_json: Value = serde_json::from_slice(&search.stdout).unwrap();
    assert_eq!(search_json["total_hits"], 0);

    let top_id: i64 = connection
        .query_row(
            "SELECT id FROM conversations WHERE agent = 's2code' AND external_id = ?",
            ["019a0000-0000-7000-8000-000000000001"],
            |row| row.get(0),
        )
        .unwrap();
    let top_id = top_id.to_string();
    let view = fixture
        .command()
        .args(["--no-auto-index", "view", &top_id, "--json"])
        .output()
        .unwrap();
    assert!(view.status.success());
    assert!(!String::from_utf8_lossy(&view.stdout).contains(SECRET));
}

#[test]
fn provider_matches_use_the_thread_title_and_keep_the_provider_view_id() {
    let fixture = Fixture::new();
    let native_id = "019a0000-0000-7000-8000-0000000000c3";
    let mut header: Value =
        serde_json::from_str(&valid_header("thread-r5", "Thread title")).unwrap();
    header["providerThreads"] = serde_json::json!([{
        "providerThreadId": "provider-ref",
        "driver": "codex",
        "nativeId": native_id
    }]);
    write_zstd(
        &fixture.transcripts.join("thread.jsonl.zst"),
        &[&header.to_string(), &message("thread only")],
    );

    let codex_home = fixture.home.join(".codex");
    let sessions = codex_home.join("sessions");
    std::fs::create_dir_all(&sessions).unwrap();
    let rollout = format!(
        r#"{{"type":"session_meta","payload":{{"id":"{native_id}","cwd":"/fixture/project"}}}}
{{"type":"event_msg","timestamp":"2026-01-05T10:00:01.000Z","payload":{{"type":"user_message","message":"providerneedle unique body"}}}}
"#
    );
    std::fs::write(sessions.join("rollout-2026-01-05.jsonl"), rollout).unwrap();
    let output = fixture
        .command()
        .env("CODEX_HOME", codex_home)
        .args(["index", "--full"])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );

    let search = |flags: &[&str]| {
        let output = fixture
            .command()
            .args(["--no-auto-index", "search", "providerneedle", "--json"])
            .args(flags)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        serde_json::from_slice::<Value>(&output.stdout).unwrap()
    };
    let connection = fixture.connection();
    let lookup_id = |external_id: &str| {
        connection
            .query_row(
                "SELECT id FROM conversations WHERE external_id = ?",
                [external_id],
                |row| row.get::<_, i64>(0),
            )
            .unwrap()
    };
    let grouped = search(&[]);
    assert_eq!(grouped["total_hits"], 1);
    let hit = &grouped["hits"][0];
    assert_eq!(hit["title"], "Thread title");
    assert_eq!(hit["id"], lookup_id(native_id));
    assert_eq!(
        hit["snippet"],
        "[user] <mark>providerneedle</mark> unique body"
    );
    assert_eq!(hit["matched_agent"], "codex");
    assert_eq!(hit["matched_external_id"], native_id);
    assert_eq!(hit["s2code_thread_id"], "thread-r5");
    assert_eq!(hit["s2code_conversation_id"], lookup_id("thread-r5"));
    assert_eq!(
        hit["provider_links"],
        serde_json::json!([{"agent": "codex", "external_id": native_id}])
    );

    let raw = search(&["--no-group"]);
    assert_eq!(raw["total_hits"], 1);
    assert_ne!(raw["hits"][0]["title"], "Thread title");
    let agent_filtered = search(&["--agent", "codex"]);
    for output in [&raw, &agent_filtered] {
        let hit = &output["hits"][0];
        assert_eq!(hit["id"], lookup_id(native_id));
        assert_eq!(hit["title"], raw["hits"][0]["title"]);
        for key in [
            "matched_agent",
            "matched_external_id",
            "s2code_thread_id",
            "s2code_conversation_id",
            "provider_links",
        ] {
            assert!(hit.get(key).is_none(), "{key}");
        }
    }

    let direct = fixture
        .command()
        .args([
            "--no-auto-index",
            "search",
            "only",
            "--agent",
            "s2code",
            "--json",
        ])
        .output()
        .unwrap();
    assert!(direct.status.success());
    let direct: Value = serde_json::from_slice(&direct.stdout).unwrap();
    assert_eq!(direct["total_hits"], 1);
    let direct_hit = &direct["hits"][0];
    assert_eq!(direct_hit["id"], lookup_id("thread-r5"));
    assert_eq!(direct_hit["s2code_conversation_id"], direct_hit["id"]);
    assert_eq!(direct_hit["s2code_thread_id"], "thread-r5");
    assert_eq!(direct_hit["provider_links"], hit["provider_links"]);
    assert!(direct_hit.get("matched_agent").is_none());

    let output = fixture
        .command()
        .args(["--no-auto-index", "search", "providerneedle"])
        .output()
        .unwrap();
    assert!(output.status.success());
    assert!(
        String::from_utf8_lossy(&output.stdout).contains(&format!("matched in codex {native_id}"))
    );
}

#[test]
fn invalid_replacements_keep_the_last_good_indexed_row() {
    let fixture = Fixture::new();
    let path = fixture.transcripts.join("thread.jsonl.zst");
    let header = valid_header("preserved-thread", "Preserved title");
    let first_message = message("preserved body");
    write_zstd(&path, &[&header, &first_message]);
    assert!(fixture.index_full().status.success());

    let assert_preserved = || {
        let connection = fixture.connection();
        let stored: (String, String) = connection
            .query_row(
                "SELECT c.title, m.content FROM conversations c
                 JOIN messages m ON m.conversation_id = c.id
                 WHERE c.agent = 's2code' AND c.external_id = 'preserved-thread'",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();
        assert_eq!(
            stored,
            ("Preserved title".to_string(), "preserved body".to_string())
        );
    };

    std::fs::write(&path, b"truncated or corrupt zstd").unwrap();
    assert!(fixture.index_full().status.success());
    assert_preserved();

    write_zstd(&path, &["{bad json"]);
    assert!(fixture.index_full().status.success());
    assert_preserved();

    let unknown_schema = valid_header("preserved-thread", "ignored")
        .replace("s2code-thread-export.v1", "s2code-thread-export.v2");
    write_zstd(&path, &[&unknown_schema]);
    assert!(fixture.index_full().status.success());
    assert_preserved();

    write_zstd(&path, &[&message("header is missing")]);
    assert!(fixture.index_full().status.success());
    assert_preserved();
}

#[test]
fn duplicate_thread_ids_keep_the_last_good_export() {
    let fixture = Fixture::new();
    let first_header = valid_header("duplicate-thread", "First title");
    let last_header = valid_header("duplicate-thread", "Last title");
    let first_message = message("first body");
    let last_message = message("last body");
    write_zstd(
        &fixture.transcripts.join("a.jsonl.zst"),
        &[&first_header, &first_message],
    );
    write_zstd(
        &fixture.transcripts.join("b.jsonl.zst"),
        &[&last_header, &last_message],
    );

    let indexed = fixture.index_full();
    assert!(indexed.status.success());
    assert!(String::from_utf8_lossy(&indexed.stderr).contains("duplicate_thread_id"));
    let connection = fixture.connection();
    let stored: (i64, String, String) = connection
        .query_row(
            "SELECT COUNT(*), MAX(c.title), MAX(m.content)
             FROM conversations c JOIN messages m ON m.conversation_id = c.id
             WHERE c.agent = 's2code' AND c.external_id = 'duplicate-thread'",
            [],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .unwrap();
    assert_eq!(
        stored,
        (1, "Last title".to_string(), "last body".to_string())
    );
}

#[test]
fn deleting_either_duplicate_keeps_the_surviving_export_with_stale_cleanup() {
    for removed in ["a.jsonl.zst", "b.jsonl.zst"] {
        let fixture = Fixture::new();
        let first_header = valid_header("duplicate-thread", "First title");
        let last_header = valid_header("duplicate-thread", "Last title");
        let first_message = message("first body");
        let last_message = message("last body");
        write_zstd(
            &fixture.transcripts.join("a.jsonl.zst"),
            &[&first_header, &first_message],
        );
        write_zstd(
            &fixture.transcripts.join("b.jsonl.zst"),
            &[&last_header, &last_message],
        );
        fixture.enable_stale_cleanup();
        assert!(fixture.index_full().status.success());

        std::fs::remove_file(fixture.transcripts.join(removed)).unwrap();
        assert!(fixture.index_full().status.success());
        let survivor = if removed.starts_with('a') {
            "b.jsonl.zst"
        } else {
            "a.jsonl.zst"
        };
        let connection = fixture.connection();
        let stored: (i64, String) = connection
            .query_row(
                "SELECT COUNT(*), MAX(source_path) FROM conversations
                 WHERE agent = 's2code' AND external_id = 'duplicate-thread'",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();
        assert_eq!(stored.0, 1);
        assert!(stored.1.ends_with(survivor), "stored path: {}", stored.1);
    }
}
