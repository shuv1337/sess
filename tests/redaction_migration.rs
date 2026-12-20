use std::path::{Path, PathBuf};

use assert_cmd::Command;
use rusqlite::Connection;
use serde_json::Value;
use session_search::model::{
    Agent, Conversation, Message, Role, SourceFile, UsageMetadata, UsageRecord, source_fingerprint,
};
use session_search::search::TantivyIndex;
use session_search::storage::Storage;
use tempfile::TempDir;

const RAW_OPENAI_KEY: &str = "sk-proj-abcdefghijklmnopqrstuvwxyz012345";
const RAW_BEARER: &str = "fixturebearertokenabcdefghijklmnopqrstuvwxyz";
const RAW_TRUNCATED_JWT: &str = "eyJhbGciOiJIUzI1NiJ9.eyJmaXh0dXJlIjoic2VjcmV0LXByZWZpeCJ9";

struct Fixture {
    _temp: TempDir,
    data_dir: PathBuf,
    config_dir: PathBuf,
    conversation_id: i64,
}

fn seed_source_less_conversation() -> Fixture {
    let temp = TempDir::new().expect("tempdir");
    let data_dir = temp.path().join("data");
    let config_dir = temp.path().join("config");
    std::fs::create_dir_all(&data_dir).expect("data dir");
    std::fs::create_dir_all(&config_dir).expect("config dir");

    let source_path = temp.path().join("retired-source.jsonl");
    let source_files = vec![SourceFile {
        path: source_path.clone(),
        mtime: 1,
        size: 1,
    }];
    let conversation = Conversation {
        agent: Agent::Hermes,
        external_id: Some("source-less-redaction-fixture".to_string()),
        title: Some(format!("Deploy with {RAW_TRUNCATED_JWT}")),
        workspace: None,
        source_path,
        source_fingerprint: source_fingerprint(&source_files),
        source_files,
        started_at: Some(1_700_000_000_000),
        ended_at: Some(1_700_000_001_000),
        messages: vec![Message {
            idx: 0,
            role: Role::User,
            content: format!(
                "planted searchable phrase {RAW_OPENAI_KEY}\nAuthorization: Bearer {RAW_BEARER}"
            ),
            timestamp: Some(1_700_000_000_000),
            model: None,
        }],
        usage: vec![UsageRecord {
            metadata: UsageMetadata {
                task: Some("--token fixture-usage-secret-123".to_string()),
                billing_base_url: Some(
                    "https://fixture-user:fixture-url-secret-123@example.invalid/api?api_key=fixture-query-secret-123"
                        .to_string(),
                ),
                ..UsageMetadata::default()
            },
            ..UsageRecord::default()
        }],
        metadata: Default::default(),
        links: vec![],
        host: session_search::model::default_host(),
        logical_source_key: None,
        source_digests: Vec::new(),
    };

    let mut storage = Storage::new(&data_dir.join("sess.db")).expect("storage");
    let mut tantivy = TantivyIndex::open_or_create(&data_dir.join("tantivy")).expect("tantivy");
    tantivy.start_writer().expect("writer");
    let outcome = storage
        .upsert_conversation(&conversation)
        .expect("seed conversation");
    storage
        .store_embedding(outcome.conversation_id, &[0.25, 0.5])
        .expect("seed stale embedding");
    let mut clean = conversation.clone();
    clean.external_id = Some("clean-source-less-fixture".to_string());
    clean.source_path = temp.path().join("clean-retired-source.jsonl");
    clean.source_files = vec![SourceFile {
        path: clean.source_path.clone(),
        mtime: 2,
        size: 2,
    }];
    clean.source_fingerprint = source_fingerprint(&clean.source_files);
    clean.title = Some("clean retained row".to_string());
    clean.messages[0].content = "clean retained message".to_string();
    clean.usage.clear();
    let clean_outcome = storage
        .upsert_conversation(&clean)
        .expect("clean conversation");
    storage
        .store_embedding(clean_outcome.conversation_id, &[0.75, 1.0])
        .expect("seed clean stale embedding");
    tantivy
        .add_conversation(&conversation, outcome.conversation_id)
        .expect("seed search document");
    tantivy.commit().expect("commit seed");
    drop(tantivy);
    drop(storage);

    assert!(!conversation.source_path.exists());
    Fixture {
        _temp: temp,
        data_dir,
        config_dir,
        conversation_id: outcome.conversation_id,
    }
}

fn command(fixture: &Fixture) -> Command {
    let mut command = Command::cargo_bin("sess").expect("sess binary");
    command
        .env("XDG_CONFIG_HOME", &fixture.config_dir)
        .arg("--data-dir")
        .arg(&fixture.data_dir)
        .arg("--no-semantic")
        .arg("--no-auto-index")
        .arg("--all");
    command
}

fn query_scalar(path: &Path, sql: &str) -> String {
    Connection::open(path)
        .expect("open sqlite")
        .query_row(sql, [], |row| row.get(0))
        .expect("query scalar")
}

fn run_json(fixture: &Fixture, args: &[&str]) -> Value {
    let mut command = command(fixture);
    command.args(args);
    let output = command.assert().success().get_output().stdout.clone();
    serde_json::from_slice(&output).expect("JSON output")
}

#[test]
fn migrate_redacts_source_less_sqlite_tantivy_search_and_view() {
    let fixture = seed_source_less_conversation();
    let db_path = fixture.data_dir.join("sess.db");

    let dry_run = command(&fixture)
        .args(["redact", "--migrate", "--dry-run"])
        .assert()
        .success()
        .get_output()
        .stdout
        .clone();
    let dry_run = String::from_utf8(dry_run).expect("UTF-8 output");
    assert!(dry_run.contains("openai_api_key: 1"));
    assert!(dry_run.contains("bearer_token: 1"));
    assert!(dry_run.contains("jwt: 1"));
    assert!(dry_run.contains("no SQLite, Tantivy, embedding, or migration-state writes"));
    assert_eq!(
        query_scalar(&db_path, "SELECT title FROM conversations LIMIT 1"),
        format!("Deploy with {RAW_TRUNCATED_JWT}")
    );
    assert!(
        Connection::open(&db_path)
            .unwrap()
            .query_row(
                "SELECT value FROM meta WHERE key = 'redaction_migration_state'",
                [],
                |row| row.get::<_, String>(0),
            )
            .is_err()
    );

    let migrated = command(&fixture)
        .args(["redact", "--migrate"])
        .assert()
        .success()
        .get_output()
        .stdout
        .clone();
    let migrated = String::from_utf8(migrated).expect("UTF-8 output");
    assert!(migrated.contains("openai_api_key: 1"));
    assert!(migrated.contains("bearer_token: 1"));
    assert!(migrated.contains("Rebuilt Tantivy from redacted SQLite data"));

    let stored_title = query_scalar(&db_path, "SELECT title FROM conversations LIMIT 1");
    let stored_content = query_scalar(&db_path, "SELECT content FROM messages LIMIT 1");
    let stored_task = query_scalar(&db_path, "SELECT task FROM usage_events LIMIT 1");
    let stored_url = query_scalar(
        &db_path,
        "SELECT billing_base_url FROM usage_events LIMIT 1",
    );
    assert!(!stored_title.contains(RAW_OPENAI_KEY));
    assert!(!stored_title.contains(RAW_TRUNCATED_JWT));
    assert!(!stored_content.contains(RAW_BEARER));
    assert!(stored_title.contains("***REDACTED:jwt***"));
    assert!(stored_content.contains("***REDACTED:openai_api_key***"));
    assert!(stored_content.contains("***REDACTED:bearer_token***"));
    assert!(!stored_task.contains("fixture-usage-secret-123"));
    assert!(!stored_url.contains("fixture-url-secret-123"));
    assert!(!stored_url.contains("fixture-query-secret-123"));
    let embedding_count = Connection::open(&db_path)
        .unwrap()
        .query_row("SELECT COUNT(*) FROM embeddings", [], |row| {
            row.get::<_, i64>(0)
        })
        .unwrap();
    assert_eq!(embedding_count, 0);

    let raw_search = run_json(&fixture, &["search", RAW_BEARER, "--json"]);
    assert_eq!(raw_search["total_hits"], 0);
    let safe_search = run_json(&fixture, &["search", "planted searchable phrase", "--json"]);
    assert_eq!(safe_search["total_hits"], 1);
    let safe_search_text = serde_json::to_string(&safe_search).unwrap();
    assert!(!safe_search_text.contains(RAW_OPENAI_KEY));
    assert!(!safe_search_text.contains(RAW_BEARER));

    let view = run_json(
        &fixture,
        &["view", &fixture.conversation_id.to_string(), "--json"],
    );
    let view_text = serde_json::to_string(&view).unwrap();
    assert!(!view_text.contains(RAW_OPENAI_KEY));
    assert!(!view_text.contains(RAW_BEARER));
    assert!(!view_text.contains(RAW_TRUNCATED_JWT));
    assert!(view_text.contains("***REDACTED:openai_api_key***"));
    assert!(view_text.contains("***REDACTED:bearer_token***"));

    let stats = run_json(&fixture, &["stats", "--json"]);
    assert_eq!(stats["redaction"]["current"], true);
    assert_eq!(stats["redaction"]["version"], 6);
    assert!(stats["redaction"]["completed_at"].is_string());

    let second = command(&fixture)
        .args(["redact", "--migrate"])
        .assert()
        .success()
        .get_output()
        .stdout
        .clone();
    let second = String::from_utf8(second).expect("UTF-8 output");
    assert!(second.contains("changed 0 conversations, 0 titles, and 0 messages"));
    assert!(second.contains("none: 0"));
}

#[test]
fn invalid_extra_patterns_fail_without_recording_migration_state() {
    for contents in ["bad\t([\n", "empty\t.*\n"] {
        let fixture = seed_source_less_conversation();
        std::fs::create_dir_all(fixture.config_dir.join("sess")).unwrap();
        std::fs::write(
            fixture.config_dir.join("sess/redaction-patterns.txt"),
            contents,
        )
        .unwrap();
        command(&fixture)
            .args(["redact", "--migrate"])
            .assert()
            .failure()
            .stderr(predicates::str::contains("redaction pattern"));
        let state_count = Connection::open(fixture.data_dir.join("sess.db"))
            .unwrap()
            .query_row(
                "SELECT COUNT(*) FROM meta WHERE key = 'redaction_migration_state'",
                [],
                |row| row.get::<_, i64>(0),
            )
            .unwrap();
        assert_eq!(state_count, 0);
    }
}
