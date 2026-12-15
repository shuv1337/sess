use std::path::{Path, PathBuf};

use assert_cmd::Command;
use rusqlite::Connection;
use serde_json::Value;
use session_search::model::{Agent, Conversation, Message, Role, SourceFile, source_fingerprint};
use session_search::search::TantivyIndex;
use session_search::storage::Storage;
use tempfile::TempDir;

const RAW_OPENAI_KEY: &str = "sk-proj-abcdefghijklmnopqrstuvwxyz012345";
const RAW_BEARER: &str = "fixturebearertokenabcdefghijklmnopqrstuvwxyz";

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
        title: Some(format!("Deploy with {RAW_OPENAI_KEY}")),
        workspace: None,
        source_path,
        source_fingerprint: source_fingerprint(&source_files),
        source_files,
        started_at: Some(1_700_000_000_000),
        ended_at: Some(1_700_000_001_000),
        messages: vec![Message {
            idx: 0,
            role: Role::User,
            content: format!("planted searchable phrase\nAuthorization: Bearer {RAW_BEARER}"),
            timestamp: Some(1_700_000_000_000),
            model: None,
        }],
        usage: Vec::new(),
        metadata: Default::default(),
    };

    let mut storage = Storage::new(&data_dir.join("sess.db")).expect("storage");
    let mut tantivy = TantivyIndex::open_or_create(&data_dir.join("tantivy")).expect("tantivy");
    tantivy.start_writer().expect("writer");
    let outcome = storage
        .upsert_conversation(&conversation)
        .expect("seed conversation");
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
    assert!(dry_run.contains("no SQLite, Tantivy, embedding, or migration-state writes"));
    assert_eq!(
        query_scalar(&db_path, "SELECT title FROM conversations LIMIT 1"),
        format!("Deploy with {RAW_OPENAI_KEY}")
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
    assert!(!stored_title.contains(RAW_OPENAI_KEY));
    assert!(!stored_content.contains(RAW_BEARER));
    assert!(stored_title.contains("***REDACTED:openai_api_key***"));
    assert!(stored_content.contains("***REDACTED:bearer_token***"));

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
    assert!(view_text.contains("***REDACTED:openai_api_key***"));
    assert!(view_text.contains("***REDACTED:bearer_token***"));

    let stats = run_json(&fixture, &["stats", "--json"]);
    assert_eq!(stats["redaction"]["current"], true);
    assert_eq!(stats["redaction"]["version"], 1);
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
