use assert_cmd::Command;
use serde_json::Value;
use session_search::{
    indexer::Indexer,
    model::{Agent, Conversation, Message, Role},
};

fn invoke(args: &[&str], body: &str, config: Option<&str>) -> (bool, Value) {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("recall.toml");
    if let Some(content) = config {
        std::fs::write(&path, content).unwrap();
    }
    let output = Command::cargo_bin("sess-recall")
        .unwrap()
        .args(args)
        .env("SESS_RECALL_CONFIG", path)
        .write_stdin(body)
        .output()
        .unwrap();
    (
        output.status.success(),
        serde_json::from_slice(&output.stdout).unwrap(),
    )
}

#[test]
fn invalid_argv_returns_json() {
    let (ok, out) = invoke(&["search", "--query", "x"], "", None);
    assert!(!ok);
    assert_eq!(out["error"]["code"], "invalid_request");
}

#[test]
fn absent_config_is_unavailable() {
    let (ok, out) = invoke(
        &["search", "--json"],
        r#"{"query":"x","scope":"all"}"#,
        None,
    );
    assert!(!ok);
    assert_eq!(out["error"]["code"], "backend_unavailable");
}

#[test]
fn unknown_config_field_fails_closed() {
    let (ok, out) = invoke(
        &["search", "--json"],
        r#"{"query":"x","scope":"all"}"#,
        Some("backend = 'local'\nextra = true"),
    );
    assert!(!ok);
    assert_eq!(out["error"]["code"], "invalid_request");
}

#[test]
fn stdin_cap() {
    let body = "x".repeat(16_385);
    let (ok, out) = invoke(&["view", "--json"], &body, None);
    assert!(!ok);
    assert_eq!(out["error"]["code"], "invalid_request");
}

#[test]
fn migrated_index_search_and_view() {
    let tmp = tempfile::tempdir().unwrap();
    let data = tmp.path().join("data");
    let mut indexer = Indexer::new(&data, false).unwrap();
    let conv = Conversation {
        agent: Agent::Codex,
        host: "local".into(),
        logical_source_key: None,
        source_digests: vec![],
        external_id: Some("opaque".into()),
        title: Some("Needle title".into()),
        workspace: Some(tmp.path().join("project")),
        source_path: tmp.path().join("secret-source-path.jsonl"),
        source_files: vec![],
        source_fingerprint: "fixture".into(),
        started_at: Some(1000),
        ended_at: None,
        messages: vec![
            Message {
                idx: 0,
                role: Role::User,
                content: "needle PASSWORD=fixture-secret-123".into(),
                timestamp: Some(1000),
                model: None,
            },
            Message {
                idx: 1,
                role: Role::Assistant,
                content: "safe continuation".into(),
                timestamp: Some(2000),
                model: None,
            },
        ],
        usage: vec![],
        metadata: Default::default(),
        links: vec![],
    };
    let id = indexer
        .storage_mut()
        .upsert_conversation(&conv)
        .unwrap()
        .conversation_id;
    indexer.migrate_redaction().unwrap();
    drop(indexer);
    let db_setup = rusqlite::Connection::open(data.join("sess.db")).unwrap();
    db_setup
        .execute_batch("PRAGMA wal_checkpoint(TRUNCATE); PRAGMA journal_mode=DELETE;")
        .unwrap();
    drop(db_setup);
    let config = tmp.path().join("recall.toml");
    std::fs::write(
        &config,
        format!(
            "backend = 'local'\n[local]\ndata_dir = '{}'\nhost = 'fixture-host'\n",
            data.display()
        ),
    )
    .unwrap();
    let before: Vec<_> = walkdir::WalkDir::new(&data)
        .into_iter()
        .filter_map(Result::ok)
        .filter(|entry| entry.file_type().is_file())
        .map(|entry| {
            (
                entry.path().strip_prefix(&data).unwrap().to_path_buf(),
                std::fs::read(entry.path()).unwrap(),
            )
        })
        .collect();
    let search = Command::cargo_bin("sess-recall")
        .unwrap()
        .args(["search", "--json"])
        .env("SESS_RECALL_CONFIG", &config)
        .write_stdin(format!(
            r#"{{"query":"needle","projectPath":"{}"}}"#,
            tmp.path().join("project").display()
        ))
        .output()
        .unwrap();
    assert!(
        search.status.success(),
        "{}",
        String::from_utf8_lossy(&search.stdout)
    );
    let result: Value = serde_json::from_slice(&search.stdout).unwrap();
    assert_eq!(
        result["results"][0]["conversationId"],
        format!("local:{id}")
    );
    assert!(!String::from_utf8_lossy(&search.stdout).contains("secret-source-path"));
    let view=Command::cargo_bin("sess-recall").unwrap().args(["view","--json"]).env("SESS_RECALL_CONFIG",&config).write_stdin(format!(r#"{{"corpus":"local","conversationId":"local:{id}","scope":"all","offset":1,"limit":1}}"#)).output().unwrap();
    assert!(
        view.status.success(),
        "{}",
        String::from_utf8_lossy(&view.stdout)
    );
    let page: Value = serde_json::from_slice(&view.stdout).unwrap();
    assert_eq!(page["totalMessages"], 2);
    assert_eq!(page["messages"][0]["text"], "safe continuation");
    let clipped = Command::cargo_bin("sess-recall")
        .unwrap()
        .args(["view", "--json"])
        .env("SESS_RECALL_CONFIG", &config)
        .write_stdin(format!(
            r#"{{"corpus":"local","conversationId":"local:{id}","scope":"all","maxChars":4}}"#
        ))
        .output()
        .unwrap();
    assert!(clipped.status.success());
    let short: Value = serde_json::from_slice(&clipped.stdout).unwrap();
    assert_eq!(short["truncated"], true);
    assert_eq!(short["hasMore"], true);
    assert_eq!(
        short["messages"][0]["text"]
            .as_str()
            .unwrap()
            .chars()
            .count(),
        4
    );
    let after: Vec<_> = walkdir::WalkDir::new(&data)
        .into_iter()
        .filter_map(Result::ok)
        .filter(|entry| entry.file_type().is_file())
        .map(|entry| {
            (
                entry.path().strip_prefix(&data).unwrap().to_path_buf(),
                std::fs::read(entry.path()).unwrap(),
            )
        })
        .collect();
    let differences: Vec<_> = before
        .iter()
        .filter(|(p, b)| {
            after
                .iter()
                .find(|(a, _)| a == p)
                .is_none_or(|(_, a)| a != b)
        })
        .map(|(p, _)| p.clone())
        .collect();
    let added: Vec<_> = after
        .iter()
        .filter(|(p, _)| !before.iter().any(|(a, _)| a == p))
        .map(|(p, _)| p.clone())
        .collect();
    assert!(
        differences.is_empty() && added.is_empty(),
        "changed: {differences:?}; added: {added:?}"
    );
    let outside = Command::cargo_bin("sess-recall")
        .unwrap()
        .args(["view", "--json"])
        .env("SESS_RECALL_CONFIG", &config)
        .write_stdin(format!(
            r#"{{"corpus":"local","conversationId":"local:{id}","projectPath":"/other-project"}}"#
        ))
        .output()
        .unwrap();
    assert!(!outside.status.success());
    let denied: Value = serde_json::from_slice(&outside.stdout).unwrap();
    assert_eq!(denied["error"]["code"], "scope_denied");
    assert!(!String::from_utf8_lossy(&outside.stdout).contains("Needle"));

    let replay = Command::cargo_bin("sess-recall")
        .unwrap()
        .args(["view", "--json"])
        .env("SESS_RECALL_CONFIG", &config)
        .write_stdin(format!(
            r#"{{"corpus":"central","conversationId":"local:{id}","scope":"all"}}"#
        ))
        .output()
        .unwrap();
    assert!(!replay.status.success());
    let mismatch: Value = serde_json::from_slice(&replay.stdout).unwrap();
    assert_eq!(mismatch["error"]["code"], "corpus_mismatch");
    for bad_id in ["12", "/tmp/private.jsonl", "local:0", "local:01"] {
        let malformed = Command::cargo_bin("sess-recall")
            .unwrap()
            .args(["view", "--json"])
            .env("SESS_RECALL_CONFIG", &config)
            .write_stdin(
                serde_json::json!({"corpus":"local","conversationId":bad_id,"scope":"all"})
                    .to_string(),
            )
            .output()
            .unwrap();
        assert!(!malformed.status.success());
        let failure: Value = serde_json::from_slice(&malformed.stdout).unwrap();
        assert_eq!(failure["error"]["code"], "invalid_request");
        assert!(!String::from_utf8_lossy(&malformed.stdout).contains("private.jsonl"));
    }

    for request in [
        serde_json::json!({"query":"x".repeat(1025),"scope":"all"}),
        serde_json::json!({"query":"x","scope":"all","limit":21}),
        serde_json::json!({"query":"x","scope":"all","sourcePath":"/private"}),
    ] {
        let invalid = Command::cargo_bin("sess-recall")
            .unwrap()
            .args(["search", "--json"])
            .env("SESS_RECALL_CONFIG", &config)
            .write_stdin(request.to_string())
            .output()
            .unwrap();
        assert!(!invalid.status.success());
        let failure: Value = serde_json::from_slice(&invalid.stdout).unwrap();
        assert_eq!(failure["error"]["code"], "invalid_request");
    }

    let db = rusqlite::Connection::open(data.join("sess.db")).unwrap();
    db.execute(
        "INSERT OR REPLACE INTO meta(key,value) VALUES ('redaction_migration_in_progress','1')",
        [],
    )
    .unwrap();
    let blocked = Command::cargo_bin("sess-recall")
        .unwrap()
        .args(["search", "--json"])
        .env("SESS_RECALL_CONFIG", &config)
        .write_stdin(r#"{"query":"needle","scope":"all"}"#)
        .output()
        .unwrap();
    assert!(!blocked.status.success());
    let failure: Value = serde_json::from_slice(&blocked.stdout).unwrap();
    assert_eq!(failure["error"]["code"], "unredacted_local_index");
    db.execute(
        "DELETE FROM meta WHERE key='redaction_migration_in_progress'",
        [],
    )
    .unwrap();
    let completed_state: String = db
        .query_row(
            "SELECT value FROM meta WHERE key='redaction_migration_state'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    for (key, value) in [
        ("redaction_migration_state", "garbage"),
        ("tantivy_doc_version", "1"),
    ] {
        db.execute("UPDATE meta SET value=? WHERE key=?", [value, key])
            .unwrap();
        let blocked = Command::cargo_bin("sess-recall")
            .unwrap()
            .args(["view", "--json"])
            .env("SESS_RECALL_CONFIG", &config)
            .write_stdin(format!(
                r#"{{"corpus":"local","conversationId":"local:{id}","scope":"all"}}"#
            ))
            .output()
            .unwrap();
        assert!(!blocked.status.success());
        let failure: Value = serde_json::from_slice(&blocked.stdout).unwrap();
        assert_eq!(failure["error"]["code"], "unredacted_local_index");
        assert!(!String::from_utf8_lossy(&blocked.stdout).contains("secret-source-path"));
        if key == "redaction_migration_state" {
            db.execute(
                "UPDATE meta SET value=? WHERE key=?",
                [&completed_state, key],
            )
            .unwrap();
        }
    }
}
