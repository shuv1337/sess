use session_search::scope::path_is_within;

#[test]
fn empty_existing_sqlite_index_is_rejected_as_unredacted() {
    use assert_cmd::Command;
    let tmp = tempfile::tempdir().unwrap();
    let data = tmp.path().join("data");
    std::fs::create_dir(&data).unwrap();
    rusqlite::Connection::open(data.join("sess.db")).unwrap();
    let config = tmp.path().join("recall.toml");
    std::fs::write(
        &config,
        format!("backend='local'\n[local]\ndata_dir='{}'\n", data.display()),
    )
    .unwrap();
    let output = Command::cargo_bin("sess-recall")
        .unwrap()
        .args(["search", "--json"])
        .env("SESS_RECALL_CONFIG", config)
        .write_stdin(r#"{"query":"x","scope":"all"}"#)
        .output()
        .unwrap();
    assert!(!output.status.success());
    let body: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(body["error"]["code"], "unredacted_local_index");
}

#[test]
fn traversal_and_sibling_are_outside_scope() {
    assert!(!path_is_within("/repo-a/../repo-b", "/repo-a"));
    assert!(!path_is_within("/repo-a2", "/repo-a"));
    assert!(path_is_within("/repo-a/sub", "/repo-a"));
}

#[test]
fn symlink_escape_is_outside_scope() {
    let tmp = tempfile::tempdir().unwrap();
    let repo = tmp.path().join("repo");
    let other = tmp.path().join("other");
    std::fs::create_dir(&repo).unwrap();
    std::fs::create_dir(&other).unwrap();
    std::os::unix::fs::symlink(&other, repo.join("escape")).unwrap();
    assert!(!path_is_within(
        repo.join("escape").to_str().unwrap(),
        repo.to_str().unwrap()
    ));
}

#[test]
fn scoped_recall_rejects_unknown_provider_with_outside_owner_and_scrubs_unsafe_links() {
    use assert_cmd::Command;
    use serde_json::{Value, json};
    use session_search::{
        indexer::Indexer,
        model::{Agent, Conversation, ConversationLink, Message, Role, S2CODE_PROVIDER_LINK_KIND},
    };
    let tmp = tempfile::tempdir().unwrap();
    let data = tmp.path().join("data");
    let project = tmp.path().join("project");
    let outside = tmp.path().join("outside");
    let mut indexer = Indexer::new(&data, false).unwrap();
    let base = Conversation {
        agent: Agent::Codex,
        host: "local".into(),
        logical_source_key: None,
        source_digests: vec![],
        external_id: Some("opaque".into()),
        title: Some("provider".into()),
        workspace: None,
        source_path: tmp.path().join("provider-a.jsonl"),
        source_files: vec![],
        source_fingerprint: "a".into(),
        started_at: Some(1),
        ended_at: None,
        messages: vec![Message {
            idx: 0,
            role: Role::User,
            content: "needle one".into(),
            timestamp: None,
            model: None,
        }],
        usage: vec![],
        metadata: Default::default(),
        links: vec![],
    };
    let unknown_id = indexer
        .storage_mut()
        .upsert_conversation(&base)
        .unwrap()
        .conversation_id;
    let mut outside_owner = base.clone();
    outside_owner.agent = Agent::S2Code;
    outside_owner.external_id = Some("outside-thread".into());
    outside_owner.workspace = Some(outside);
    outside_owner.source_path = tmp.path().join("owner-a.jsonl");
    outside_owner.source_fingerprint = "b".into();
    outside_owner.messages = vec![];
    outside_owner.links = vec![ConversationLink {
        link_kind: S2CODE_PROVIDER_LINK_KIND.into(),
        agent: Agent::Codex,
        external_id: "opaque".into(),
    }];
    indexer
        .storage_mut()
        .upsert_conversation(&outside_owner)
        .unwrap();
    let mut unsafe_provider = base.clone();
    unsafe_provider.external_id = Some("C:\\secret".into());
    unsafe_provider.workspace = Some(project.clone());
    unsafe_provider.source_path = tmp.path().join("provider-b.jsonl");
    unsafe_provider.source_fingerprint = "c".into();
    let unsafe_id = indexer
        .storage_mut()
        .upsert_conversation(&unsafe_provider)
        .unwrap()
        .conversation_id;
    let mut inside_owner = outside_owner.clone();
    inside_owner.external_id = Some("inside-thread".into());
    inside_owner.workspace = Some(project.clone());
    inside_owner.source_path = tmp.path().join("owner-b.jsonl");
    inside_owner.source_fingerprint = "d".into();
    inside_owner.links[0].external_id = "C:\\secret".into();
    indexer
        .storage_mut()
        .upsert_conversation(&inside_owner)
        .unwrap();
    let mut relative_provider = unsafe_provider.clone();
    relative_provider.external_id = Some("../secret".into());
    relative_provider.source_path = tmp.path().join("provider-c.jsonl");
    relative_provider.source_fingerprint = "e".into();
    let relative_id = indexer
        .storage_mut()
        .upsert_conversation(&relative_provider)
        .unwrap()
        .conversation_id;
    let mut relative_owner = inside_owner.clone();
    relative_owner.external_id = Some("relative-thread".into());
    relative_owner.source_path = tmp.path().join("owner-c.jsonl");
    relative_owner.source_fingerprint = "f".into();
    relative_owner.links[0].external_id = "../secret".into();
    indexer
        .storage_mut()
        .upsert_conversation(&relative_owner)
        .unwrap();
    indexer.migrate_redaction().unwrap();
    drop(indexer);
    let config = tmp.path().join("recall.toml");
    std::fs::write(
        &config,
        format!("backend='local'\n[local]\ndata_dir='{}'\n", data.display()),
    )
    .unwrap();
    let search = Command::cargo_bin("sess-recall")
        .unwrap()
        .args(["search", "--json"])
        .env("SESS_RECALL_CONFIG", &config)
        .write_stdin(json!({"query":"needle","projectPath":project,"noGroup":true}).to_string())
        .output()
        .unwrap();
    assert!(
        search.status.success(),
        "{}",
        String::from_utf8_lossy(&search.stdout)
    );
    let hits: Value = serde_json::from_slice(&search.stdout).unwrap();
    let results = hits["results"].as_array().unwrap();
    assert!(
        !results
            .iter()
            .any(|r| r["conversationId"] == format!("local:{unknown_id}"))
    );
    let unsafe_hit = results
        .iter()
        .find(|r| r["conversationId"] == format!("local:{unsafe_id}"))
        .unwrap();
    assert!(unsafe_hit.get("matchedExternalId").is_none());
    assert!(unsafe_hit["providerLinks"].as_array().unwrap().is_empty());
    assert_eq!(unsafe_hit["s2code"]["threadId"], "inside-thread");
    let relative_hit = results
        .iter()
        .find(|r| r["conversationId"] == format!("local:{relative_id}"))
        .unwrap();
    assert!(relative_hit.get("matchedExternalId").is_none());
    assert!(relative_hit["providerLinks"].as_array().unwrap().is_empty());
    let denied=Command::cargo_bin("sess-recall").unwrap().args(["view","--json"])
        .env("SESS_RECALL_CONFIG",&config)
        .write_stdin(json!({"corpus":"local","conversationId":format!("local:{unknown_id}"),"projectPath":project}).to_string())
        .output().unwrap();
    assert!(!denied.status.success());
    let error: Value = serde_json::from_slice(&denied.stdout).unwrap();
    assert_eq!(error["error"]["code"], "scope_denied");
}

#[test]
fn dangling_symlink_cannot_escape_scope() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().join("root");
    std::fs::create_dir(&root).unwrap();
    std::os::unix::fs::symlink(tmp.path().join("missing"), root.join("escape")).unwrap();
    assert!(!path_is_within(
        root.join("escape").to_str().unwrap(),
        root.to_str().unwrap()
    ));
}
