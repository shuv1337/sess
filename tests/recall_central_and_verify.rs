use session_search::{
    archive::{Layout, guard::FakeNasGuard, reconcile},
    recall::{VerifyRequest, verify_with_guard},
};
use sha2::{Digest, Sha256};
use std::fs;

#[test]
fn verify_rehashes_live_and_versions_and_fails_closed() {
    let t = tempfile::tempdir().unwrap();
    let archive = t.path().join("archive");
    let host = "testhost";
    let logical = "home/session.jsonl";
    let raw = archive.join("raw").join(host);
    fs::create_dir_all(raw.join("versions")).unwrap();
    let bytes = b"private transcript bytes";
    let digest = format!("{:x}", Sha256::digest(bytes));
    let live = raw.join(logical);
    fs::create_dir_all(live.parent().unwrap()).unwrap();
    fs::write(&live, bytes).unwrap();
    let version = raw.join("versions/20261217T120000Z").join(logical);
    fs::create_dir_all(version.parent().unwrap()).unwrap();
    fs::write(&version, bytes).unwrap();
    let layout = Layout {
        nas_mount: t.path().to_path_buf(),
        nas_root: archive.clone(),
        state: t.path().join("state"),
    };
    let live_receipt = reconcile::record(&layout, host, logical, false, "test").unwrap();
    reconcile::publish(&layout, &live_receipt).unwrap();
    let version_receipt = reconcile::record(
        &layout,
        host,
        &format!("versions/20261217T120000Z/{logical}"),
        false,
        "test",
    )
    .unwrap();
    reconcile::publish(&layout, &version_receipt).unwrap();
    let ledger = layout.state.join("state/ledger.db");
    let req = VerifyRequest {
        host: host.into(),
        logical_path: logical.into(),
        sha256: digest,
    };
    let ok = FakeNasGuard { allowed: true };
    let no = FakeNasGuard { allowed: false };
    let check = |guard: &FakeNasGuard| verify_with_guard(&req, &archive, &ledger, t.path(), guard);
    let result = check(&ok);
    assert!(result.verified);
    assert_eq!(result.location, Some("live"));
    assert_eq!(
        result.first_verified_at.as_deref(),
        chrono::DateTime::from_timestamp_millis(live_receipt.received_at)
            .map(|d| d.to_rfc3339_opts(chrono::SecondsFormat::Millis, true))
            .as_deref()
    );
    assert!(
        result
            .first_verified_at
            .as_ref()
            .unwrap()
            .starts_with("202")
    );
    assert!(!result.indexed_digest_match);
    let json = serde_json::to_string(&result).unwrap();
    assert!(!json.contains("private transcript"));
    assert!(!json.contains(archive.to_str().unwrap()));
    fs::remove_file(&live).unwrap();
    assert_eq!(check(&ok).location, Some("versions"));
    fs::write(&version, b"tampered").unwrap();
    assert!(!check(&ok).verified);
    assert!(!check(&no).verified);
}

#[test]
fn central_search_view_scope_and_corpus() {
    use assert_cmd::Command;
    use session_search::{
        indexer::Indexer,
        model::{Agent, Conversation, Message, Role, SourceDigest},
    };
    let t = tempfile::tempdir().unwrap();
    let data = t.path().join("index");
    let project = t.path().join("project");
    let digest = format!("{:x}", Sha256::digest(b"archive bytes"));
    fs::create_dir_all(&project).unwrap();
    let mut indexer = Indexer::new(&data, false).unwrap();
    let conv = Conversation {
        agent: Agent::Codex,
        host: "hubhost".into(),
        logical_source_key: None,
        source_digests: vec![SourceDigest {
            logical_path: "home/session.jsonl".into(),
            sha256: digest.clone(),
        }],
        external_id: Some("opaque".into()),
        title: Some("needle title".into()),
        workspace: Some(project.clone()),
        source_path: t.path().join("secret.jsonl"),
        source_files: vec![],
        source_fingerprint: "fixture".into(),
        started_at: Some(1000),
        ended_at: None,
        messages: vec![Message {
            idx: 0,
            role: Role::User,
            content: "needle PASSWORD=hidden-value".into(),
            timestamp: None,
            model: None,
        }],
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
    let archive = t.path().join("archive");
    let live = archive.join("raw/hubhost/home/session.jsonl");
    fs::create_dir_all(live.parent().unwrap()).unwrap();
    fs::write(&live, b"archive bytes").unwrap();
    let layout = Layout {
        nas_mount: t.path().to_path_buf(),
        nas_root: archive.clone(),
        state: t.path().join("state"),
    };
    let receipt =
        reconcile::record(&layout, "hubhost", "home/session.jsonl", false, "test").unwrap();
    reconcile::publish(&layout, &receipt).unwrap();
    let ledger = layout.state.join("state/ledger.db");
    let verified = verify_with_guard(
        &VerifyRequest {
            host: "hubhost".into(),
            logical_path: "home/session.jsonl".into(),
            sha256: digest,
        },
        &archive,
        &ledger,
        &data,
        &FakeNasGuard { allowed: true },
    );
    assert!(verified.verified);
    assert!(verified.indexed_digest_match);
    let config = t.path().join("recall.toml");
    fs::write(
        &config,
        format!(
            "backend='central'\n[central]\ndata_dir={:?}\n",
            data.to_str().unwrap()
        ),
    )
    .unwrap();
    let invoke = |op: &str, body: String| {
        let output = Command::cargo_bin("sess-recall")
            .unwrap()
            .args([op, "--json"])
            .env("SESS_RECALL_CONFIG", &config)
            .write_stdin(body)
            .output()
            .unwrap();
        (
            output.status.success(),
            serde_json::from_slice::<serde_json::Value>(&output.stdout).unwrap(),
            String::from_utf8(output.stdout).unwrap(),
        )
    };
    let (ok, search, text) = invoke(
        "search",
        format!(
            r#"{{"query":"needle","projectPath":"{}"}}"#,
            project.display()
        ),
    );
    assert!(ok, "{text}");
    assert_eq!(search["corpus"], "central");
    assert_eq!(
        search["results"][0]["conversationId"],
        format!("central:{id}")
    );
    assert_eq!(search["results"][0]["host"], "hubhost");
    assert!(!text.contains("hidden-value"));
    assert!(!text.contains("secret.jsonl"));
    let (ok, view, _) = invoke(
        "view",
        format!(r#"{{"corpus":"central","conversationId":"central:{id}","scope":"all"}}"#),
    );
    assert!(ok);
    assert_eq!(view["messages"].as_array().unwrap().len(), 1);
    let (ok, denied, _) = invoke(
        "view",
        format!(r#"{{"corpus":"central","conversationId":"central:{id}","projectPath":"/other"}}"#),
    );
    assert!(!ok);
    assert_eq!(denied["error"]["code"], "scope_denied");
    let (ok, replay, _) = invoke(
        "view",
        format!(r#"{{"corpus":"local","conversationId":"local:{id}","scope":"all"}}"#),
    );
    assert!(!ok);
    assert_eq!(replay["error"]["code"], "corpus_mismatch");
    fs::write(&config,format!("backend='central'\n[central]\ntransport='ssh'\nssh_target='must-not-be-used'\ndata_dir={:?}\n",data.to_str().unwrap())).unwrap();
    let rpc = serde_json::json!({"schema":"sess-recall-rpc.v1","op":"search","request":{"query":"needle","scope":"all"}});
    let served = Command::cargo_bin("sess-recall")
        .unwrap()
        .args(["--config", config.to_str().unwrap(), "--serve-stdin"])
        .env("SSH_CONNECTION", "mock connection")
        .env("SESS_RECALL_CONFIG", "/nonexistent/attacker.toml")
        .write_stdin(rpc.to_string())
        .output()
        .unwrap();
    assert!(
        served.status.success(),
        "{}",
        String::from_utf8_lossy(&served.stdout)
    );
    let served_body: serde_json::Value = serde_json::from_slice(&served.stdout).unwrap();
    assert_eq!(served_body["corpus"], "central");
    assert_eq!(
        served_body["results"][0]["conversationId"],
        format!("central:{id}")
    );
    use std::os::unix::fs::PermissionsExt;
    let shim = t.path().join("ssh-shim");
    let bin = assert_cmd::cargo::cargo_bin("sess-recall");
    fs::write(
        &shim,
        format!(
            "#!/bin/sh\necho remote-stderr-secret >&2\nexec {:?} --config {:?} --serve-stdin\n",
            bin, config
        ),
    )
    .unwrap();
    fs::set_permissions(&shim, fs::Permissions::from_mode(0o700)).unwrap();
    let client = t.path().join("client.toml");
    fs::write(&client,format!("backend='central'\n[central]\ntransport='ssh'\nssh_target='user@hub'\nssh_binary={:?}\n",shim.to_str().unwrap())).unwrap();
    let remote = |op: &str, body: String| {
        Command::cargo_bin("sess-recall")
            .unwrap()
            .args([op, "--json"])
            .env("SESS_RECALL_CONFIG", &client)
            .write_stdin(body)
            .output()
            .unwrap()
    };
    let search = remote("search", r#"{"query":"needle","scope":"all"}"#.into());
    assert!(
        search.status.success(),
        "{}",
        String::from_utf8_lossy(&search.stdout)
    );
    assert!(!String::from_utf8_lossy(&search.stdout).contains("remote-stderr-secret"));
    let result: serde_json::Value = serde_json::from_slice(&search.stdout).unwrap();
    assert_eq!(
        result["results"][0]["conversationId"],
        format!("central:{id}")
    );
    let view = remote(
        "view",
        format!(r#"{{"corpus":"central","conversationId":"central:{id}","scope":"all"}}"#),
    );
    assert!(view.status.success());
    let verify=remote("verify",serde_json::json!({"host":"hubhost","logicalPath":"home/session.jsonl","sha256":"a".repeat(64)}).to_string());
    assert!(!verify.status.success());
    let failure: serde_json::Value = serde_json::from_slice(&verify.stdout).unwrap();
    assert_eq!(failure["schema"], "sess-verify.v1");
    assert_eq!(failure["corpus"], "central");
    assert_eq!(failure["verified"], false);
}

#[test]
fn ssh_rpc_uses_structured_stdin_without_remote_command() {
    use assert_cmd::Command;
    use std::os::unix::fs::PermissionsExt;
    let t = tempfile::tempdir().unwrap();
    let server = t.path().join("server.toml");
    fs::write(
        &server,
        "backend='central'\n[central]\ndata_dir='/nonexistent/index'\n",
    )
    .unwrap();
    let args = t.path().join("args");
    let shim = t.path().join("ssh-shim");
    let bin = assert_cmd::cargo::cargo_bin("sess-recall");
    fs::write(
        &shim,
        format!(
            "#!/bin/sh\nprintf '%s\\n' \"$@\" > {:?}\nexec {:?} --config {:?} --serve-stdin\n",
            args, bin, server
        ),
    )
    .unwrap();
    fs::set_permissions(&shim, fs::Permissions::from_mode(0o700)).unwrap();
    let client = t.path().join("client.toml");
    fs::write(&client,format!("backend='central'\n[central]\ntransport='ssh'\nssh_target='user@hub'\nssh_binary={:?}\n",shim.to_str().unwrap())).unwrap();
    let output = Command::cargo_bin("sess-recall")
        .unwrap()
        .args(["search", "--json"])
        .env("SESS_RECALL_CONFIG", &client)
        .write_stdin(r#"{"query":"needle","scope":"all"}"#)
        .output()
        .unwrap();
    assert!(!output.status.success()); // hub's missing index fails closed
    let argv = fs::read_to_string(args).unwrap();
    assert!(argv.contains("BatchMode=yes"));
    assert!(argv.contains("IdentitiesOnly=yes"));
    assert!(argv.contains("user@hub"));
    assert!(!argv.contains("sess-recall"));
    assert!(!argv.contains("needle"));
    let body: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(body["error"]["code"], "backend_unavailable");
}

#[test]
fn ssh_rpc_rejects_oversize_stdout_and_timeout() {
    use assert_cmd::Command;
    use std::os::unix::fs::PermissionsExt;
    let t = tempfile::tempdir().unwrap();
    let shim = t.path().join("ssh-shim");
    let cfg = t.path().join("recall.toml");
    let invoke = |script: &str, secs: u64| {
        fs::write(&shim, format!("#!/bin/sh\n{script}\n")).unwrap();
        fs::set_permissions(&shim, fs::Permissions::from_mode(0o700)).unwrap();
        fs::write(&cfg,format!("backend='central'\n[central]\ntransport='ssh'\nssh_target='user@hub'\nssh_binary={:?}\nssh_timeout_secs={secs}\n",shim.to_str().unwrap())).unwrap();
        Command::cargo_bin("sess-recall")
            .unwrap()
            .args(["search", "--json"])
            .env("SESS_RECALL_CONFIG", &cfg)
            .write_stdin(r#"{"query":"needle","scope":"all"}"#)
            .output()
            .unwrap()
    };
    let huge = invoke(
        "printf '{\"corpus\":\"central\",\"padding\":\"'; head -c 1100000 /dev/zero | tr '\\000' x; printf '\"}'",
        2,
    );
    assert!(!huge.status.success());
    assert!(huge.stdout.len() < 1024);
    let timeout = invoke("sleep 5", 1);
    assert!(!timeout.status.success());
    let value: serde_json::Value = serde_json::from_slice(&timeout.stdout).unwrap();
    assert_eq!(value["error"]["code"], "timeout");
}

#[test]
fn forced_command_rejects_fetch_and_client_paths_and_ignores_env() {
    use assert_cmd::Command;
    let t = tempfile::tempdir().unwrap();
    let config = t.path().join("hub.toml");
    fs::write(&config,"backend='central'\n[central]\ntransport='ssh'\nssh_target='must-not-be-used'\ndata_dir='/nonexistent/index'\n").unwrap();
    let call = |body: &str, configured: bool| {
        let mut cmd = Command::cargo_bin("sess-recall").unwrap();
        if configured {
            cmd.args(["--config", config.to_str().unwrap(), "--serve-stdin"]);
        } else {
            cmd.arg("--serve-stdin");
        }
        cmd.env("SSH_CONNECTION", "mock")
            .env("SSH_CLIENT", "mock")
            .env("SESS_RECALL_CONFIG", "/nonexistent/attacker.toml")
            .env("SESS_ARCHIVE_NAS_ROOT", "/nonexistent/attacker-nas")
            .env("XDG_CONFIG_HOME", t.path())
            .write_stdin(body)
            .output()
            .unwrap()
    };
    for body in [
        r#"{"schema":"sess-recall-rpc.v1","op":"fetch","request":{}}"#,
        r#"{"schema":"sess-recall-rpc.v1","op":"search","request":{"query":"x","scope":"all","data_dir":"/tmp/evil"}}"#,
        r#"{"schema":"sess-recall-rpc.v1","op":"search","request":{"query":"x","scope":"all"},"data_dir":"/tmp/evil"}"#,
    ] {
        let out = call(body, true);
        assert!(!out.status.success());
        let value: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
        assert_eq!(value["error"]["code"], "invalid_request");
    }
    let body =
        r#"{"schema":"sess-recall-rpc.v1","op":"search","request":{"query":"x","scope":"all"}}"#;
    let no_config = call(body, false);
    assert!(!no_config.status.success());
    let value: serde_json::Value = serde_json::from_slice(&no_config.stdout).unwrap();
    assert_eq!(value["error"]["code"], "backend_unavailable");
    let forced = call(body, true);
    assert!(!forced.status.success());
    let value: serde_json::Value = serde_json::from_slice(&forced.stdout).unwrap();
    assert_eq!(value["error"]["code"], "backend_unavailable");
    let wrong = Command::cargo_bin("sess-recall")
        .unwrap()
        .args(["--config", config.to_str().unwrap(), "search", "--json"])
        .write_stdin(r#"{"query":"x","scope":"all"}"#)
        .output()
        .unwrap();
    assert!(!wrong.status.success());
}

#[test]
fn ssh_rpc_preserves_closed_errors_and_rejects_false_success() {
    use assert_cmd::Command;
    use std::os::unix::fs::PermissionsExt;
    let t = tempfile::tempdir().unwrap();
    let shim = t.path().join("ssh-shim");
    let cfg = t.path().join("recall.toml");
    fs::write(&cfg,format!("backend='central'\n[central]\ntransport='ssh'\nssh_target='user@hub'\nssh_binary={:?}\n",shim.to_str().unwrap())).unwrap();
    let invoke = |script: &str, op: &str, body: &str| {
        fs::write(&shim, format!("#!/bin/sh\n{script}\n")).unwrap();
        fs::set_permissions(&shim, fs::Permissions::from_mode(0o700)).unwrap();
        let out = Command::cargo_bin("sess-recall")
            .unwrap()
            .args([op, "--json"])
            .env("SESS_RECALL_CONFIG", &cfg)
            .write_stdin(body)
            .output()
            .unwrap();
        assert!(!out.status.success());
        serde_json::from_slice::<serde_json::Value>(&out.stdout).unwrap()
    };
    let error = invoke(
        "echo '{\"error\":{\"code\":\"scope_denied\",\"message\":\"remote detail\"}}'; exit 1",
        "search",
        r#"{"query":"x","scope":"all"}"#,
    );
    assert_eq!(error["error"]["code"], "scope_denied");
    let invalid = invoke(
        "echo '{\"schema\":\"sess-verify.v1\",\"corpus\":\"central\",\"verified\":false}'",
        "verify",
        &serde_json::json!({"host":"h","logicalPath":"home/x","sha256":"a".repeat(64)}).to_string(),
    );
    assert_eq!(invalid["error"]["code"], "backend_unavailable");
}
