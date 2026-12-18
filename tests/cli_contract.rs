use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime};

use assert_cmd::Command;
use serde_json::Value;
use tempfile::TempDir;

use session_search::connectors::{Connector, antigravity::AntigravityConnector};
use session_search::model::{
    Agent, Conversation, Message, Role, SourceFile, UsageRecord, source_fingerprint,
};
use session_search::search::TantivyIndex;
use session_search::storage::Storage;

struct SeededData {
    _tmp: TempDir,
    data_dir: PathBuf,
    ids: SeededIds,
}

struct SeededIds {
    pi_voice_app_recent: i64,
    codex_voice_old: i64,
    claude_nonvoice: i64,
}

fn make_conversation(
    agent: Agent,
    workspace: &str,
    source_path: &str,
    title: &str,
    content: &str,
    started_at: i64,
) -> Conversation {
    let source_files = vec![SourceFile {
        path: PathBuf::from(source_path),
        mtime: started_at,
        size: content.len() as u64,
    }];

    let (provider, model, input, output, estimate) = match agent {
        Agent::PiAgent
        | Agent::Factory
        | Agent::OhMyPi
        | Agent::PrimeAgent
        | Agent::S2Code
        | Agent::Shuvlr => (Some("anthropic"), "claude-sonnet", 100, 50, Some(0.01)),
        Agent::Codex | Agent::Cursor | Agent::Antigravity => {
            (Some("openai"), "gpt-5", 200, 100, None)
        }
        Agent::ClaudeCode => (None, "claude-opus", 80, 40, None),
        Agent::Hermes => (Some("openrouter"), "hermes-model", 50, 25, Some(0.02)),
        Agent::OpenCode => (Some("openai"), "gpt-5-mini", 40, 20, Some(0.001)),
    };

    Conversation {
        agent,
        external_id: None,
        title: Some(title.to_string()),
        workspace: Some(PathBuf::from(workspace)),
        source_path: PathBuf::from(source_path),
        source_files: source_files.clone(),
        source_fingerprint: source_fingerprint(&source_files),
        started_at: Some(started_at),
        ended_at: Some(started_at + 1000),
        messages: vec![Message {
            idx: 0,
            role: Role::User,
            content: content.to_string(),
            timestamp: Some(started_at),
            model: None,
        }],
        usage: vec![UsageRecord {
            timestamp: Some(started_at),
            provider: provider.map(str::to_string),
            model: Some(model.to_string()),
            source_event_id: None,
            api_calls: 1,
            input_tokens: input,
            output_tokens: output,
            cache_read_tokens: 0,
            cache_write_tokens: 0,
            reasoning_tokens: 0,
            total_tokens: input + output,
            actual_cost_usd: None,
            estimated_cost_usd: estimate,
            metadata: Default::default(),
        }],
        metadata: Default::default(),
        links: vec![],
        host: session_search::model::default_host(),
        logical_source_key: None,
        source_digests: Vec::new(),
    }
}

fn seed_data() -> SeededData {
    let tmp = TempDir::new().expect("tempdir");
    let data_dir = tmp.path().join("data");
    std::fs::create_dir_all(&data_dir).expect("create data dir");

    let db_path = data_dir.join("sess.db");
    let tantivy_path = data_dir.join("tantivy");

    let mut storage = Storage::new(&db_path).expect("storage");
    let mut tantivy = TantivyIndex::open_or_create(&tantivy_path).expect("tantivy");
    tantivy.start_writer().expect("writer");

    let now = chrono::Utc::now().timestamp_millis();
    let ten_days_ago = now - (10 * 24 * 60 * 60 * 1000);

    let conv_pi_voice_app_recent = make_conversation(
        Agent::PiAgent,
        "/home/user/repos/voice-app",
        "/tmp/sess/pi-voice-app.jsonl",
        "Voice regression in voice-app",
        "Investigate why voice recognition in voice-app misses words.",
        now,
    );

    let conv_codex_voice_old = make_conversation(
        Agent::Codex,
        "/home/user/repos/other-project",
        "/tmp/sess/codex-voice.jsonl",
        "Improve voice preprocessing",
        "Tune voice pipeline and audio normalization for commands.",
        ten_days_ago,
    );

    let conv_claude_nonvoice = make_conversation(
        Agent::ClaudeCode,
        "/home/user/repos/non-voice",
        "/tmp/sess/claude-nonvoice.jsonl",
        "Refactor auth middleware",
        "Implement token refresh with robust auth middleware.",
        now,
    );

    let up1 = storage
        .upsert_conversation(&conv_pi_voice_app_recent)
        .expect("upsert 1");
    tantivy
        .add_conversation(&conv_pi_voice_app_recent, up1.conversation_id)
        .expect("index 1");

    let up2 = storage
        .upsert_conversation(&conv_codex_voice_old)
        .expect("upsert 2");
    tantivy
        .add_conversation(&conv_codex_voice_old, up2.conversation_id)
        .expect("index 2");

    let up3 = storage
        .upsert_conversation(&conv_claude_nonvoice)
        .expect("upsert 3");
    tantivy
        .add_conversation(&conv_claude_nonvoice, up3.conversation_id)
        .expect("index 3");

    tantivy.commit().expect("commit");

    drop(tantivy);
    drop(storage);

    SeededData {
        _tmp: tmp,
        data_dir,
        ids: SeededIds {
            pi_voice_app_recent: up1.conversation_id,
            codex_voice_old: up2.conversation_id,
            claude_nonvoice: up3.conversation_id,
        },
    }
}

fn run_search(data_dir: &Path, args: &[&str]) -> Value {
    let mut cmd = Command::cargo_bin("sess").expect("sess binary");
    // These tests assert the global contract; `--all` pins that even when the
    // test process happens to run inside a repository (project scoping).
    cmd.arg("--data-dir")
        .arg(data_dir)
        .arg("--no-auto-index")
        .arg("--all")
        .arg("search");

    for arg in args {
        cmd.arg(arg);
    }

    let assert = cmd.assert().success();
    let stdout = String::from_utf8(assert.get_output().stdout.clone()).expect("utf8 stdout");
    serde_json::from_str(&stdout).expect("json output")
}

fn run_usage_json(data_dir: &Path, args: &[&str]) -> Value {
    let mut cmd = Command::cargo_bin("sess").expect("sess binary");
    cmd.arg("--data-dir")
        .arg(data_dir)
        .arg("--no-auto-index")
        .arg("--all")
        .arg("usage");
    for arg in args {
        cmd.arg(arg);
    }
    cmd.arg("--json");
    let assert = cmd.assert().success();
    let stdout = String::from_utf8(assert.get_output().stdout.clone()).expect("utf8 stdout");
    serde_json::from_str(&stdout).expect("json output")
}

fn isolated_index_command(data_dir: &Path, home_dir: &Path) -> Command {
    let mut cmd = Command::cargo_bin("sess").expect("sess binary");
    cmd.env("HOME", home_dir)
        .env("CODEX_HOME", home_dir.join(".codex"))
        .env("XDG_DATA_HOME", home_dir.join(".local/share"))
        .env_remove("S2CODE_HOME")
        .env_remove("CLAUDE_CONFIG_DIR")
        .env_remove("HERMES_HOME")
        .env_remove("OPENCODE_DB")
        .env_remove("OPENCODE_STORAGE_ROOT")
        .env_remove("PI_CODING_AGENT_DIR")
        .env_remove("SESS_PI_AGENT_DIRS")
        .env_remove("SHIV_AGENT_DIR")
        .env_remove("OPENCLAW_HOME")
        .arg("--data-dir")
        .arg(data_dir)
        .arg("--no-semantic")
        .arg("index");
    cmd
}

fn run_index_with_codex_scan(scan_contents: &str, args: &[&str]) -> (String, usize) {
    run_index_with_codex_scan_cleanup(scan_contents, args, None)
}

fn run_index_with_codex_scan_cleanup(
    scan_contents: &str,
    args: &[&str],
    stale_cleanup: Option<&str>,
) -> (String, usize) {
    let tmp = TempDir::new().expect("tempdir");
    let data_dir = tmp.path().join("data");
    let home_dir = tmp.path().join("home");
    let sessions_dir = home_dir.join(".codex/sessions");
    std::fs::create_dir_all(&sessions_dir).expect("sessions dir");
    std::fs::write(
        sessions_dir.join("rollout-scan-fixture.jsonl"),
        scan_contents,
    )
    .expect("scan fixture");

    let missing_path = sessions_dir.join("rollout-retained.jsonl");
    let mut storage = Storage::new(&data_dir.join("sess.db")).expect("storage");
    storage
        .upsert_conversation(&make_conversation(
            Agent::Codex,
            "/project",
            missing_path.to_string_lossy().as_ref(),
            "Retained after partial scan",
            "This indexed row must survive an incomplete connector inventory.",
            1_000,
        ))
        .expect("seed retained row");
    if let Some(value) = stale_cleanup {
        storage
            .set_meta("stale_cleanup", value)
            .expect("stale cleanup setting");
    }
    drop(storage);

    let mut command = isolated_index_command(&data_dir, &home_dir);
    for arg in args {
        command.arg(arg);
    }
    let assert = command.assert().success();
    let stdout = String::from_utf8(assert.get_output().stdout.clone()).expect("utf8 stdout");
    let retained = Storage::new(&data_dir.join("sess.db"))
        .expect("storage after index")
        .stats()
        .expect("stats")
        .total_conversations;
    (stdout, retained)
}

#[test]
fn cli_voice_search_returns_voice_app_hits() {
    let seeded = seed_data();
    let json = run_search(&seeded.data_dir, &["voice", "--json", "--limit", "20"]);

    assert_eq!(json["query"], "voice");
    assert!(json["total_hits"].as_u64().unwrap() >= 2);

    let hits = json["hits"].as_array().expect("hits array");
    assert!(!hits.is_empty());

    let has_voice_app = hits.iter().any(|h| {
        h["workspace"]
            .as_str()
            .map(|w| w == "/home/user/repos/voice-app")
            .unwrap_or(false)
    });
    assert!(has_voice_app, "expected at least one voice-app hit");
}

#[test]
fn cli_workspace_filter_is_strict() {
    let seeded = seed_data();
    let json = run_search(
        &seeded.data_dir,
        &[
            "voice",
            "--workspace",
            "/home/user/repos/voice-app",
            "--json",
            "--limit",
            "20",
        ],
    );

    assert_eq!(json["total_hits"].as_u64().unwrap(), 1);

    let hits = json["hits"].as_array().expect("hits array");
    assert_eq!(hits.len(), 1);
    assert_eq!(hits[0]["workspace"], "/home/user/repos/voice-app");
    assert_eq!(
        hits[0]["id"].as_i64().unwrap(),
        seeded.ids.pi_voice_app_recent
    );
}

#[test]
fn cli_agent_filter_returns_only_requested_agent() {
    let seeded = seed_data();
    let json = run_search(
        &seeded.data_dir,
        &["voice", "--agent", "pi_agent", "--json", "--limit", "20"],
    );

    assert_eq!(json["total_hits"].as_u64().unwrap(), 1);

    let hits = json["hits"].as_array().expect("hits array");
    assert_eq!(hits.len(), 1);
    assert_eq!(hits[0]["agent"], "pi_agent");
    assert_eq!(
        hits[0]["id"].as_i64().unwrap(),
        seeded.ids.pi_voice_app_recent
    );
}

#[test]
fn cli_search_pagination_contract() {
    let seeded = seed_data();

    let page0 = run_search(
        &seeded.data_dir,
        &["voice", "--json", "--limit", "1", "--offset", "0"],
    );
    let page1 = run_search(
        &seeded.data_dir,
        &["voice", "--json", "--limit", "1", "--offset", "1"],
    );

    assert_eq!(page0["total_hits"], page1["total_hits"]);
    assert_eq!(page0["total_hits"].as_u64().unwrap(), 2);

    let p0_id = page0["hits"][0]["id"].as_i64().unwrap();
    let p1_id = page1["hits"][0]["id"].as_i64().unwrap();
    assert_ne!(p0_id, p1_id, "pages should not repeat first item");

    // Should include the old codex voice hit somewhere
    let ids = [p0_id, p1_id];
    assert!(ids.contains(&seeded.ids.codex_voice_old));
}

#[test]
fn cli_since_filter_applies_to_total_and_hits() {
    let seeded = seed_data();

    // Only the recent Pi voice-app conversation is from today.
    let json = run_search(
        &seeded.data_dir,
        &["voice", "--since", "today", "--json", "--limit", "20"],
    );

    assert_eq!(json["total_hits"].as_u64().unwrap(), 1);
    let hits = json["hits"].as_array().unwrap();
    assert_eq!(hits.len(), 1);
    assert_eq!(
        hits[0]["id"].as_i64().unwrap(),
        seeded.ids.pi_voice_app_recent
    );
}

#[test]
fn cli_json_shape_contract_for_bots() {
    let seeded = seed_data();
    let json = run_search(&seeded.data_dir, &["voice", "--json", "--limit", "5"]);

    assert!(json.get("query").is_some());
    assert!(json.get("total_hits").and_then(|v| v.as_u64()).is_some());
    assert!(json.get("query_time_ms").and_then(|v| v.as_u64()).is_some());
    assert!(json.get("hits").and_then(|v| v.as_array()).is_some());

    let hit = &json["hits"][0];
    assert!(hit.get("id").and_then(|v| v.as_i64()).is_some());
    assert!(hit.get("agent").and_then(|v| v.as_str()).is_some());
    assert!(hit.get("title").and_then(|v| v.as_str()).is_some());
    assert!(hit.get("source_path").and_then(|v| v.as_str()).is_some());
    assert!(hit.get("preview").and_then(|v| v.as_str()).is_some());
    assert!(hit.get("created_at").and_then(|v| v.as_str()).is_some());
    assert!(hit.get("score").and_then(|v| v.as_f64()).is_some());

    // Non-matching conversation should never appear in voice search
    let hits = json["hits"].as_array().unwrap();
    let has_nonvoice_conv = hits
        .iter()
        .any(|h| h["id"].as_i64() == Some(seeded.ids.claude_nonvoice));
    assert!(!has_nonvoice_conv);
}

#[test]
fn cli_usage_reports_harness_provider_and_model_splits() {
    let seeded = seed_data();
    let json = run_usage_json(&seeded.data_dir, &[]);

    assert_eq!(json["totals"]["tokens"]["total"], 570);
    assert_eq!(json["totals"]["api_calls"], 3);
    assert_eq!(json["by_harness"].as_array().unwrap().len(), 3);
    assert!(
        json["by_provider"]
            .as_array()
            .unwrap()
            .iter()
            .any(|row| row["label"] == "Unknown")
    );
    assert!(
        json["by_model"]
            .as_array()
            .unwrap()
            .iter()
            .any(|row| row["label"] == "gpt-5")
    );
}

#[test]
fn cli_usage_accepts_harness_alias_and_writes_standalone_html() {
    let seeded = seed_data();
    let filtered = run_usage_json(&seeded.data_dir, &["--harness", "codex"]);
    assert_eq!(filtered["totals"]["tokens"]["total"], 300);
    assert_eq!(filtered["by_harness"][0]["key"], "codex");

    let report_path = seeded.data_dir.join("reports/usage.html");
    let mut cmd = Command::cargo_bin("sess").expect("sess binary");
    cmd.arg("--data-dir")
        .arg(&seeded.data_dir)
        .arg("--no-auto-index")
        .arg("--all")
        .arg("usage")
        .arg("--html")
        .arg(&report_path)
        .assert()
        .success();
    let html = std::fs::read_to_string(report_path).expect("usage report");
    assert!(html.contains("Agent usage"));
    assert!(html.contains("<svg"));
    assert!(!html.contains("https://"));
}

#[test]
fn cli_usage_json_keeps_stdout_machine_readable_on_fresh_storage() {
    let tmp = TempDir::new().expect("tempdir");
    let mut cmd = Command::cargo_bin("sess").expect("sess binary");
    let assert = cmd
        .arg("--data-dir")
        .arg(tmp.path())
        .arg("--no-auto-index")
        .arg("usage")
        .arg("--json")
        .assert()
        .success();
    let stdout = String::from_utf8(assert.get_output().stdout.clone()).expect("utf8 stdout");
    let report: Value = serde_json::from_str(&stdout).expect("stdout is pure JSON");
    assert_eq!(report["totals"]["events"], 0);
}

#[test]
fn cli_usage_rejects_reversed_date_ranges() {
    let seeded = seed_data();
    let mut cmd = Command::cargo_bin("sess").expect("sess binary");
    cmd.arg("--data-dir")
        .arg(&seeded.data_dir)
        .arg("--no-auto-index")
        .arg("usage")
        .arg("--since")
        .arg("2026-07-20")
        .arg("--until")
        .arg("2026-07-10")
        .arg("--json")
        .assert()
        .failure()
        .stderr(predicates::str::contains(
            "--since must not be later than --until",
        ));
}

#[test]
fn cli_full_dry_run_routes_to_unbounded_read_only_preview() {
    let tmp = TempDir::new().expect("tempdir");
    let data_dir = tmp.path().join("data");
    let home_dir = tmp.path().join("home");
    std::fs::create_dir_all(&home_dir).expect("home");

    let mut cmd = isolated_index_command(&data_dir, &home_dir);
    let assert = cmd.arg("--full").arg("--dry-run").assert().success();
    let stdout = String::from_utf8(assert.get_output().stdout.clone()).expect("utf8 stdout");
    assert!(stdout.contains("Running dry-run full index (no writes)..."));
    assert!(
        !data_dir.exists(),
        "dry-run must not create its data directory"
    );
}

#[test]
fn cli_dry_run_does_not_migrate_or_create_index_files() {
    let tmp = TempDir::new().expect("tempdir");
    let data_dir = tmp.path().join("data");
    let home_dir = tmp.path().join("home");
    std::fs::create_dir_all(&data_dir).expect("data dir");
    std::fs::create_dir_all(&home_dir).expect("home dir");
    let db_path = data_dir.join("sess.db");

    let connection = rusqlite::Connection::open(&db_path).expect("legacy database");
    connection
        .execute_batch(
            "CREATE TABLE schema_migrations (
                version INTEGER PRIMARY KEY,
                applied_at INTEGER NOT NULL
            );",
        )
        .expect("migration table");
    for migration in session_search::storage::sqlite::MIGRATIONS
        .iter()
        .filter(|migration| migration.version <= 3)
    {
        connection
            .execute_batch(migration.sql)
            .expect("legacy migration");
        connection
            .execute(
                "INSERT INTO schema_migrations (version, applied_at) VALUES (?, 0)",
                [migration.version],
            )
            .expect("migration marker");
    }
    drop(connection);
    let before = std::fs::read(&db_path).expect("database snapshot");

    isolated_index_command(&data_dir, &home_dir)
        .arg("--full")
        .arg("--dry-run")
        .assert()
        .success();

    assert_eq!(
        std::fs::read(&db_path).expect("database after dry-run"),
        before
    );
    assert!(!data_dir.join("tantivy").exists());
    let mut entries = std::fs::read_dir(&data_dir)
        .expect("data directory")
        .map(|entry| {
            entry
                .expect("data directory entry")
                .file_name()
                .to_string_lossy()
                .into_owned()
        })
        .collect::<Vec<_>>();
    entries.sort();
    assert_eq!(entries, ["sess.db"]);
    let connection =
        rusqlite::Connection::open_with_flags(&db_path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
            .expect("read legacy database");
    let latest: u32 = connection
        .query_row("SELECT MAX(version) FROM schema_migrations", [], |row| {
            row.get(0)
        })
        .expect("latest migration");
    assert_eq!(latest, 3);
}

#[test]
fn cli_rejects_conflicting_full_and_rebuild_modes() {
    let tmp = TempDir::new().expect("tempdir");
    isolated_index_command(&tmp.path().join("data"), &tmp.path().join("home"))
        .arg("--full")
        .arg("--rebuild")
        .assert()
        .failure()
        .stderr(predicates::str::contains("cannot be used with"));
}

#[test]
fn full_index_preserves_rows_for_an_incomplete_connector_scan() {
    let (_, retained) = run_index_with_codex_scan("not json\n", &["--full"]);
    assert_eq!(retained, 1);
}

#[test]
fn incremental_index_preserves_rows_for_an_incomplete_connector_scan() {
    let (_, retained) = run_index_with_codex_scan("not json\n", &[]);
    assert_eq!(retained, 1);
}

#[test]
fn dry_run_does_not_preview_deletion_for_an_incomplete_connector_scan() {
    let (stdout, retained) = run_index_with_codex_scan("not json\n", &["--full", "--dry-run"]);
    assert!(stdout.contains("Would delete: 0"));
    assert_eq!(retained, 1);
}

#[test]
fn completed_connector_scan_deletes_confirmed_missing_rows_when_cleanup_is_on() {
    let valid_empty_rollout = r#"{"type":"session_meta","payload":{"id":"empty","cwd":"/project"}}
"#;
    let (_, retained) =
        run_index_with_codex_scan_cleanup(valid_empty_rollout, &["--full"], Some("on"));
    assert_eq!(retained, 0);
}

#[test]
fn completed_connector_scan_keeps_missing_rows_by_default() {
    let valid_empty_rollout = r#"{"type":"session_meta","payload":{"id":"empty","cwd":"/project"}}
"#;
    let (_, retained) = run_index_with_codex_scan(valid_empty_rollout, &["--full"]);
    assert_eq!(retained, 1);
}

#[test]
fn incremental_index_recovers_preserved_mtime_archive_move() {
    let tmp = TempDir::new().expect("tempdir");
    let data_dir = tmp.path().join("data");
    let home_dir = tmp.path().join("home");
    let active_root = home_dir.join(".codex/sessions");
    let archive_root = home_dir.join(".codex/archived_sessions");
    std::fs::create_dir_all(&active_root).expect("active root");
    std::fs::create_dir_all(&archive_root).expect("archive root");

    let active_path = active_root.join("rollout-preserved.jsonl");
    let archived_path = archive_root.join("rollout-preserved.jsonl");
    std::fs::write(
        &active_path,
        r#"{"type":"session_meta","payload":{"id":"archive-move","cwd":"/project"}}
{"type":"event_msg","timestamp":1705312800.5,"payload":{"type":"user_message","message":"Preserved archive"}}
"#,
    )
    .expect("rollout");
    std::fs::OpenOptions::new()
        .write(true)
        .open(&active_path)
        .expect("open rollout")
        .set_times(
            std::fs::FileTimes::new()
                .set_modified(SystemTime::UNIX_EPOCH + Duration::from_secs(10)),
        )
        .expect("old mtime");

    isolated_index_command(&data_dir, &home_dir)
        .arg("--full")
        .assert()
        .success();
    std::fs::rename(&active_path, &archived_path).expect("archive move");
    isolated_index_command(&data_dir, &home_dir)
        .assert()
        .success();

    let storage = Storage::new(&data_dir.join("sess.db")).expect("storage");
    let conversations = storage.get_all_conversations().expect("conversations");
    assert_eq!(conversations.len(), 1);
    assert_eq!(conversations[0].source_path, archived_path);
}

#[test]
fn codex_index_redacts_every_store_without_churn_and_safe_fallback_title() {
    let tmp = TempDir::new().expect("tempdir");
    let data_dir = tmp.path().join("data");
    let home_dir = tmp.path().join("home");
    let sessions = home_dir.join(".codex/sessions/2026/12/14");
    std::fs::create_dir_all(&sessions).expect("sessions");

    let jwt = format!(
        "eyJ{}.{}.{}",
        "A".repeat(48),
        "B".repeat(64),
        "C".repeat(64)
    );
    let secret = "fixture-index-secret-123";
    let rollout = [
        serde_json::json!({
            "type": "session_meta",
            "payload": {"id": "redaction-e2e", "cwd": "/fixture/project"}
        }),
        serde_json::json!({
            "type": "event_msg",
            "timestamp": "2026-12-14T12:00:00Z",
            "payload": {"type": "user_message", "message": format!("{jwt} API_KEY={secret}")}
        }),
        serde_json::json!({
            "type": "event_msg",
            "timestamp": "2026-12-14T12:00:01Z",
            "payload": {"type": "agent_message", "message": "safe searchable answer"}
        }),
    ]
    .into_iter()
    .map(|value| value.to_string())
    .collect::<Vec<_>>()
    .join("\n");
    std::fs::write(sessions.join("rollout-redaction.jsonl"), rollout).expect("rollout");

    isolated_index_command(&data_dir, &home_dir)
        .arg("--full")
        .assert()
        .success();
    let second = isolated_index_command(&data_dir, &home_dir)
        .assert()
        .success()
        .get_output()
        .stdout
        .clone();
    assert!(
        String::from_utf8(second)
            .unwrap()
            .contains("(0 new, 0 updated)")
    );

    let storage = Storage::new(&data_dir.join("sess.db")).expect("storage");
    let row = storage.get_all_conversations().unwrap().pop().unwrap();
    let conversation = storage.get_conversation(row.id).unwrap().unwrap();
    let stored = serde_json::to_string(&conversation).unwrap();
    assert!(!stored.contains(&jwt));
    assert!(!stored.contains(secret));
    assert!(conversation.derive_title().contains("***REDACTED:jwt***"));
    drop(storage);

    let run_json = |args: &[&str]| {
        let mut command = Command::cargo_bin("sess").unwrap();
        command
            .env("HOME", &home_dir)
            .env("CODEX_HOME", home_dir.join(".codex"))
            .env("XDG_DATA_HOME", home_dir.join(".local/share"))
            .env_remove("S2CODE_HOME")
            .arg("--data-dir")
            .arg(&data_dir)
            .arg("--no-semantic")
            .arg("--no-auto-index")
            .arg("--all")
            .args(args);
        let output = command.assert().success().get_output().stdout.clone();
        serde_json::from_slice::<Value>(&output).unwrap()
    };
    let search = run_json(&["search", "safe searchable answer", "--json"]);
    let view = run_json(&["view", &row.id.to_string(), "--json"]);
    for output in [search, view] {
        let output = serde_json::to_string(&output).unwrap();
        assert!(!output.contains(&jwt));
        assert!(!output.contains(secret));
    }
}

#[test]
fn incremental_index_retires_existing_antigravity_copies_with_default_cleanup() {
    let tmp = TempDir::new().expect("tempdir");
    let home = tmp.path().join("home");
    let data = tmp.path().join("data");
    let summary = home.join(".gemini/antigravity");
    let cli = home.join(".gemini/antigravity-cli");
    std::fs::create_dir_all(&data).unwrap();
    {
        let mut storage = Storage::new(&data.join("sess.db")).unwrap();
        let mut tantivy = TantivyIndex::open_or_create(&data.join("tantivy")).unwrap();
        tantivy.start_writer().unwrap();
        for root in [&summary, &cli] {
            std::fs::create_dir_all(root).unwrap();
            let db = rusqlite::Connection::open(root.join("conversation_summaries.db")).unwrap();
            db.execute_batch(
                "CREATE TABLE conversation_summaries (
                    conversation_id TEXT, title TEXT, preview TEXT, workspace_uris TEXT,
                    parent_conversation_id TEXT, last_modified_time TEXT, last_user_input_time TEXT
                 );
                 INSERT INTO conversation_summaries VALUES ('shared', 'Shared title', 'losingpreview', '[]', '', '', '');",
            ).unwrap();
            if root == &cli {
                db.execute_batch(
                    "CREATE VIRTUAL TABLE conversations_fts USING fts5(conversation_id, chunk_index, user_body, agent_body);
                     INSERT INTO conversations_fts VALUES ('shared', '0', 'winningprompt', 'winninganswer');",
                ).unwrap();
            }
            // Index the roots independently to reproduce the duplicate rows
            // the previous parser inserted.
            let scan = AntigravityConnector::new()
                .scan(std::slice::from_ref(root), None)
                .unwrap();
            let conversation = &scan[0];
            let row = storage.upsert_conversation(conversation).unwrap();
            tantivy
                .add_conversation(conversation, row.conversation_id)
                .unwrap();
        }
        tantivy.commit().unwrap();
        storage
            .set_meta("last_scan_ts", &i64::MAX.to_string())
            .unwrap();
        storage
            .set_meta("connector_parser_revision_antigravity", "1")
            .unwrap();
        assert_eq!(storage.get_all_conversations().unwrap().len(), 2);
    }

    isolated_index_command(&data, &home).assert().success();

    let storage = Storage::new(&data.join("sess.db")).unwrap();
    let conversations = storage.get_all_conversations().unwrap();
    assert_eq!(conversations.len(), 1);
    assert_eq!(conversations[0].external_id.as_deref(), Some("shared"));
    assert!(Path::new(&conversations[0].source_path).starts_with(&cli));
    assert_eq!(
        run_search(&data, &["winninganswer", "--json"])["total_hits"],
        1
    );
    assert_eq!(
        run_search(&data, &["losingpreview", "--json"])["total_hits"],
        0
    );
}

fn seed_cache_turns() -> (TempDir, PathBuf) {
    let tmp = TempDir::new().expect("tempdir");
    let data_dir = tmp.path().join("data");
    std::fs::create_dir_all(&data_dir).expect("create data dir");
    let mut storage = Storage::new(&data_dir.join("sess.db")).expect("storage");
    let start = 1_783_000_000_000_i64;
    let mut conversation = make_conversation(
        Agent::ClaudeCode,
        "/home/user/repos/cache-app",
        "/tmp/sess/claude-cache.jsonl",
        "Cache <heavy> session",
        "Long running session with a cache break.",
        start,
    );
    // Cold start, warm turn, then a break after a ten-minute idle gap.
    conversation.usage = [
        (0, 1_000, 0, 120_000),
        (60_000, 500, 120_000, 0),
        (660_000, 800, 0, 121_000),
    ]
    .into_iter()
    .map(|(offset, input, read, write)| UsageRecord {
        timestamp: Some(start + offset),
        provider: Some("anthropic".to_string()),
        model: Some("claude-opus".to_string()),
        source_event_id: None,
        api_calls: 1,
        input_tokens: input,
        output_tokens: 10,
        cache_read_tokens: read,
        cache_write_tokens: write,
        reasoning_tokens: 0,
        total_tokens: input + read + write + 10,
        actual_cost_usd: None,
        estimated_cost_usd: None,
        metadata: Default::default(),
    })
    .collect();
    storage
        .upsert_conversation(&conversation)
        .expect("upsert cache conversation");
    drop(storage);
    (tmp, data_dir)
}

#[test]
fn cli_usage_reports_prompt_cache_health_in_every_format() {
    let (_tmp, data_dir) = seed_cache_turns();
    let json = run_usage_json(&data_dir, &[]);
    let cache = &json["cache_health"];
    assert_eq!(cache["eligible_turns"], 3);
    assert_eq!(cache["overall"]["prompt_tokens"], 363_300);
    assert_eq!(cache["overall"]["cache_read_tokens"], 120_000);
    assert_eq!(cache["attribution"]["initial_turns"], 1);
    assert_eq!(cache["attribution"]["initial_miss_tokens"], 121_000);
    assert_eq!(cache["attribution"]["mid_session_turns"], 2);
    assert_eq!(cache["attribution"]["cache_breaks"], 1);
    assert_eq!(cache["attribution"]["write_spikes"], 1);
    assert_eq!(cache["attribution"]["read_drops"], 1);
    assert_eq!(cache["attribution"]["break_pct"], 50.0);
    let gaps = cache["by_idle_gap"].as_array().expect("idle gaps");
    assert_eq!(gaps.len(), 4);
    assert_eq!(gaps[0]["bucket"], "under_5m");
    assert_eq!(gaps[1]["bucket"], "5m_to_1h");
    assert_eq!(gaps[1]["attribution"]["cache_breaks"], 1);
    assert_eq!(
        cache["trend"].as_array().unwrap().len(),
        json["trend"].as_array().unwrap().len()
    );
    assert_eq!(cache["top_sessions"][0]["label"], "Cache <heavy> session");
    assert_eq!(
        cache["top_workspaces"][0]["workspace"],
        "/home/user/repos/cache-app"
    );
    assert_eq!(cache["top_models"][0]["key"], "claude-opus");
    assert!(json["by_harness"][0]["cache"]["cache_hit_pct"].is_f64());
    assert_eq!(cache["total_offending_sessions"], 1);

    let bounded = run_usage_json(&data_dir, &["--top", "0"]);
    assert!(
        bounded["cache_health"]["top_sessions"]
            .as_array()
            .unwrap()
            .is_empty()
    );
    assert_eq!(bounded["cache_health"]["total_offending_sessions"], 1);
    assert_eq!(bounded["by_model"].as_array().unwrap().len(), 1);

    let mut cmd = Command::cargo_bin("sess").expect("sess binary");
    let assert = cmd
        .arg("--data-dir")
        .arg(&data_dir)
        .arg("--no-auto-index")
        .arg("--all")
        .arg("usage")
        .assert()
        .success();
    let terminal = String::from_utf8(assert.get_output().stdout.clone()).expect("utf8 stdout");
    assert!(terminal.contains("Prompt Cache"));
    assert!(terminal.contains("Cache by Idle Gap"));
    assert!(terminal.contains("Top Cache-Miss Sessions"));
    assert!(terminal.contains("Hit%"));

    let report_path = data_dir.join("reports/cache.html");
    Command::cargo_bin("sess")
        .expect("sess binary")
        .arg("--data-dir")
        .arg(&data_dir)
        .arg("--no-auto-index")
        .arg("--all")
        .arg("usage")
        .arg("--html")
        .arg(&report_path)
        .assert()
        .success();
    let html = std::fs::read_to_string(report_path).expect("usage report");
    assert!(html.contains("Prompt Cache Health"));
    assert!(html.contains("Cache &lt;heavy&gt; session"));
    assert!(!html.contains("Cache <heavy> session"));
    assert!(!html.contains("https://"));
}

fn sess_command(data_dir: &Path) -> Command {
    let mut cmd = Command::cargo_bin("sess").expect("sess binary");
    cmd.arg("--data-dir")
        .arg(data_dir)
        .arg("--no-auto-index")
        .arg("--no-semantic")
        .arg("--all");
    cmd
}

fn json_stdout(cmd: &mut Command) -> Value {
    let assert = cmd.assert().success();
    serde_json::from_slice(&assert.get_output().stdout).expect("json output")
}

fn seed_hosts(rows: &[(&str, &str, &str, i64)]) -> (TempDir, PathBuf, Vec<i64>) {
    let tmp = TempDir::new().expect("tempdir");
    let data_dir = tmp.path().join("data");
    let mut storage = Storage::new(&data_dir.join("sess.db")).expect("storage");
    let mut tantivy = TantivyIndex::open_or_create(&data_dir.join("tantivy")).expect("tantivy");
    tantivy.start_writer().expect("writer");
    let mut ids = Vec::new();
    for (host, source_path, content, started_at) in rows {
        let mut conv = make_conversation(
            Agent::Codex,
            "/home/user/repos/fleet",
            source_path,
            content,
            content,
            *started_at,
        );
        conv.host = host.to_string();
        let id = storage
            .upsert_conversation(&conv)
            .expect("upsert")
            .conversation_id;
        tantivy.add_conversation(&conv, id).expect("index");
        ids.push(id);
    }
    tantivy.commit().expect("commit");
    (tmp, data_dir, ids)
}

#[test]
fn cli_host_filter_applies_before_ranking_and_limit() {
    let now = chrono::Utc::now().timestamp_millis();
    let mut rows = Vec::new();
    let paths: Vec<String> = (0..35)
        .map(|n| format!("/tmp/sess/fleet-{n}.jsonl"))
        .collect();
    for (n, path) in paths.iter().enumerate() {
        let (host, started_at) = if n < 30 {
            ("shuvdev", now - n as i64)
        } else {
            ("shuvbot", now - 1_000_000 - n as i64)
        };
        rows.push((host, path.as_str(), "fleet rollout notes", started_at));
    }
    let (_tmp, data_dir, ids) = seed_hosts(&rows);

    let bot = run_search(
        &data_dir,
        &[
            "fleet",
            "--host",
            "shuvbot",
            "--limit",
            "5",
            "--ranking",
            "newest",
            "--json",
        ],
    );
    assert_eq!(bot["total_hits"], 5);
    let hits = bot["hits"].as_array().expect("hits");
    assert_eq!(hits.len(), 5);
    assert!(hits.iter().all(|hit| hit["host"] == "shuvbot"));
    let mut hit_ids: Vec<i64> = hits.iter().map(|hit| hit["id"].as_i64().unwrap()).collect();
    hit_ids.sort_unstable();
    assert_eq!(hit_ids, ids[30..]);

    let unfiltered = run_search(
        &data_dir,
        &["fleet", "--limit", "5", "--ranking", "newest", "--json"],
    );
    assert_eq!(unfiltered["total_hits"], 35);
    assert!(
        unfiltered["hits"]
            .as_array()
            .unwrap()
            .iter()
            .all(|hit| hit["host"] == "shuvdev")
    );

    let stats = json_stdout(sess_command(&data_dir).args(["stats", "--host", "shuvbot", "--json"]));
    assert_eq!(stats["host"], "shuvbot");
    assert_eq!(stats["total_conversations"], 5);
    assert_eq!(stats["hosts"]["shuvbot"]["conversations"], 5);
    assert!(stats["hosts"].get("shuvdev").is_none());

    let usage = run_usage_json(&data_dir, &["--host", "shuvbot"]);
    assert_eq!(usage["indexed_conversations"], 5);
    assert_eq!(usage["filters"]["hosts"], serde_json::json!(["shuvbot"]));
    assert_eq!(
        usage["source_coverage_scope"],
        "host_corpus_raw_pre_report_dedup"
    );
    assert_eq!(usage["totals"]["api_calls"], 5);

    sess_command(&data_dir)
        .args(["search", "fleet", "--host", "../etc"])
        .assert()
        .failure();
}

#[test]
fn cli_view_resolves_a_source_on_the_requested_host() {
    let path = "/home/shuv/.claude/projects/-repo/shared.jsonl";
    let (_tmp, data_dir, ids) = seed_hosts(&[
        ("shuvdev", path, "dev copy", 1_000),
        ("shuvbot", path, "bot copy", 2_000),
    ]);

    for (host, id, content) in [
        ("shuvdev", ids[0], "dev copy"),
        ("shuvbot", ids[1], "bot copy"),
    ] {
        let view = json_stdout(
            sess_command(&data_dir).args(["view", "--host", host, "--source", path, "--json"]),
        );
        assert_eq!(view["host"], host);
        assert_eq!(view["messages"][0]["content"], content, "{id}");
        let positional =
            json_stdout(sess_command(&data_dir).args(["view", "--host", host, path, "--json"]));
        assert_eq!(positional["host"], host);
    }

    let ambiguous = sess_command(&data_dir)
        .args(["view", path])
        .assert()
        .failure();
    let stderr = String::from_utf8_lossy(&ambiguous.get_output().stderr).into_owned();
    assert!(stderr.contains("shuvbot, shuvdev"), "{stderr}");

    // The default host (local) has no copy of this source.
    sess_command(&data_dir)
        .args(["view", "--source", path])
        .assert()
        .failure();
    // A conversation ID on another host is not this host's conversation.
    sess_command(&data_dir)
        .args(["view", "--host", "shuvdev", &ids[1].to_string()])
        .assert()
        .failure();
    sess_command(&data_dir)
        .args(["view", &ids[0].to_string(), "--source", path])
        .assert()
        .failure();
}

#[test]
fn cli_archive_mode_disables_and_refuses_stale_cleanup() {
    let tmp = TempDir::new().expect("tempdir");
    let data_dir = tmp.path().join("data");

    let config = json_stdout(sess_command(&data_dir).args(["config", "--json"]));
    assert_eq!(config["archive_mode"], "off");
    assert_eq!(config["default_host"], "local");

    sess_command(&data_dir)
        .args(["config", "--stale-cleanup", "on"])
        .assert()
        .success();
    let config =
        json_stdout(sess_command(&data_dir).args(["config", "--archive-mode", "on", "--json"]));
    assert_eq!(config["archive_mode"], "on");
    assert_eq!(config["stale_cleanup"], "off");

    let refused = sess_command(&data_dir)
        .args(["config", "--stale-cleanup", "on"])
        .assert()
        .failure();
    assert!(String::from_utf8_lossy(&refused.get_output().stderr).contains("archive_mode"));
    sess_command(&data_dir)
        .args(["config", "--archive-mode", "off", "--stale-cleanup", "on"])
        .assert()
        .success();

    let config = json_stdout(sess_command(&data_dir).args([
        "config",
        "--default-host",
        "shuvdev",
        "--json",
    ]));
    assert_eq!(config["default_host"], "shuvdev");
    assert_eq!(config["stale_cleanup"], "on");
    sess_command(&data_dir)
        .args(["config", "--default-host", "has space"])
        .assert()
        .failure();
}

#[test]
fn cli_default_host_change_is_atomic_and_searchable_at_once() {
    let path = "/tmp/sess/relabel.jsonl";
    let (_tmp, data_dir, ids) = seed_hosts(&[
        ("local", path, "relabel notes", 1_000),
        ("shuvbot", path, "relabel notes", 2_000),
    ]);
    sess_command(&data_dir)
        .args(["config", "--stale-cleanup", "on"])
        .assert()
        .success();

    // Both hosts index the same source: nothing changes, not even archive_mode.
    let failed = sess_command(&data_dir)
        .args([
            "config",
            "--archive-mode",
            "on",
            "--default-host",
            "shuvbot",
        ])
        .assert()
        .failure();
    assert!(
        String::from_utf8_lossy(&failed.get_output().stderr)
            .contains("both hosts index the same source")
    );
    let config = json_stdout(sess_command(&data_dir).args(["config", "--json"]));
    assert_eq!(config["archive_mode"], "off");
    assert_eq!(config["stale_cleanup"], "on");
    assert_eq!(config["default_host"], "local");

    sess_command(&data_dir)
        .args(["config", "--default-host", "shuvdev"])
        .assert()
        .success();
    let hits = run_search(&data_dir, &["relabel", "--host", "shuvdev", "--json"]);
    let hits = hits["hits"].as_array().expect("hits");
    assert_eq!(hits.len(), 1);
    assert_eq!(hits[0]["id"], ids[0]);
    assert_eq!(hits[0]["host"], "shuvdev");
    let stale = run_search(&data_dir, &["relabel", "--host", "local", "--json"]);
    assert_eq!(stale["total_hits"], 0);
}
