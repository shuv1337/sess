//! Multi-host source homes and receipt-driven indexing (B5 slice 2).
//!
//! Each test builds archived views of other hosts' homes in a temp dir and
//! indexes them through the library or the `sess` binary. Nothing here reads
//! the developer's real home or environment: the library path never consults
//! them, and the binary runs with a sandboxed environment.

use std::fs;
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime};

use assert_cmd::cargo::CommandCargoExt;
use base64::Engine;
use rusqlite::Connection;
use serde_json::Value;
use session_search::connectors::source_home::SourceHomeConfig;
use session_search::indexer::Indexer;
use session_search::search::SearchQuery;
use session_search::search::query::execute_ranked;
use sha2::{Digest, Sha256};
use tempfile::TempDir;

fn write(path: &Path, text: impl AsRef<[u8]>) {
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(path, text).unwrap();
}

fn symlink(target: &Path, link: &Path) {
    fs::create_dir_all(link.parent().unwrap()).unwrap();
    std::os::unix::fs::symlink(target, link).unwrap();
}

fn claude(session: &str, text: &str) -> String {
    format!(
        "{{\"type\":\"user\",\"sessionId\":\"{session}\",\"cwd\":\"/work/{session}\",\"message\":{{\"role\":\"user\",\"content\":\"{text}\"}},\"timestamp\":\"2026-01-15T10:00:00Z\"}}\n"
    )
}

fn codex(id: &str, text: &str) -> String {
    format!(
        "{{\"type\":\"session_meta\",\"payload\":{{\"id\":\"{id}\",\"cwd\":\"/work/codex\"}}}}\n{{\"type\":\"event_msg\",\"timestamp\":1705312800.5,\"payload\":{{\"type\":\"user_message\",\"message\":\"{text}\"}}}}\n"
    )
}

fn pi(id: &str, text: &str) -> String {
    format!(
        "{{\"type\":\"session\",\"id\":\"{id}\",\"cwd\":\"/work/pi\",\"provider\":\"anthropic\",\"modelId\":\"claude\"}}\n{{\"type\":\"message\",\"timestamp\":\"2026-01-15T10:00:00Z\",\"message\":{{\"role\":\"user\",\"content\":[{{\"type\":\"text\",\"text\":\"{text}\"}}]}}}}\n"
    )
}

fn opencode_db(path: &Path, session_id: &str, text: &str) {
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    let connection = Connection::open(path).unwrap();
    connection
        .execute_batch(&format!(
            r#"CREATE TABLE session (
                id TEXT PRIMARY KEY, directory TEXT NOT NULL, title TEXT NOT NULL,
                time_created INTEGER NOT NULL, time_updated INTEGER NOT NULL, model TEXT
            );
            CREATE TABLE session_message (
                id TEXT PRIMARY KEY, session_id TEXT NOT NULL, type TEXT NOT NULL,
                seq INTEGER NOT NULL, time_created INTEGER NOT NULL,
                time_updated INTEGER NOT NULL, data TEXT NOT NULL
            );
            INSERT INTO session VALUES ('{session_id}', '/work/oc', 'OpenCode', 1000, 2000, NULL);
            INSERT INTO session_message VALUES
                ('m1', '{session_id}', 'assistant', 1, 2000, 2000,
                 '{{"time":{{"created":2000}},"content":[{{"type":"text","text":"{text}"}}]}}');"#
        ))
        .unwrap();
}

fn antigravity_db(path: &Path, id: &str, title: &str) {
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    let connection = Connection::open(path).unwrap();
    connection
        .execute_batch(
            "CREATE TABLE conversation_summaries (
                conversation_id text PRIMARY KEY, title text NOT NULL DEFAULT '',
                preview text NOT NULL DEFAULT '', workspace_uris text NOT NULL,
                parent_conversation_id text NOT NULL DEFAULT '',
                last_modified_time datetime NOT NULL, last_user_input_time datetime NOT NULL)",
        )
        .unwrap();
    connection
        .execute(
            "INSERT INTO conversation_summaries
             (conversation_id, title, preview, last_modified_time, workspace_uris, last_user_input_time)
             VALUES (?1, ?2, ?2, '', '[]', '')",
            [id, title],
        )
        .unwrap();
}

fn virtual_key(root: &str, agent: &str, id: &str) -> String {
    let encoded = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(id);
    format!("{root}/.sess-db-sources/{agent}/{encoded}")
}

fn sha256(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

fn set_old_mtime(path: &Path) {
    let old = SystemTime::UNIX_EPOCH + Duration::from_secs(1_600_000_000);
    fs::File::options()
        .write(true)
        .open(path)
        .unwrap()
        .set_modified(old)
        .unwrap();
}

fn receipt(host: &str, logical_path: &str, sha256: &str, seq: i64) -> String {
    format!(
        "{{\"schema\":\"sess-receipt.v1\",\"host\":\"{host}\",\"logical_path\":\"{logical_path}\",\"physical_path\":\"/raw/{host}/{logical_path}\",\"sha256\":\"{sha256}\",\"size_bytes\":1,\"received_at\":\"2026-12-17T00:00:00Z\",\"seq\":{seq}}}\n"
    )
}

struct Hub {
    temp: TempDir,
}

impl Hub {
    fn new() -> Self {
        Self {
            temp: TempDir::new().unwrap(),
        }
    }

    fn path(&self, rel: &str) -> PathBuf {
        self.temp.path().join(rel)
    }

    fn data(&self) -> PathBuf {
        self.path("data")
    }

    fn indexer(&self) -> Indexer {
        Indexer::new(&self.data(), false).unwrap()
    }

    fn configure(&self, indexer: &Indexer, homes: &[(&str, &str, &[&str])]) {
        let homes: Vec<SourceHomeConfig> = homes
            .iter()
            .map(|(host, view, backing)| {
                let mut home = SourceHomeConfig::new(host, self.path(view)).unwrap();
                home.backing_roots = backing.iter().map(|root| self.path(root)).collect();
                home
            })
            .collect();
        indexer.storage().set_source_homes(&homes).unwrap();
    }

    fn db(&self) -> Connection {
        Connection::open(self.data().join("sess.db")).unwrap()
    }

    /// `(host, agent, logical_source_key, source_path)` for every row.
    fn rows(&self) -> Vec<(String, String, String, String)> {
        let db = self.db();
        let mut statement = db
            .prepare(
                "SELECT host, agent, logical_source_key, source_path FROM conversations
                 ORDER BY host, agent, logical_source_key",
            )
            .unwrap();
        statement
            .query_map([], |row| {
                Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?))
            })
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap()
    }

    fn scan_complete(&self, host: &str, agent: &str) -> Option<bool> {
        self.db()
            .query_row(
                "SELECT complete FROM host_scan_state WHERE host = ?1 AND agent = ?2",
                [host, agent],
                |row| row.get(0),
            )
            .ok()
    }

    fn cursor_offset(&self, host: &str) -> Option<i64> {
        self.db()
            .query_row(
                "SELECT file_offset FROM receipt_cursors WHERE host = ?",
                [host],
                |row| row.get(0),
            )
            .ok()
    }
}

/// `(host, source_path)` of every hit for `text`.
fn search(indexer: &Indexer, text: &str, host: Option<&str>) -> Vec<(String, String)> {
    indexer.tantivy().reload_reader().unwrap();
    let query = SearchQuery {
        text: text.to_string(),
        host_filter: host.map(str::to_string),
        limit: 50,
        ..Default::default()
    };
    let mut hits: Vec<_> = execute_ranked(&query, indexer.tantivy(), None, &[])
        .unwrap()
        .hits
        .into_iter()
        .map(|hit| (hit.host, hit.source_path))
        .collect();
    hits.sort();
    hits
}

#[test]
fn hosts_with_identical_sources_stay_separate_and_an_offline_host_is_untouched() {
    let hub = Hub::new();
    for host in ["alpha", "beta"] {
        let home = format!("view/{host}/home");
        write(
            &hub.path(&format!("{home}/.claude/projects/-work/abc.jsonl")),
            claude("abc", &format!("{host} claudemarker")),
        );
        opencode_db(
            &hub.path(&format!("{home}/.local/share/opencode/opencode.db")),
            "ses_same",
            &format!("{host} opencodemarker"),
        );
    }
    let mut indexer = hub.indexer();
    hub.configure(
        &indexer,
        &[("alpha", "view/alpha", &[]), ("beta", "view/beta", &[])],
    );
    indexer.full_index().unwrap();

    let claude_key = "home/.claude/projects/-work/abc.jsonl".to_string();
    let opencode_key = virtual_key("home/.local/share/opencode", "opencode", "ses_same");
    let expected: Vec<_> = ["alpha", "beta"]
        .into_iter()
        .flat_map(|host| {
            [
                (
                    host.into(),
                    "claude_code".into(),
                    claude_key.clone(),
                    claude_key.clone(),
                ),
                (
                    host.into(),
                    "opencode".into(),
                    opencode_key.clone(),
                    opencode_key.clone(),
                ),
            ]
        })
        .collect();
    assert_eq!(hub.rows(), expected);
    assert_eq!(
        search(&indexer, "claudemarker", Some("alpha")),
        [("alpha".to_string(), claude_key.clone())]
    );
    assert_eq!(search(&indexer, "opencodemarker", None).len(), 2);

    // beta goes offline while alpha changes.
    fs::rename(hub.path("view/beta"), hub.path("beta-unmounted")).unwrap();
    write(
        &hub.path("view/alpha/home/.claude/projects/-work/abc.jsonl"),
        claude("abc", "alpha claudemarker updatedmarker"),
    );
    let stats = indexer.incremental_index().unwrap();
    assert_eq!(stats.conversations_updated, 1);
    assert_eq!(hub.rows(), expected);
    assert_eq!(
        search(&indexer, "updatedmarker", None),
        [("alpha".to_string(), claude_key)]
    );
    assert_eq!(
        search(&indexer, "claudemarker", Some("beta")).len(),
        1,
        "an offline host keeps its searchable rows"
    );
    assert_eq!(hub.scan_complete("alpha", "claude_code"), Some(true));
}

#[test]
fn ambient_environment_and_hostile_manifests_never_reach_outside_the_view() {
    let hub = Hub::new();
    let outside = hub.path("outside");
    // Everything the hub's own environment points at holds a canary.
    write(
        &outside.join("claude/projects/-x/canary.jsonl"),
        claude("canary", "CANARYTOKEN claude env"),
    );
    write(
        &outside.join("codex/sessions/rollout-canary.jsonl"),
        codex("canary", "CANARYTOKEN codex env"),
    );
    write(
        &outside.join("s2code/userdata/transcripts/readme.txt"),
        "not an export",
    );
    let fake_home = hub.path("hub-home");
    write(
        &fake_home.join(".claude/projects/-h/hub.jsonl"),
        claude("hub", "CANARYTOKEN hub home"),
    );

    let view = hub.path("view/hosta");
    write(
        &view.join(".sess-meta/roots.json"),
        r#"{"schema":"sess-roots.v1","host":"hosta","sender_home":"/home/sender","extra_roots":[]}"#,
    );
    write(
        &view.join("home/.claude/projects/-w/legit.jsonl"),
        claude("legit", "legitmarker"),
    );
    write(
        &view.join("home/.claude-work/projects/-w/relocated.jsonl"),
        claude("relocated", "relocatedmarker"),
    );
    // A manifest naming roots outside the sender's home, and one inside it.
    let manifest = serde_json::json!({
        "schema": "s2code-agent-homes.v1",
        "instances": [{
            "instanceId": "claude",
            "driver": "claudeAgent",
            "roots": [
                outside.join("claude/projects"),
                "/home/sender/../../etc/escape",
                "/home/sender/.claude-work/projects",
            ],
        }],
    });
    write(
        &view.join("home/.shuv2code/userdata/agent-homes.json"),
        manifest.to_string(),
    );

    let sess = |args: &[&str]| {
        let output = std::process::Command::cargo_bin("sess")
            .unwrap()
            .env_clear()
            .env("HOME", &fake_home)
            .env("XDG_DATA_HOME", fake_home.join(".local/share"))
            .env("CLAUDE_CONFIG_DIR", outside.join("claude"))
            .env("CODEX_HOME", outside.join("codex"))
            .env("S2CODE_HOME", outside.join("s2code"))
            .env("PI_CODING_AGENT_DIR", &outside)
            .env("SESS_PI_AGENT_DIRS", &outside)
            .env("OPENCODE_STORAGE_ROOT", &outside)
            .env("OPENCLAW_HOME", &outside)
            .arg("--data-dir")
            .arg(hub.data())
            .args(["--no-semantic", "--all"])
            .args(args)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "sess {args:?} failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        String::from_utf8(output.stdout).unwrap()
    };
    let view_arg = format!("hosta={}", view.display());
    sess(&["index", "--full", "--source-home", &view_arg]);

    let hits = |text: &str| -> usize {
        let output = sess(&["--no-auto-index", "search", text, "--json"]);
        serde_json::from_str::<Value>(&output).unwrap()["hits"]
            .as_array()
            .unwrap()
            .len()
    };
    assert_eq!(hits("CANARYTOKEN"), 0);
    assert_eq!(hits("legitmarker"), 1);
    assert_eq!(
        hits("relocatedmarker"),
        1,
        "a sender-home manifest root is rebased"
    );
    for (host, _, key, source_path) in hub.rows() {
        assert_eq!(host, "hosta");
        assert!(key.starts_with("home/") && source_path == key, "{key}");
    }

    // The sender's original path finds the archived row.
    let viewed = sess(&[
        "--no-auto-index",
        "view",
        "--host",
        "hosta",
        "--source",
        "/home/sender/.claude/projects/-w/legit.jsonl",
        "--json",
    ]);
    let viewed: Value = serde_json::from_str(&viewed).unwrap();
    assert_eq!(viewed["host"], "hosta");
    assert_eq!(
        viewed["source_path"],
        "home/.claude/projects/-w/legit.jsonl"
    );

    let config: Value = serde_json::from_str(&sess(&["config", "--json"])).unwrap();
    assert_eq!(config["source_homes"][0]["sender_home"], "/home/sender");
}

#[test]
fn a_symlink_escaping_the_view_is_refused_and_leaves_the_scan_incomplete() {
    let hub = Hub::new();
    // Codex reads through the link without resolving it, so only the
    // containment check stands between the scan and the canary.
    let canary = hub.path("outside/rollout-canary.jsonl");
    write(&canary, codex("evil", "CANARYTOKEN escaped"));
    symlink(
        &canary,
        &hub.path("view/h/home/.codex/sessions/rollout-evil.jsonl"),
    );
    write(
        &hub.path("view/h/home/.claude/projects/-w/ok.jsonl"),
        claude("ok", "claudemarker"),
    );
    let mut indexer = hub.indexer();
    hub.configure(&indexer, &[("h", "view/h", &[])]);
    indexer.full_index().unwrap();

    assert!(search(&indexer, "CANARYTOKEN", None).is_empty());
    assert_eq!(search(&indexer, "claudemarker", None).len(), 1);
    assert_eq!(hub.scan_complete("h", "codex"), Some(false));
    assert_eq!(hub.scan_complete("h", "claude_code"), Some(true));
    assert!(
        indexer
            .storage()
            .get_meta("last_scan_ts")
            .unwrap()
            .is_none(),
        "an incomplete scan does not mark the index fresh"
    );
}

#[test]
fn sources_canonicalized_through_view_symlinks_keep_archive_relative_keys() {
    let hub = Hub::new();
    let raw = hub.path("raw/h");
    let claude_file = raw.join("home/.claude/projects/-w/s.jsonl");
    write(&claude_file, claude("s", "linkedmarker"));
    let agy = raw.join("home/.gemini/antigravity/conversation_summaries.db");
    antigravity_db(&agy, "agy-1", "agytitlemarker");
    symlink(
        &claude_file,
        &hub.path("view/h/home/.claude/projects/-w/s.jsonl"),
    );
    symlink(
        &agy,
        &hub.path("view/h/home/.gemini/antigravity/conversation_summaries.db"),
    );

    // Without its backing root, the view's links lead outside and are refused.
    let mut indexer = hub.indexer();
    hub.configure(&indexer, &[("h", "view/h", &[])]);
    indexer.full_index().unwrap();
    assert!(hub.rows().is_empty());
    assert_eq!(hub.scan_complete("h", "claude_code"), Some(false));

    hub.configure(&indexer, &[("h", "view/h", &["raw/h"])]);
    indexer.full_index().unwrap();
    let claude_key = "home/.claude/projects/-w/s.jsonl".to_string();
    let agy_key = virtual_key("home/.gemini/antigravity", "antigravity", "agy-1");
    assert_eq!(
        hub.rows(),
        [
            ("h".into(), "antigravity".into(), agy_key.clone(), agy_key),
            (
                "h".into(),
                "claude_code".into(),
                claude_key.clone(),
                claude_key.clone()
            ),
        ]
    );
    let digest: (String, String) = hub
        .db()
        .query_row(
            "SELECT logical_path, sha256 FROM conversation_source_digests
             WHERE host = 'h' AND logical_path LIKE 'home/.claude/%'",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    assert_eq!(
        digest,
        (claude_key, sha256(&fs::read(&claude_file).unwrap()))
    );
}

#[test]
fn a_compressed_codex_rollout_keeps_its_uncompressed_key() {
    let hub = Hub::new();
    let sessions = hub.path("view/h/home/.codex/sessions/2026/01/01");
    write(
        &sessions.join("rollout-x.jsonl"),
        codex("x", "firstcopymarker"),
    );
    let mut indexer = hub.indexer();
    hub.configure(&indexer, &[("h", "view/h", &[])]);
    indexer.full_index().unwrap();
    let key = "home/.codex/sessions/2026/01/01/rollout-x.jsonl".to_string();
    assert_eq!(
        hub.rows(),
        [("h".into(), "codex".into(), key.clone(), key.clone())]
    );

    // The archive keeps the old `.jsonl` beside the compressed rollout.
    let compressed = zstd::encode_all(codex("x", "finalcopymarker").as_bytes(), 3).unwrap();
    write(&sessions.join("rollout-x.jsonl.zst"), &compressed);
    indexer.full_index().unwrap();
    assert_eq!(
        hub.rows(),
        [("h".into(), "codex".into(), key.clone(), key.clone())]
    );
    assert_eq!(
        search(&indexer, "finalcopymarker", None),
        [("h".into(), key)]
    );
    assert!(search(&indexer, "firstcopymarker", None).is_empty());
    let digest: String = hub
        .db()
        .query_row(
            "SELECT logical_path FROM conversation_source_digests WHERE host = 'h'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(
        digest,
        "home/.codex/sessions/2026/01/01/rollout-x.jsonl.zst"
    );
}

#[test]
fn a_receipt_reindexes_an_edit_that_kept_size_and_mtime() {
    let hub = Hub::new();
    let logical = "home/.claude/projects/-w/edit.jsonl";
    let file = hub.path("view/h").join(logical);
    write(&file, claude("edit", "alpha originalx body"));
    set_old_mtime(&file);
    let mut indexer = hub.indexer();
    hub.configure(&indexer, &[("h", "view/h", &[])]);
    indexer.full_index().unwrap();

    let before = fs::metadata(&file).unwrap();
    write(&file, claude("edit", "alpha replacedx body"));
    set_old_mtime(&file);
    let after = fs::metadata(&file).unwrap();
    assert_eq!(before.len(), after.len());
    assert_eq!(before.modified().unwrap(), after.modified().unwrap());

    // An mtime-driven refresh cannot see the edit.
    indexer.incremental_index().unwrap();
    assert!(search(&indexer, "replacedx", None).is_empty());

    let bytes = fs::read(&file).unwrap();
    let log = hub.path("receipts/h.jsonl");
    write(&log, receipt("h", logical, &sha256(&bytes), 1));
    let report = indexer.index_receipts("h", &log).unwrap();
    assert_eq!((report.receipts, report.files), (1, 1));
    assert_eq!(report.stats.conversations_updated, 1);
    assert_eq!(search(&indexer, "replacedx", None).len(), 1);
    assert!(search(&indexer, "originalx", None).is_empty());
    let stored: String = hub
        .db()
        .query_row(
            "SELECT sha256 FROM conversation_source_digests WHERE host = 'h' AND logical_path = ?",
            [logical],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(stored, sha256(&bytes));
    assert_eq!(
        hub.cursor_offset("h"),
        Some(fs::metadata(&log).unwrap().len() as i64)
    );
}

#[test]
fn receipt_cursor_replays_idempotently_and_holds_on_failure() {
    let hub = Hub::new();
    let view = hub.path("view/h");
    let a = "home/.claude/projects/-w/a.jsonl";
    let b = "home/.claude/projects/-w/b.jsonl";
    write(&view.join(a), claude("a", "amarker"));
    write(&view.join(b), claude("b", "bmarker"));
    let mut indexer = hub.indexer();
    hub.configure(&indexer, &[("h", "view/h", &[])]);
    indexer.full_index().unwrap();

    let digest = |rel: &str| sha256(&fs::read(view.join(rel)).unwrap());
    let complete = format!(
        "{}{}",
        receipt("h", a, &digest(a), 1),
        receipt("h", b, &digest(b), 2)
    );
    let log = hub.path("receipts/h.jsonl");
    write(&log, format!("{complete}{{\"schema\":\"sess-rec"));
    let report = indexer.index_receipts("h", &log).unwrap();
    assert_eq!(report.receipts, 2);
    assert_eq!(hub.cursor_offset("h"), Some(complete.len() as i64));

    // Replaying from offset 0 changes nothing.
    hub.db().execute("DELETE FROM receipt_cursors", []).unwrap();
    let replay = indexer.index_receipts("h", &log).unwrap();
    assert_eq!(replay.start_offset, 0);
    assert_eq!(
        (
            replay.stats.conversations_inserted,
            replay.stats.conversations_updated
        ),
        (0, 0)
    );
    assert_eq!(hub.cursor_offset("h"), Some(complete.len() as i64));

    let fails_and_holds = |indexer: &mut Indexer, complete: &str, tail: String| {
        write(&log, format!("{complete}{tail}"));
        assert!(indexer.index_receipts("h", &log).is_err());
        assert_eq!(hub.cursor_offset("h"), Some(complete.len() as i64));
    };
    // A missing source, a hash that no longer matches, a path escaping the view.
    fails_and_holds(
        &mut indexer,
        &complete,
        receipt(
            "h",
            "home/.claude/projects/-w/missing.jsonl",
            &"0".repeat(64),
            3,
        ),
    );
    fails_and_holds(&mut indexer, &complete, receipt("h", a, &"0".repeat(64), 3));
    fails_and_holds(
        &mut indexer,
        &complete,
        receipt("h", "home/../../outside.jsonl", &"0".repeat(64), 3),
    );

    // A write failure after verification holds the cursor until it succeeds.
    write(&view.join(b), claude("b", "bmarker bchangedmarker"));
    let changed = receipt("h", b, &digest(b), 3);
    hub.db()
        .execute_batch(
            "CREATE TRIGGER reject_message BEFORE INSERT ON messages
             BEGIN SELECT RAISE(ABORT, 'injected failure'); END;",
        )
        .unwrap();
    fails_and_holds(&mut indexer, &complete, changed.clone());
    hub.db()
        .execute_batch("DROP TRIGGER reject_message")
        .unwrap();
    write(&log, format!("{complete}{changed}"));
    indexer.index_receipts("h", &log).unwrap();
    let complete = format!("{complete}{changed}");
    assert_eq!(hub.cursor_offset("h"), Some(complete.len() as i64));
    assert_eq!(search(&indexer, "bchangedmarker", None).len(), 1);

    // A family rescan that meets an escaping link indexes what it safely
    // can but stays incomplete, so the cursor holds.
    let db = "home/.local/share/opencode/opencode.db";
    opencode_db(&view.join(db), "ses_r", "rescanmarker");
    write(&hub.path("outside/evil.json"), "{}");
    symlink(
        &hub.path("outside/evil.json"),
        &view.join("home/.local/share/opencode/storage/session/evil.json"),
    );
    fails_and_holds(&mut indexer, &complete, receipt("h", db, &digest(db), 4));
}

#[test]
fn legacy_clawdbot_sessions_are_indexed_only_when_registered() {
    let hub = Hub::new();
    let id = "0f8fad5b-d9cb-469f-a165-70867728950e";
    let rel = format!("home/.clawdbot/agents/main/sessions/{id}.jsonl");
    write(
        &hub.path("view/shuvbot-legacy").join(&rel),
        pi(id, "clawdbotmarker"),
    );
    let mut indexer = hub.indexer();
    hub.configure(&indexer, &[("shuvbot-legacy", "view/shuvbot-legacy", &[])]);
    indexer.full_index().unwrap();
    assert!(
        hub.rows().is_empty(),
        ".clawdbot is not discovered by default"
    );

    write(
        &hub.path("view/shuvbot-legacy/.sess-meta/roots.json"),
        serde_json::json!({
            "schema": "sess-roots.v1",
            "host": "shuvbot-legacy",
            "sender_home": "/home/olduser",
            "extra_roots": [{
                "id": "clawdbot",
                "agent": "pi_agent",
                "origin": "legacy",
                "sender_path": "/home/olduser/.clawdbot/agents/main/sessions",
                "view_rel": "home/.clawdbot/agents/main/sessions",
            }],
        })
        .to_string(),
    );
    indexer.full_index().unwrap();
    assert_eq!(
        hub.rows(),
        [(
            "shuvbot-legacy".into(),
            "pi_agent".into(),
            rel.clone(),
            rel.clone()
        )]
    );
    let record_kind: String = hub
        .db()
        .query_row("SELECT record_kind FROM conversations", [], |row| {
            row.get(0)
        })
        .unwrap();
    assert_eq!(record_kind, "automation");
    assert_eq!(search(&indexer, "clawdbotmarker", None).len(), 1);
}

const CURSOR_TRANSCRIPT: &str = r#"{"role":"user","message":{"content":[{"type":"text","text":"<user_query>\ncursormarker question\n</user_query>"}]}}
{"role":"assistant","message":{"content":[{"type":"text","text":"Answered."}]}}
"#;

fn s2code_exports() -> Vec<PathBuf> {
    let fixtures =
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/s2code-export-v1");
    let mut exports: Vec<PathBuf> = fs::read_dir(fixtures)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.to_string_lossy().ends_with(".jsonl.zst"))
        .collect();
    exports.sort();
    exports
}

#[test]
fn symlinked_s2code_exports_index_through_scans_and_receipts() {
    let hub = Hub::new();
    let exports = s2code_exports();
    let dir = "home/.shuv2code/userdata/transcripts";
    // The view links each export into the raw archive.
    let link = |export: &Path| -> String {
        let name = export.file_name().unwrap().to_str().unwrap();
        let raw = hub.path(&format!("raw/h/{dir}/{name}"));
        fs::create_dir_all(raw.parent().unwrap()).unwrap();
        fs::copy(export, &raw).unwrap();
        symlink(&raw, &hub.path(&format!("view/h/{dir}/{name}")));
        format!("{dir}/{name}")
    };
    let s2code_keys = || -> std::collections::BTreeSet<String> {
        hub.rows()
            .into_iter()
            .filter(|row| row.1 == "s2code")
            .map(|row| row.2)
            .collect()
    };

    let first = link(&exports[0]);
    let mut indexer = hub.indexer();
    hub.configure(&indexer, &[("h", "view/h", &["raw/h"])]);
    indexer.full_index().unwrap();
    assert_eq!(s2code_keys(), [first.clone()].into());
    assert_eq!(hub.scan_complete("h", "s2code"), Some(true));

    let second = link(&exports[1]);
    let log = hub.path("receipts/h.jsonl");
    let bytes = fs::read(hub.path(&format!("view/h/{second}"))).unwrap();
    write(&log, receipt("h", &second, &sha256(&bytes), 1));
    let report = indexer.index_receipts("h", &log).unwrap();
    assert_eq!(report.stats.conversations_inserted, 1);
    assert_eq!(s2code_keys(), [first, second].into());
}

#[test]
fn escaping_links_in_trees_a_scan_also_reads_leave_it_incomplete() {
    let hub = Hub::new();
    let view = hub.path("view/h");
    let outside = hub.path("outside");
    // Cursor reads chat metadata beside its projects root.
    let transcript = "home/.cursor/projects/p/agent-transcripts/agent-abc/agent-abc.jsonl";
    write(&view.join(transcript), CURSOR_TRANSCRIPT);
    write(&outside.join("meta.json"), r#"{"cwd":"/CANARYTOKEN"}"#);
    symlink(
        &outside.join("meta.json"),
        &view.join("home/.cursor/chats/ws/abc/meta.json"),
    );
    // Oh My Pi reads the standard Pi roots to drop sessions they already hold.
    let omp = "home/.omp/agent/sessions/p/2026_unique.jsonl";
    write(&view.join(omp), pi("unique", "ompmarker"));
    write(
        &outside.join("2026_unique.jsonl"),
        pi("unique", "CANARYTOKEN"),
    );
    symlink(&outside, &view.join("home/.pi/agent/sessions/escape"));

    let mut indexer = hub.indexer();
    hub.configure(&indexer, &[("h", "view/h", &[])]);
    indexer.full_index().unwrap();
    assert_eq!(hub.scan_complete("h", "cursor"), Some(false));
    assert_eq!(hub.scan_complete("h", "oh_my_pi"), Some(false));
    assert!(
        hub.rows()
            .iter()
            .all(|row| row.1 != "cursor" && row.1 != "oh_my_pi")
    );

    for (name, logical) in [("cursor", transcript), ("omp", omp)] {
        let log = hub.path(&format!("receipts/{name}.jsonl"));
        let bytes = fs::read(view.join(logical)).unwrap();
        write(&log, receipt("h", logical, &sha256(&bytes), 1));
        assert!(indexer.index_receipts("h", &log).is_err(), "{name}");
        assert_eq!(hub.cursor_offset("h"), None, "{name}");
    }
    assert!(search(&indexer, "CANARYTOKEN", None).is_empty());
}

#[test]
fn a_receipt_batch_replayed_after_a_crash_restores_tantivy() {
    let hub = Hub::new();
    let logical = "home/.claude/projects/-w/c.jsonl";
    let file = hub.path("view/h").join(logical);
    write(&file, claude("c", "beforecrash"));
    let mut indexer = hub.indexer();
    hub.configure(&indexer, &[("h", "view/h", &[])]);
    indexer.full_index().unwrap();

    write(&file, claude("c", "aftercrash"));
    let log = hub.path("receipts/h.jsonl");
    write(
        &log,
        receipt("h", logical, &sha256(&fs::read(&file).unwrap()), 1),
    );
    indexer.inject_receipt_crash_before_tantivy_commit();
    assert!(indexer.index_receipts("h", &log).is_err());
    drop(indexer);

    // SQLite committed the new text; Tantivy never did.
    let mut indexer = hub.indexer();
    let stored: i64 = hub
        .db()
        .query_row(
            "SELECT COUNT(*) FROM messages WHERE content LIKE '%aftercrash%'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(stored, 1);
    assert!(search(&indexer, "aftercrash", None).is_empty());
    assert_eq!(hub.cursor_offset("h"), None);

    indexer.index_receipts("h", &log).unwrap();
    assert_eq!(search(&indexer, "aftercrash", None).len(), 1);
    assert!(search(&indexer, "beforecrash", None).is_empty());
    assert_eq!(
        hub.cursor_offset("h"),
        Some(fs::metadata(&log).unwrap().len() as i64)
    );
}

#[test]
fn receipt_only_indexing_learns_roots_and_cursor_metadata_updates() {
    let hub = Hub::new();
    let view = hub.path("view/h");
    write(
        &view.join(".sess-meta/roots.json"),
        serde_json::json!({
            "schema": "sess-roots.v1",
            "host": "h",
            "sender_home": "/home/sender",
            "extra_roots": [{
                "id": "work",
                "agent": "claude_code",
                "origin": "manual",
                "sender_path": "/srv/claude/projects",
                "view_rel": "ext/work/projects",
            }],
        })
        .to_string(),
    );
    let transcript = "home/.cursor/projects/p/agent-transcripts/agent-abc/agent-abc.jsonl";
    let meta = "home/.cursor/chats/ws/abc/meta.json";
    write(&view.join(transcript), CURSOR_TRANSCRIPT);
    write(&view.join(meta), r#"{"cwd":"/work/before"}"#);
    let mut indexer = hub.indexer();
    hub.configure(&indexer, &[("h", "view/h", &[])]);

    let log = hub.path("receipts/h.jsonl");
    let digest = |rel: &str| sha256(&fs::read(view.join(rel)).unwrap());
    let mut lines = receipt("h", transcript, &digest(transcript), 1);
    write(&log, &lines);
    indexer.index_receipts("h", &log).unwrap();
    let homes = indexer.storage().source_homes().unwrap();
    assert_eq!(homes[0].sender_home.as_deref(), Some("/home/sender"));
    assert_eq!(homes[0].extra_roots[0].origin.as_deref(), Some("manual"));

    let workspace = || -> String {
        hub.db()
            .query_row("SELECT workspace FROM conversations", [], |row| row.get(0))
            .unwrap()
    };
    assert_eq!(workspace(), "/work/before");

    // Only the metadata changes, keeping its size.
    write(&view.join(meta), r#"{"cwd":"/work/after!"}"#);
    lines.push_str(&receipt("h", meta, &digest(meta), 2));
    write(&log, &lines);
    let report = indexer.index_receipts("h", &log).unwrap();
    assert_eq!(report.stats.conversations_updated, 1);
    assert_eq!(workspace(), "/work/after!");
    let meta_digest: String = hub
        .db()
        .query_row(
            "SELECT sha256 FROM conversation_source_digests WHERE logical_path = ?",
            [meta],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(meta_digest, digest(meta));
}

#[test]
fn receipt_batch_advances_cursor_for_codex_rollout_with_corrupt_line() {
    let hub = Hub::new();
    let view = hub.path("view/shuvbot");
    let logical = "home/.codex/sessions/2026/01/01/rollout-corrupt.jsonl";
    let mut content = Vec::new();
    content.extend_from_slice(
        b"{\"type\":\"session_meta\",\"payload\":{\"id\":\"corrupt\",\"cwd\":\"/work/codex\"}}\n",
    );
    content.extend_from_slice(
        b"{\"type\":\"event_msg\",\"timestamp\":1705312800.5,\"payload\":{\"type\":\"user_message\",\"message\":\"beforecorruptmarker\"}}\n",
    );
    content.extend_from_slice(b"\x00\x00{\"type\":\"event_msg\" corrupt mid-write\n");
    content.extend_from_slice(
        b"{\"type\":\"event_msg\",\"timestamp\":1705312805.5,\"payload\":{\"type\":\"agent_message\",\"message\":\"aftercorruptmarker\"}}\n",
    );
    write(&view.join(logical), &content);
    let mut indexer = hub.indexer();
    hub.configure(&indexer, &[("shuvbot", "view/shuvbot", &[])]);

    let bytes = fs::read(view.join(logical)).unwrap();
    let log = hub.path("receipts/shuvbot.jsonl");
    let line = receipt("shuvbot", logical, &sha256(&bytes), 1);
    write(&log, &line);

    let report = indexer.index_receipts("shuvbot", &log).unwrap();
    assert_eq!(report.files, 1);
    assert_eq!(hub.cursor_offset("shuvbot"), Some(line.len() as i64));
    assert_eq!(search(&indexer, "beforecorruptmarker", None).len(), 1);
    assert_eq!(search(&indexer, "aftercorruptmarker", None).len(), 1);
}

#[test]
fn an_agent_missing_from_a_view_keeps_its_rows_and_settles() {
    let hub = Hub::new();
    let view = hub.path("view/h");
    write(
        &view.join("home/.claude/projects/-w/a.jsonl"),
        claude("a", "claudemarker"),
    );
    write(
        &view.join("home/.codex/sessions/rollout-a.jsonl"),
        codex("a", "codexmarker"),
    );
    // An existing but empty data directory: OpenCode is not detected.
    fs::create_dir_all(view.join("home/.local/share/opencode")).unwrap();
    let mut indexer = hub.indexer();
    hub.configure(&indexer, &[("h", "view/h", &[])]);
    indexer
        .storage()
        .set_meta(session_search::indexer::STALE_CLEANUP_KEY, "on")
        .unwrap();
    indexer.full_index().unwrap();
    assert!(
        !indexer.needs_connector_rescan().unwrap(),
        "agents absent from the view must not force a rescan forever"
    );

    fs::remove_dir_all(view.join("home/.claude")).unwrap();
    indexer.incremental_index().unwrap();
    let agents: Vec<String> = hub.rows().into_iter().map(|row| row.1).collect();
    assert_eq!(agents, ["claude_code", "codex"]);
}

/// Tantivy's files with the contents of its JSON metadata (lock files come
/// and go with each writer).
fn tantivy_listing(data: &Path) -> Vec<(String, Vec<u8>)> {
    let mut files = fs::read_dir(data.join("tantivy"))
        .unwrap()
        .map(|entry| {
            let entry = entry.unwrap();
            let name = entry.file_name().to_string_lossy().into_owned();
            let contents = if name.ends_with(".json") {
                fs::read(entry.path()).unwrap()
            } else {
                Vec::new()
            };
            (name, contents)
        })
        .filter(|(name, _)| !name.ends_with(".lock"))
        .collect::<Vec<_>>();
    files.sort();
    files
}

#[test]
fn an_unchanged_receipt_rescan_neither_redacts_nor_touches_tantivy() {
    let hub = Hub::new();
    let view = hub.path("view/h");
    let db = "home/.local/share/opencode/opencode.db";
    opencode_db(
        &view.join(db),
        "ses_quiet",
        "DB_PASSWORD=fixture-secret-123456 quietmarker",
    );
    let indexer = hub.indexer();
    hub.configure(&indexer, &[("h", "view/h", &[])]);
    drop(indexer);
    let mut indexer = hub.indexer();
    let stats = indexer.full_index().unwrap();
    assert_eq!(stats.conversations_inserted, 1);
    assert_eq!(stats.redactions.by_type.get("credential"), Some(&1));
    drop(indexer);
    let before = tantivy_listing(&hub.data());

    // The store was received again (e.g. a WAL checkpoint) with no session
    // changes: OpenCode receipts rescan every family.
    let digest = sha256(&fs::read(view.join(db)).unwrap());
    let log = hub.path("receipts/h.jsonl");
    let line = receipt("h", db, &digest, 1);
    write(&log, &line);
    let mut indexer = hub.indexer();
    let report = indexer.index_receipts("h", &log).unwrap();
    assert_eq!(report.files, 1);
    assert_eq!(report.stats.files_scanned, 1);
    assert_eq!(
        (
            report.stats.conversations_inserted,
            report.stats.conversations_updated
        ),
        (0, 0)
    );
    assert!(
        report.stats.redactions.by_type.is_empty(),
        "unchanged conversations must not be redacted again: {:?}",
        report.stats.redactions.by_type
    );
    assert_eq!(hub.cursor_offset("h"), Some(line.len() as i64));
    drop(indexer);
    assert_eq!(
        tantivy_listing(&hub.data()),
        before,
        "a receipt batch that changed nothing must not commit to Tantivy"
    );
    assert_eq!(search(&hub.indexer(), "quietmarker", None).len(), 1);
}
