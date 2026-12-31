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
use serde_json::{Value, json};
use session_search::connectors::source_home::SourceHomeConfig;
use session_search::indexer::Indexer;
use session_search::receipts::{ReceiptSettle, VerifyHookPoint};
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
    opencode_db_sessions(path, &[(session_id, text)]);
}

fn opencode_db_sessions(path: &Path, sessions: &[(&str, &str)]) {
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    let connection = Connection::open(path).unwrap();
    connection
        .execute_batch(
            r#"CREATE TABLE session (
                id TEXT PRIMARY KEY, directory TEXT NOT NULL, title TEXT NOT NULL,
                time_created INTEGER NOT NULL, time_updated INTEGER NOT NULL, model TEXT
            );
            CREATE TABLE session_message (
                id TEXT PRIMARY KEY, session_id TEXT NOT NULL, type TEXT NOT NULL,
                seq INTEGER NOT NULL, time_created INTEGER NOT NULL,
                time_updated INTEGER NOT NULL, data TEXT NOT NULL
            );"#,
        )
        .unwrap();
    for (session_id, text) in sessions {
        connection
            .execute(
                "INSERT INTO session VALUES (?1, '/work/oc', 'OpenCode', 1000, 2000, NULL)",
                [session_id],
            )
            .unwrap();
        connection
            .execute(
                "INSERT INTO session_message VALUES
                    (?1, ?2, 'assistant', 1, 2000, 2000, ?3)",
                rusqlite::params![
                    format!("{session_id}-m1"),
                    session_id,
                    format!(
                        r#"{{"time":{{"created":2000}},"content":[{{"type":"text","text":"{text}"}}]}}"#
                    ),
                ],
            )
            .unwrap();
    }
}

/// One legacy OpenCode JSON session tree at `storage`: `session/` directly
/// under it, with a single message and part file.
fn opencode_legacy_tree(storage: &Path, session_id: &str, text: &str) {
    write(
        &storage
            .join("session/proj1")
            .join(format!("{session_id}.json")),
        json!({
            "id": session_id,
            "projectID": "proj1",
            "directory": "/work/oc-legacy",
            "title": "Legacy session",
            "time": {"created": 1000, "updated": 2000}
        })
        .to_string(),
    );
    let message_id = format!("{session_id}-msg1");
    let part_id = format!("{session_id}-part1");
    write(
        &storage
            .join("message")
            .join(session_id)
            .join(format!("{message_id}.json")),
        json!({
            "id": message_id,
            "sessionID": session_id,
            "role": "assistant",
            "time": {"created": 2000},
            "model": {"modelID": "gpt-legacy"}
        })
        .to_string(),
    );
    write(
        &storage
            .join("part")
            .join(&message_id)
            .join(format!("{part_id}.json")),
        json!({
            "id": part_id,
            "messageID": message_id,
            "type": "text",
            "text": text
        })
        .to_string(),
    );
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

fn fast_settle() -> ReceiptSettle {
    ReceiptSettle {
        wait: Duration::from_millis(200),
        poll: Duration::from_millis(10),
        ..ReceiptSettle::default()
    }
}

/// Append to a receipt log the way the receiver does.
fn append(path: &Path, text: &str) {
    use std::io::Write;
    fs::OpenOptions::new()
        .append(true)
        .open(path)
        .unwrap()
        .write_all(text.as_bytes())
        .unwrap();
}

/// Replace a raw file the way the receiver does: a new file renamed over
/// the old one.
fn replace(path: &Path, text: &str) {
    let staged = path.with_extension("staged");
    fs::write(&staged, text).unwrap();
    fs::rename(&staged, path).unwrap();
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

    /// An indexer that waits only briefly for a superseding receipt, so
    /// tests of unreceipted changes fail fast.
    fn indexer(&self) -> Indexer {
        let mut indexer = Indexer::new(&self.data(), false).unwrap();
        indexer.set_receipt_settle(fast_settle());
        indexer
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

    fn digests(&self, logical_path: &str) -> Vec<String> {
        let db = self.db();
        let mut statement = db
            .prepare(
                "SELECT sha256 FROM conversation_source_digests
                 WHERE host = 'h' AND logical_path = ? ORDER BY sha256",
            )
            .unwrap();
        statement
            .query_map([logical_path], |row| row.get(0))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap()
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

#[test]
fn a_raw_receipt_superseded_during_verification_indexes_the_newer_bytes() {
    let hub = Hub::new();
    let logical = "home/.claude/projects/-w/live.jsonl";
    let file = hub.path("view/h").join(logical);
    let first = claude("live", "firstlivemarker");
    write(&file, &first);
    let mut indexer = hub.indexer();
    hub.configure(&indexer, &[("h", "view/h", &[])]);
    let log = hub.path("receipts/h.jsonl");
    write(&log, receipt("h", logical, &sha256(first.as_bytes()), 1));

    // A push lands after the batch was read and before the file is hashed:
    // the file is replaced and its newer receipt appended past the batch.
    let second = claude("live", "secondlivemarker");
    let (hook_file, hook_log, hook_second) = (file.clone(), log.clone(), second.clone());
    let mut pushed = false;
    indexer.set_receipt_verify_hook(move |point| {
        if point == VerifyHookPoint::BeforeHashing && !pushed {
            pushed = true;
            replace(&hook_file, &hook_second);
            append(
                &hook_log,
                &receipt("h", logical, &sha256(hook_second.as_bytes()), 2),
            );
        }
    });

    let report = indexer.index_receipts("h", &log).unwrap();
    let eof = fs::metadata(&log).unwrap().len() as i64;
    assert_eq!((report.receipts, report.files), (2, 1));
    assert_eq!(report.end_offset, eof);
    assert_eq!(search(&indexer, "secondlivemarker", None).len(), 1);
    assert!(search(&indexer, "firstlivemarker", None).is_empty());
    assert_eq!(hub.digests(logical), [sha256(second.as_bytes())]);
    let cached: String = hub
        .db()
        .query_row(
            "SELECT sha256 FROM verified_receipt_digests
             WHERE host = 'h' AND logical_path = ?1",
            [logical],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(cached, sha256(second.as_bytes()));
    assert_eq!(hub.cursor_offset("h"), Some(eof));
}

#[test]
fn a_sqlite_replica_receive_in_flight_during_verification_is_awaited() {
    let hub = Hub::new();
    let view = hub.path("view/h");
    let logical = "home/.local/share/opencode/opencode.db";
    let db = view.join(logical);
    opencode_db(&db, "ses_live", "replicafirstmarker");
    let mut indexer = hub.indexer();
    indexer.set_receipt_settle(ReceiptSettle {
        wait: Duration::from_secs(30),
        ..fast_settle()
    });
    hub.configure(&indexer, &[("h", "view/h", &[])]);
    let log = hub.path("receipts/h.jsonl");
    write(
        &log,
        receipt("h", logical, &sha256(&fs::read(&db).unwrap()), 1),
    );

    // `sqlite3_rsync` rewrites the replica in place; the receiver appends
    // its receipt only after hashing the result, well after verification
    // first sees the new bytes.
    let (hook_db, hook_log) = (db.clone(), log.clone());
    let mut receiver = None;
    indexer.set_receipt_verify_hook(move |point| {
        if point != VerifyHookPoint::BeforeHashing || receiver.is_some() {
            return;
        }
        Connection::open(&hook_db)
            .unwrap()
            .execute(
                "UPDATE session_message SET data = replace(data, 'replicafirstmarker', 'replicasecondmarker')",
                [],
            )
            .unwrap();
        let digest = sha256(&fs::read(&hook_db).unwrap());
        let log = hook_log.clone();
        receiver = Some(std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(300));
            append(&log, &receipt("h", logical, &digest, 2));
        }));
    });

    let report = indexer.index_receipts("h", &log).unwrap();
    let eof = fs::metadata(&log).unwrap().len() as i64;
    assert_eq!((report.receipts, report.files), (2, 1));
    assert_eq!(report.end_offset, eof);
    assert_eq!(search(&indexer, "replicasecondmarker", None).len(), 1);
    assert!(search(&indexer, "replicafirstmarker", None).is_empty());
    // SQLite stores record no per-conversation digest.
    assert!(hub.digests(logical).is_empty());
    assert_eq!(hub.cursor_offset("h"), Some(eof));
}

#[test]
fn a_raw_file_replaced_after_verification_is_verified_and_parsed_again() {
    let hub = Hub::new();
    let logical = "home/.claude/projects/-w/drift.jsonl";
    let file = hub.path("view/h").join(logical);
    let first = claude("drift", "driftfirstmarker");
    write(&file, &first);
    let mut indexer = hub.indexer();
    hub.configure(&indexer, &[("h", "view/h", &[])]);
    let log = hub.path("receipts/h.jsonl");
    write(&log, receipt("h", logical, &sha256(first.as_bytes()), 1));

    // A push lands after verification and before parsing, so the parse
    // reads bytes newer than the digest that was verified.
    let second = claude("drift", "driftsecondmarker");
    let (hook_file, hook_log, hook_second) = (file.clone(), log.clone(), second.clone());
    let mut pushed = false;
    indexer.set_receipt_verify_hook(move |point| {
        if point == VerifyHookPoint::Verified && !pushed {
            pushed = true;
            replace(&hook_file, &hook_second);
            append(
                &hook_log,
                &receipt("h", logical, &sha256(hook_second.as_bytes()), 2),
            );
        }
    });

    indexer.index_receipts("h", &log).unwrap();
    let eof = fs::metadata(&log).unwrap().len() as i64;
    assert_eq!(search(&indexer, "driftsecondmarker", None).len(), 1);
    assert!(search(&indexer, "driftfirstmarker", None).is_empty());
    // The recorded digest is that of the bytes indexed, not the first one.
    assert_eq!(hub.digests(logical), [sha256(second.as_bytes())]);
    assert_eq!(hub.cursor_offset("h"), Some(eof));

    // A file that changes after every verification exhausts the passes and
    // fails closed, holding the cursor.
    let (hook_file, hook_log) = (file.clone(), log.clone());
    let mut version = 0;
    indexer.set_receipt_verify_hook(move |point| {
        if point == VerifyHookPoint::Verified {
            version += 1;
            let text = claude("drift", &format!("churn{version}marker"));
            replace(&hook_file, &text);
            append(
                &hook_log,
                &receipt("h", logical, &sha256(text.as_bytes()), 10 + version),
            );
        }
    });
    let changed = claude("drift", "driftthirdmarker");
    replace(&file, &changed);
    append(&log, &receipt("h", logical, &sha256(changed.as_bytes()), 3));
    let error = format!("{:#}", indexer.index_receipts("h", &log).unwrap_err());
    assert!(
        error.contains("changed while its receipt batch was being indexed")
            && error.contains("receipt cursor not advanced"),
        "{error}"
    );
    assert_eq!(hub.cursor_offset("h"), Some(eof));
}

#[test]
fn an_unreceipted_change_still_fails_closed_promptly() {
    let hub = Hub::new();
    let logical = "home/.claude/projects/-w/tamper.jsonl";
    let file = hub.path("view/h").join(logical);
    let original = claude("tamper", "tamperoriginalmarker");
    write(&file, &original);
    let mut indexer = hub.indexer();
    hub.configure(&indexer, &[("h", "view/h", &[])]);
    let log = hub.path("receipts/h.jsonl");
    let line = receipt("h", logical, &sha256(original.as_bytes()), 1);
    write(&log, &line);
    indexer.index_receipts("h", &log).unwrap();
    assert_eq!(hub.cursor_offset("h"), Some(line.len() as i64));

    // New bytes, and a receipt for them, then a tampered edit nobody
    // receipted.
    let received = claude("tamper", "tamperreceivedmarker");
    replace(&file, &received);
    append(
        &log,
        &receipt("h", logical, &sha256(received.as_bytes()), 2),
    );
    write(&file, claude("tamper", "tamperforgedmarker"));
    let started = std::time::Instant::now();
    let error = format!("{:#}", indexer.index_receipts("h", &log).unwrap_err());
    assert!(
        error.contains("changed since its receipt")
            && error.contains("no newer receipt arrived")
            && error.contains("receipt cursor not advanced"),
        "{error}"
    );
    assert!(started.elapsed() < Duration::from_secs(10));
    assert_eq!(hub.cursor_offset("h"), Some(line.len() as i64));
    assert!(search(&indexer, "tamperforgedmarker", None).is_empty());
    assert_eq!(hub.digests(logical), [sha256(original.as_bytes())]);
}

#[test]
fn a_file_that_never_matches_its_newer_receipts_exhausts_the_rechecks() {
    let hub = Hub::new();
    let logical = "home/.claude/projects/-w/churn.jsonl";
    let file = hub.path("view/h").join(logical);
    let original = claude("churn", "churnoriginalmarker");
    write(&file, &original);
    let mut indexer = hub.indexer();
    hub.configure(&indexer, &[("h", "view/h", &[])]);
    let log = hub.path("receipts/h.jsonl");
    write(&log, receipt("h", logical, &sha256(original.as_bytes()), 1));

    // Every re-check finds new bytes and a newer receipt that describes
    // something else, so the log keeps growing and nothing ever matches.
    let calls = std::sync::Arc::new(std::sync::atomic::AtomicU32::new(0));
    let (hook_file, hook_log, hook_calls) = (file.clone(), log.clone(), calls.clone());
    indexer.set_receipt_verify_hook(move |point| {
        if point != VerifyHookPoint::BeforeHashing {
            return;
        }
        let call = hook_calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1;
        replace(&hook_file, &claude("churn", &format!("churn{call}marker")));
        append(
            &hook_log,
            &receipt(
                "h",
                logical,
                &sha256(format!("other {call}").as_bytes()),
                1 + call as i64,
            ),
        );
    });

    let started = std::time::Instant::now();
    let error = format!("{:#}", indexer.index_receipts("h", &log).unwrap_err());
    assert!(
        error.contains("changed since its receipt")
            && error.contains("re-checks against newer receipts")
            && error.contains("receipt cursor not advanced"),
        "{error}"
    );
    assert_eq!(
        calls.load(std::sync::atomic::Ordering::SeqCst),
        ReceiptSettle::default().max_mismatches + 1
    );
    assert!(started.elapsed() < Duration::from_secs(10));
    assert_eq!(hub.cursor_offset("h"), None);
    assert!(hub.rows().is_empty());
}

type Row = (String, String, String, String);

/// Everything a failed batch must leave untouched: rows, digests, cursor.
fn snapshot(hub: &Hub, logical: &str) -> (Vec<Row>, Vec<String>, Option<i64>) {
    (hub.rows(), hub.digests(logical), hub.cursor_offset("h"))
}

#[test]
fn a_raw_file_replaced_without_a_receipt_after_verification_writes_nothing() {
    let hub = Hub::new();
    let logical = "home/.claude/projects/-w/forged.jsonl";
    let file = hub.path("view/h").join(logical);
    let original = claude("forged", "forgedoriginalmarker");
    write(&file, &original);
    let mut indexer = hub.indexer();
    hub.configure(&indexer, &[("h", "view/h", &[])]);
    let log = hub.path("receipts/h.jsonl");
    write(&log, receipt("h", logical, &sha256(original.as_bytes()), 1));
    indexer.index_receipts("h", &log).unwrap();

    // A receipted edit, then an unreceipted replacement that lands after
    // verification and before the parse.
    let received = claude("forged", "forgedreceivedmarker");
    replace(&file, &received);
    append(
        &log,
        &receipt("h", logical, &sha256(received.as_bytes()), 2),
    );
    let before = snapshot(&hub, logical);
    let hook_file = file.clone();
    let mut forged = false;
    indexer.set_receipt_verify_hook(move |point| {
        if point == VerifyHookPoint::Verified && !forged {
            forged = true;
            replace(&hook_file, &claude("forged", "forgedunverifiedmarker"));
        }
    });

    let error = format!("{:#}", indexer.index_receipts("h", &log).unwrap_err());
    assert!(
        error.contains("changed since its receipt")
            && error.contains("receipt cursor not advanced"),
        "{error}"
    );
    assert_eq!(snapshot(&hub, logical), before);
    assert_eq!(before.1, [sha256(original.as_bytes())]);
    assert!(search(&indexer, "forgedunverifiedmarker", None).is_empty());
    assert!(search(&indexer, "forgedreceivedmarker", None).is_empty());
    assert_eq!(search(&indexer, "forgedoriginalmarker", None).len(), 1);
    // Reopening (a fresh reader of the committed index) agrees.
    drop(indexer);
    assert!(search(&hub.indexer(), "forgedunverifiedmarker", None).is_empty());
}

fn rewrite_store(db: &Path, from: &str, to: &str) {
    // Let the store's timestamps move past the verification's view of it.
    std::thread::sleep(Duration::from_millis(20));
    Connection::open(db)
        .unwrap()
        .execute(
            "UPDATE session_message SET data = replace(data, ?1, ?2)",
            [from, to],
        )
        .unwrap();
}

#[test]
fn a_store_rewritten_without_a_receipt_after_verification_fails_closed() {
    let hub = Hub::new();
    let view = hub.path("view/h");
    let logical = "home/.local/share/opencode/opencode.db";
    let db = view.join(logical);
    opencode_db(&db, "ses_forged", "storeoriginalmarker");
    let mut indexer = hub.indexer();
    hub.configure(&indexer, &[("h", "view/h", &[])]);
    let log = hub.path("receipts/h.jsonl");
    write(
        &log,
        receipt("h", logical, &sha256(&fs::read(&db).unwrap()), 1),
    );
    let hook_db = db.clone();
    let mut forged = false;
    indexer.set_receipt_verify_hook(move |point| {
        if point == VerifyHookPoint::Verified && !forged {
            forged = true;
            rewrite_store(&hook_db, "storeoriginalmarker", "storeforgedmarker");
        }
    });

    let error = format!("{:#}", indexer.index_receipts("h", &log).unwrap_err());
    assert!(
        error.contains("changed since its receipt")
            && error.contains("no newer receipt arrived")
            && error.contains("receipt cursor not advanced"),
        "{error}"
    );
    assert!(hub.rows().is_empty());
    assert_eq!(hub.cursor_offset("h"), None);
    assert!(search(&indexer, "storeforgedmarker", None).is_empty());
}

#[test]
fn a_store_received_again_while_indexing_leaves_its_newer_receipt_queued() {
    let hub = Hub::new();
    let view = hub.path("view/h");
    let logical = "home/.local/share/opencode/opencode.db";
    let db = view.join(logical);
    opencode_db(&db, "ses_again", "storefirstmarker");
    let mut indexer = hub.indexer();
    hub.configure(&indexer, &[("h", "view/h", &[])]);
    let log = hub.path("receipts/h.jsonl");
    let first = receipt("h", logical, &sha256(&fs::read(&db).unwrap()), 1);
    write(&log, &first);
    let (hook_db, hook_log) = (db.clone(), log.clone());
    let mut received = false;
    indexer.set_receipt_verify_hook(move |point| {
        if point == VerifyHookPoint::Verified && !received {
            received = true;
            rewrite_store(&hook_db, "storefirstmarker", "storesecondmarker");
            let digest = sha256(&fs::read(&hook_db).unwrap());
            append(&hook_log, &receipt("h", logical, &digest, 2));
        }
    });

    let report = indexer.index_receipts("h", &log).unwrap();
    // The cursor stops at the batch, so the newer receipt is verified next.
    assert_eq!(report.end_offset, first.len() as i64);
    assert_eq!(hub.cursor_offset("h"), Some(first.len() as i64));
    assert_eq!(search(&indexer, "storesecondmarker", None).len(), 1);

    let next = indexer.index_receipts("h", &log).unwrap();
    let eof = fs::metadata(&log).unwrap().len() as i64;
    assert_eq!(
        (next.start_offset, next.end_offset, next.receipts),
        (first.len() as i64, eof, 1)
    );
    assert_eq!(hub.cursor_offset("h"), Some(eof));
}

#[test]
fn a_receipt_log_replaced_during_a_recheck_fails_closed() {
    let hub = Hub::new();
    let logical = "home/.claude/projects/-w/rotate.jsonl";
    let file = hub.path("view/h").join(logical);
    let original = claude("rotate", "rotateoriginalmarker");
    write(&file, &original);
    let mut indexer = hub.indexer();
    hub.configure(&indexer, &[("h", "view/h", &[])]);
    let log = hub.path("receipts/h.jsonl");
    let line = receipt("h", logical, &sha256(original.as_bytes()), 1);
    write(&log, &line);
    indexer.index_receipts("h", &log).unwrap();

    // The file changes with its receipt, and before it is hashed the log
    // is rotated to a new file (longer than the batch, so only its inode
    // tells) whose lines would vouch for other bytes.
    let changed = claude("rotate", "rotatechangedmarker");
    replace(&file, &changed);
    append(&log, &receipt("h", logical, &sha256(changed.as_bytes()), 2));
    let before = snapshot(&hub, logical);
    let (hook_file, hook_log) = (file.clone(), log.clone());
    let mut rotated = false;
    indexer.set_receipt_verify_hook(move |point| {
        if point == VerifyHookPoint::BeforeHashing && !rotated {
            rotated = true;
            let forged = claude("rotate", "rotateforgedmarker");
            replace(&hook_file, &forged);
            let lines = format!(
                "{}{}{}",
                receipt(
                    "h",
                    "home/.claude/projects/-w/other.jsonl",
                    &"0".repeat(64),
                    1
                ),
                receipt(
                    "h",
                    "home/.claude/projects/-w/other.jsonl",
                    &"0".repeat(64),
                    2
                ),
                receipt("h", logical, &sha256(forged.as_bytes()), 3),
            );
            let staged = hook_log.with_extension("new");
            fs::write(&staged, lines).unwrap();
            fs::rename(&staged, &hook_log).unwrap();
        }
    });

    let error = format!("{:#}", indexer.index_receipts("h", &log).unwrap_err());
    assert!(
        error.contains("replaced or truncated") && error.contains("receipt cursor not advanced"),
        "{error}"
    );
    assert_eq!(snapshot(&hub, logical), before);
    assert!(search(&indexer, "rotateforgedmarker", None).is_empty());
}

#[test]
fn a_raw_file_emptied_without_a_receipt_after_verification_fails_closed() {
    let hub = Hub::new();
    let logical = "home/.claude/projects/-w/emptied.jsonl";
    let file = hub.path("view/h").join(logical);
    let original = claude("emptied", "emptiedoriginalmarker");
    write(&file, &original);
    let mut indexer = hub.indexer();
    hub.configure(&indexer, &[("h", "view/h", &[])]);
    let log = hub.path("receipts/h.jsonl");
    write(&log, receipt("h", logical, &sha256(original.as_bytes()), 1));

    // An empty transcript parses to no conversation, so nothing reaches the
    // pre-write check; the post-parse check still sees the replacement.
    let hook_file = file.clone();
    let mut emptied = false;
    indexer.set_receipt_verify_hook(move |point| {
        if point == VerifyHookPoint::Verified && !emptied {
            emptied = true;
            replace(&hook_file, "");
        }
    });

    let error = format!("{:#}", indexer.index_receipts("h", &log).unwrap_err());
    assert!(
        error.contains("changed since its receipt")
            && error.contains("receipt cursor not advanced"),
        "{error}"
    );
    assert_eq!(hub.cursor_offset("h"), None);
    assert!(hub.rows().is_empty());
}

#[test]
fn opencode_receipt_scans_only_its_store_and_merges_shared_sessions() {
    let hub = Hub::new();
    let view = hub.path("view/h");
    let db_a = "home/.local/share/opencode/opencode.db";
    let db_b = "home/.local/share/opencode/opencode-local.db";
    opencode_db_sessions(
        &view.join(db_a),
        &[
            ("only-a", "alphaonlymarker"),
            ("shared", "sharedalphamarker"),
        ],
    );
    opencode_db_sessions(
        &view.join(db_b),
        &[("only-b", "betaonlymarker"), ("shared", "sharedbetamarker")],
    );
    let mut indexer = hub.indexer();
    hub.configure(&indexer, &[("h", "view/h", &[])]);
    let stats = indexer.full_index().unwrap();
    assert_eq!(stats.conversations_inserted, 3);
    assert_eq!(search(&indexer, "sharedbetamarker", None).len(), 1);

    // DB B changes without a receipt. A receipt for DB A only may rescan DB
    // A and the shared session, never DB B's unique session.
    Connection::open(view.join(db_b))
        .unwrap()
        .execute(
            "UPDATE session_message SET data = replace(data, 'betaonlymarker', 'betachangedmarker')",
            [],
        )
        .unwrap();
    let digest_a = sha256(&fs::read(view.join(db_a)).unwrap());
    let log = hub.path("receipts/h.jsonl");
    let line = receipt("h", db_a, &digest_a, 1);
    write(&log, &line);
    let report = indexer.index_receipts("h", &log).unwrap();
    assert_eq!((report.receipts, report.files), (1, 1));
    assert_eq!(
        report.stats.files_scanned, 2,
        "only DB A's unique session and the merged shared session are emitted"
    );
    assert_eq!(
        (
            report.stats.conversations_inserted,
            report.stats.conversations_updated
        ),
        (0, 0)
    );
    assert_eq!(search(&indexer, "alphaonlymarker", None).len(), 1);
    assert_eq!(search(&indexer, "sharedalphamarker", None).len(), 1);
    assert_eq!(search(&indexer, "sharedbetamarker", None).len(), 1);
    assert_eq!(search(&indexer, "betaonlymarker", None).len(), 1);
    assert!(
        search(&indexer, "betachangedmarker", None).is_empty(),
        "an untouched database's unique session must not be rescanned"
    );
    assert_eq!(hub.cursor_offset("h"), Some(line.len() as i64));
}

#[test]
fn verified_receipt_digests_cache_hits_across_runs_and_rehashes_on_change() {
    use std::os::unix::fs::{MetadataExt, PermissionsExt};

    let hub = Hub::new();
    let logical = "home/unrouted.bin";
    let file = hub.path("view/h").join(logical);
    let original = b"original cache payload";
    write(&file, original);
    let mut indexer = hub.indexer();
    hub.configure(&indexer, &[("h", "view/h", &[])]);
    let log = hub.path("receipts/h.jsonl");
    let original_digest = sha256(original);
    let first = receipt("h", logical, &original_digest, 1);
    write(&log, &first);
    let report = indexer.index_receipts("h", &log).unwrap();
    assert_eq!((report.files, report.unrouted), (1, 1));

    let cached = |hub: &Hub, logical: &str| -> (i64, i64, i64, i64, i64, i64, i64, String) {
        hub.db()
            .query_row(
                "SELECT dev, ino, size, mtime_sec, mtime_nsec, ctime_sec, ctime_nsec, sha256
                 FROM verified_receipt_digests WHERE host = 'h' AND logical_path = ?1",
                [logical],
                |row| {
                    Ok((
                        row.get(0)?,
                        row.get(1)?,
                        row.get(2)?,
                        row.get(3)?,
                        row.get(4)?,
                        row.get(5)?,
                        row.get(6)?,
                        row.get(7)?,
                    ))
                },
            )
            .unwrap()
    };
    let metadata = fs::metadata(&file).unwrap();
    let row = cached(&hub, logical);
    assert_eq!(row.0, metadata.dev() as i64);
    assert_eq!(row.1, metadata.ino() as i64);
    assert_eq!(row.2, metadata.len() as i64);
    assert_eq!(row.3, metadata.mtime());
    assert_eq!(row.4, metadata.mtime_nsec());
    assert_eq!(row.5, metadata.ctime());
    assert_eq!(row.6, metadata.ctime_nsec());
    assert_eq!(row.7, original_digest);

    // A fresh indexer (and fresh in-memory known map) uses the persistent
    // cache: rewriting the cached digest and sending it as the receipt would
    // fail a real hash, so success proves the cached digest was used.
    drop(indexer);
    let mut indexer = hub.indexer();
    let synthetic = "a".repeat(64);
    hub.db()
        .execute(
            "UPDATE verified_receipt_digests SET sha256 = ?1
             WHERE host = 'h' AND logical_path = ?2",
            rusqlite::params![synthetic, logical],
        )
        .unwrap();
    append(&log, &receipt("h", logical, &synthetic, 2));
    let report = indexer.index_receipts("h", &log).unwrap();
    assert_eq!((report.files, report.unrouted), (1, 1));
    let second_offset = fs::metadata(&log).unwrap().len() as i64;
    assert_eq!(hub.cursor_offset("h"), Some(second_offset));
    assert_eq!(cached(&hub, logical).7, synthetic);

    // A different receipt digest misses the cache, re-hashes the file, and
    // fails closed without advancing the cursor or changing the cache.
    append(&log, &receipt("h", logical, &"0".repeat(64), 3));
    let error = format!("{:#}", indexer.index_receipts("h", &log).unwrap_err());
    assert!(
        error.contains("changed since its receipt")
            && error.contains("receipt cursor not advanced"),
        "{error}"
    );
    assert_eq!(hub.cursor_offset("h"), Some(second_offset));
    assert_eq!(cached(&hub, logical).7, synthetic);

    // Restoring the true cached digest and changing permissions changes
    // ctime, so the cache misses and an unreadable file fails closed.
    // Root ignores mode 000, so skip that assertion when running as root.
    if unsafe { libc::geteuid() } != 0 {
        hub.db()
            .execute(
                "UPDATE verified_receipt_digests SET sha256 = ?1
                 WHERE host = 'h' AND logical_path = ?2",
                rusqlite::params![original_digest, logical],
            )
            .unwrap();
        append(&log, &receipt("h", logical, &original_digest, 4));
        fs::set_permissions(&file, fs::Permissions::from_mode(0o000)).unwrap();
        let error = format!("{:#}", indexer.index_receipts("h", &log).unwrap_err());
        fs::set_permissions(&file, fs::Permissions::from_mode(0o644)).unwrap();
        assert!(
            error.contains("missing or unreadable")
                && error.contains("receipt cursor not advanced"),
            "{error}"
        );
        assert_eq!(hub.cursor_offset("h"), Some(second_offset));
    }

    // A modified file misses the cache by identity, re-hashes, updates the
    // cache, and indexes the receipted bytes.
    let updated = b"updated cache payload with more bytes";
    write(&file, updated);
    let updated_digest = sha256(updated);
    append(&log, &receipt("h", logical, &updated_digest, 5));
    let report = indexer.index_receipts("h", &log).unwrap();
    assert_eq!(report.files, 1);
    assert_eq!(
        hub.cursor_offset("h"),
        Some(fs::metadata(&log).unwrap().len() as i64)
    );
    let row = cached(&hub, logical);
    assert_eq!(row.2, updated.len() as i64);
    assert_eq!(row.7, updated_digest);
}

#[test]
fn archive_only_antigravity_store_hashes_first_sight_then_uses_cache() {
    use std::os::unix::fs::{MetadataExt, PermissionsExt};

    let hub = Hub::new();
    let view = hub.path("view/h");
    let logical = "home/.gemini/antigravity/conversations/corrupt.db";
    let content = b"not a sqlite database";
    write(&view.join(logical), content);
    let mut indexer = hub.indexer();
    hub.configure(&indexer, &[("h", "view/h", &[])]);
    let log = hub.path("receipts/h.jsonl");
    let actual = sha256(content);

    // First sight is genuinely SHA-256 verified: a wrong receipt fails
    // closed and leaves no cache row.
    let wrong = receipt("h", logical, &"1".repeat(64), 1);
    write(&log, &wrong);
    let error = format!("{:#}", indexer.index_receipts("h", &log).unwrap_err());
    assert!(
        error.contains("changed since its receipt")
            && error.contains("receipt cursor not advanced"),
        "{error}"
    );
    assert_eq!(hub.cursor_offset("h"), None);
    let cached_count: i64 = hub
        .db()
        .query_row(
            "SELECT COUNT(*) FROM verified_receipt_digests WHERE host = 'h'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(cached_count, 0);

    // The correct receipt succeeds and persists the verified digest + full
    // identity (including ctime) for later receipts.
    let correct = receipt("h", logical, &actual, 2);
    append(&log, &correct);
    let report = indexer.index_receipts("h", &log).unwrap();
    assert_eq!((report.files, report.unrouted), (1, 0));
    assert_eq!(report.stats.files_scanned, 0);
    assert!(hub.rows().is_empty());
    let offset = fs::metadata(&log).unwrap().len() as i64;
    assert_eq!(hub.cursor_offset("h"), Some(offset));
    let metadata = fs::metadata(view.join(logical)).unwrap();
    let cached_row = |hub: &Hub| -> (i64, i64, i64, i64, i64, i64, i64, String) {
        hub.db()
            .query_row(
                "SELECT dev, ino, size, mtime_sec, mtime_nsec, ctime_sec, ctime_nsec, sha256
                     FROM verified_receipt_digests WHERE host = 'h' AND logical_path = ?1",
                [logical],
                |row| {
                    Ok((
                        row.get(0)?,
                        row.get(1)?,
                        row.get(2)?,
                        row.get(3)?,
                        row.get(4)?,
                        row.get(5)?,
                        row.get(6)?,
                        row.get(7)?,
                    ))
                },
            )
            .unwrap()
    };
    let row = cached_row(&hub);
    assert_eq!(row.0, metadata.dev() as i64);
    assert_eq!(row.1, metadata.ino() as i64);
    assert_eq!(row.2, metadata.len() as i64);
    assert_eq!(row.3, metadata.mtime());
    assert_eq!(row.4, metadata.mtime_nsec());
    assert_eq!(row.5, metadata.ctime());
    assert_eq!(row.6, metadata.ctime_nsec());
    assert_eq!(row.7, actual);

    // A second receipt for the unchanged identity+digest hits the cache.
    let synthetic = "b".repeat(64);
    hub.db()
        .execute(
            "UPDATE verified_receipt_digests SET sha256 = ?1
             WHERE host = 'h' AND logical_path = ?2",
            rusqlite::params![synthetic, logical],
        )
        .unwrap();
    append(&log, &receipt("h", logical, &synthetic, 3));
    let report = indexer.index_receipts("h", &log).unwrap();
    assert_eq!(report.files, 1);
    let offset3 = fs::metadata(&log).unwrap().len() as i64;
    assert_eq!(hub.cursor_offset("h"), Some(offset3));

    // A corrupted/unreadable store whose identity changed fails closed even
    // when the receipt digest matches the cached digest: ctime changed, so
    // the cache misses and the re-hash cannot read the file. Root ignores
    // mode 000, so skip this assertion when running as root.
    if unsafe { libc::geteuid() } != 0 {
        append(&log, &receipt("h", logical, &synthetic, 4));
        fs::set_permissions(view.join(logical), fs::Permissions::from_mode(0o000)).unwrap();
        let error = format!("{:#}", indexer.index_receipts("h", &log).unwrap_err());
        fs::set_permissions(view.join(logical), fs::Permissions::from_mode(0o644)).unwrap();
        assert!(
            error.contains("missing or unreadable")
                && error.contains("receipt cursor not advanced"),
            "{error}"
        );
        assert_eq!(hub.cursor_offset("h"), Some(offset3));
    }

    // Missing and escaped stores still fail containment before hashing.
    let missing = "home/.gemini/antigravity/conversations/missing.db";
    let missing_log = hub.path("receipts/h-missing.jsonl");
    write(&missing_log, receipt("h", missing, &"2".repeat(64), 5));
    let error = format!(
        "{:#}",
        indexer.index_receipts("h", &missing_log).unwrap_err()
    );
    assert!(
        error.contains("missing.db")
            && error.contains("cannot be read")
            && error.contains("receipt cursor not advanced"),
        "{error}"
    );
    assert_eq!(hub.cursor_offset("h"), Some(offset3));

    let escaped = "home/.gemini/antigravity/conversations/escape.db";
    let outside = hub.path("outside/real.db");
    write(&outside, b"outside");
    symlink(&outside, &view.join(escaped));
    let escaped_log = hub.path("receipts/h-escape.jsonl");
    write(&escaped_log, receipt("h", escaped, &"3".repeat(64), 6));
    let error = format!(
        "{:#}",
        indexer.index_receipts("h", &escaped_log).unwrap_err()
    );
    assert!(
        error.contains("cannot be read") && error.contains("receipt cursor not advanced"),
        "{error}"
    );
    assert_eq!(hub.cursor_offset("h"), Some(offset3));
}

#[test]
fn opencode_receipt_rebuilds_shared_session_removed_from_targeted_store() {
    let hub = Hub::new();
    let view = hub.path("view/h");
    let db_a = "home/.local/share/opencode/opencode.db";
    let db_b = "home/.local/share/opencode/opencode-local.db";
    opencode_db_sessions(&view.join(db_a), &[("shared", "alphastorepart")]);
    opencode_db_sessions(&view.join(db_b), &[("shared", "betastorepart")]);
    let mut indexer = hub.indexer();
    hub.configure(&indexer, &[("h", "view/h", &[])]);
    let stats = indexer.full_index().unwrap();
    assert_eq!(stats.conversations_inserted, 1);
    assert_eq!(search(&indexer, "alphastorepart", None).len(), 1);
    assert_eq!(search(&indexer, "betastorepart", None).len(), 1);

    // Remove the session from DB A; it survives only in DB B.
    let connection = Connection::open(view.join(db_a)).unwrap();
    connection
        .execute(
            "DELETE FROM session_message WHERE session_id = 'shared'",
            [],
        )
        .unwrap();
    connection
        .execute("DELETE FROM session WHERE id = 'shared'", [])
        .unwrap();
    drop(connection);
    let digest_a = sha256(&fs::read(view.join(db_a)).unwrap());
    let log = hub.path("receipts/h.jsonl");
    let line = receipt("h", db_a, &digest_a, 1);
    write(&log, &line);
    let report = indexer.index_receipts("h", &log).unwrap();
    assert_eq!((report.receipts, report.files), (1, 1));
    assert_eq!(report.stats.files_scanned, 1);
    assert_eq!(report.stats.conversations_updated, 1);
    assert!(
        search(&indexer, "alphastorepart", None).is_empty(),
        "removed targeted-store content must not stay stale"
    );
    assert_eq!(search(&indexer, "betastorepart", None).len(), 1);
    assert_eq!(hub.cursor_offset("h"), Some(line.len() as i64));
}

#[test]
fn opencode_receipt_only_cold_start_records_untargeted_sibling_contribution() {
    let hub = Hub::new();
    let view = hub.path("view/h");
    let db_a = "home/.local/share/opencode/opencode.db";
    let db_b = "home/.local/share/opencode/opencode-local.db";
    opencode_db_sessions(&view.join(db_a), &[("shared", "alphastorepart")]);
    opencode_db_sessions(&view.join(db_b), &[("shared", "betastorepart")]);
    let mut indexer = hub.indexer();
    hub.configure(&indexer, &[("h", "view/h", &[])]);
    let log = hub.path("receipts/h.jsonl");
    let digest_a = sha256(&fs::read(view.join(db_a)).unwrap());
    write(&log, receipt("h", db_a, &digest_a, 1));
    let report = indexer.index_receipts("h", &log).unwrap();
    assert_eq!(report.stats.conversations_inserted, 1);
    assert_eq!(search(&indexer, "alphastorepart", None).len(), 1);
    assert_eq!(search(&indexer, "betastorepart", None).len(), 1);
    let membership = |store: &str| -> i64 {
        hub.db()
            .query_row(
                "SELECT COUNT(*) FROM opencode_store_sessions
                 WHERE host = 'h' AND store_path = ?1 AND session_id = 'shared'",
                [store],
                |row| row.get(0),
            )
            .unwrap()
    };
    assert_eq!(membership(db_a), 1);
    assert_eq!(membership(db_b), 1);

    // Remove sess1 from B and send only a B receipt; the recorded positive
    // sibling contribution makes the merge rebuild sess1 from A alone.
    let connection = Connection::open(view.join(db_b)).unwrap();
    connection
        .execute(
            "DELETE FROM session_message WHERE session_id = 'shared'",
            [],
        )
        .unwrap();
    connection
        .execute("DELETE FROM session WHERE id = 'shared'", [])
        .unwrap();
    drop(connection);
    let digest_b = sha256(&fs::read(view.join(db_b)).unwrap());
    append(&log, &receipt("h", db_b, &digest_b, 2));
    let report = indexer.index_receipts("h", &log).unwrap();
    assert_eq!(report.stats.files_scanned, 1);
    assert_eq!(report.stats.conversations_updated, 1);
    assert_eq!(search(&indexer, "alphastorepart", None).len(), 1);
    assert!(
        search(&indexer, "betastorepart", None).is_empty(),
        "removed B copy must not remain in the merged session"
    );
    assert_eq!(membership(db_a), 1);
    assert_eq!(membership(db_b), 0);
}

#[test]
fn opencode_cold_start_without_baseline_falls_back_to_full_scan_and_seeds() {
    let hub = Hub::new();
    let view = hub.path("view/h");
    let db_a = "home/.local/share/opencode/opencode.db";
    let db_b = "home/.local/share/opencode/opencode-local.db";
    opencode_db_sessions(&view.join(db_a), &[("shared", "alphastorepart")]);
    opencode_db_sessions(&view.join(db_b), &[("shared", "betastorepart")]);
    let mut indexer = hub.indexer();
    hub.configure(&indexer, &[("h", "view/h", &[])]);
    indexer.full_index().unwrap();

    // Simulate an upgraded index: installed conversations but no store/session
    // baseline table yet.
    hub.db()
        .execute("DELETE FROM opencode_store_sessions WHERE host = 'h'", [])
        .unwrap();
    let connection = Connection::open(view.join(db_a)).unwrap();
    connection
        .execute(
            "DELETE FROM session_message WHERE session_id = 'shared'",
            [],
        )
        .unwrap();
    connection
        .execute("DELETE FROM session WHERE id = 'shared'", [])
        .unwrap();
    drop(connection);
    let digest_a = sha256(&fs::read(view.join(db_a)).unwrap());
    let log = hub.path("receipts/h.jsonl");
    let line = receipt("h", db_a, &digest_a, 1);
    write(&log, &line);
    let report = indexer.index_receipts("h", &log).unwrap();
    assert_eq!(report.stats.files_scanned, 1);
    assert_eq!(report.stats.conversations_updated, 1);
    assert!(search(&indexer, "alphastorepart", None).is_empty());
    assert_eq!(search(&indexer, "betastorepart", None).len(), 1);
    assert_eq!(hub.cursor_offset("h"), Some(line.len() as i64));

    // Baseline was seeded from the full-scan inventory, keyed logically.
    let rows: Vec<(String, String)> = {
        let db = hub.db();
        let mut statement = db
            .prepare(
                "SELECT store_path, session_id FROM opencode_store_sessions
                 WHERE host = 'h' ORDER BY store_path, session_id",
            )
            .unwrap();
        statement
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap()
    };
    assert_eq!(
        rows,
        [(
            "home/.local/share/opencode/opencode-local.db".to_string(),
            "shared".to_string()
        )]
    );
}

#[test]
fn opencode_targeted_receipt_preserves_untargeted_store_membership() {
    let hub = Hub::new();
    let view = hub.path("view/h");
    let db_a = "home/.local/share/opencode/opencode.db";
    let db_b = "home/.local/share/opencode/opencode-local.db";
    opencode_db_sessions(&view.join(db_a), &[("shared", "alphastorepart")]);
    opencode_db_sessions(&view.join(db_b), &[("shared", "betastorepart")]);
    let mut indexer = hub.indexer();
    hub.configure(&indexer, &[("h", "view/h", &[])]);
    indexer.full_index().unwrap();

    // Record a sentinel membership for untargeted DB B that its current
    // inventory does not contain; a targeted DB A scan must not overwrite it.
    hub.db()
        .execute(
            "INSERT INTO opencode_store_sessions (host, store_path, session_id)
             VALUES ('h', ?1, 'sentinel-b')",
            [db_b],
        )
        .unwrap();
    let digest_a = sha256(&fs::read(view.join(db_a)).unwrap());
    let log = hub.path("receipts/h.jsonl");
    let line = receipt("h", db_a, &digest_a, 1);
    write(&log, &line);
    indexer.index_receipts("h", &log).unwrap();
    let membership = |store: &str, session: &str| -> i64 {
        hub.db()
            .query_row(
                "SELECT COUNT(*) FROM opencode_store_sessions
                 WHERE host = 'h' AND store_path = ?1 AND session_id = ?2",
                [store, session],
                |row| row.get(0),
            )
            .unwrap()
    };
    assert_eq!(membership(db_b, "sentinel-b"), 1);
    assert_eq!(membership(db_b, "shared"), 1);
    assert_eq!(membership(db_a, "shared"), 1);
    let physical_keys: i64 = hub
        .db()
        .query_row(
            "SELECT COUNT(*) FROM opencode_store_sessions
             WHERE host = 'h' AND store_path LIKE '%/view/%'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(physical_keys, 0);
}

fn opencode_extra_root(id: &str, sender_path: &str, view_rel: &str) -> Value {
    json!({
        "id": id,
        "agent": "opencode",
        "origin": "env",
        "sender_path": sender_path,
        "view_rel": view_rel,
    })
}

#[test]
fn opencode_widened_family_root_audits_sibling_symlink_and_routes_receipts() {
    let hub = Hub::new();
    let view = hub.path("view/h");
    write(
        &view.join(".sess-meta/roots.json"),
        json!({
            "schema": "sess-roots.v1",
            "host": "h",
            "sender_home": "/home/sender",
            "extra_roots": [opencode_extra_root(
                "ocdb",
                "/srv/opencode/custom.db",
                "ext/ocdb/custom.db"
            )],
        })
        .to_string(),
    );
    opencode_db(
        &view.join("ext/ocdb/custom.db"),
        "inside",
        "insidefilemarker",
    );
    opencode_db(&hub.path("outside/canary.db"), "canary", "CANARYTOKEN");
    symlink(
        &hub.path("outside/canary.db"),
        &view.join("ext/ocdb/sibling.db"),
    );
    let mut indexer = hub.indexer();
    hub.configure(&indexer, &[("h", "view/h", &[])]);
    indexer.full_index().unwrap();
    assert_eq!(hub.scan_complete("h", "opencode"), Some(false));
    assert!(search(&indexer, "CANARYTOKEN", None).is_empty());
    assert!(hub.rows().iter().all(|row| row.1 != "opencode"));

    // Remove the escaping sibling. A legitimate sibling store is matched by
    // the widened family root, routed, and indexed from its own receipt.
    fs::remove_file(view.join("ext/ocdb/sibling.db")).unwrap();
    opencode_db(
        &view.join("ext/ocdb/sibling-good.db"),
        "sibling",
        "siblinggoodmarker",
    );
    let bytes = fs::read(view.join("ext/ocdb/sibling-good.db")).unwrap();
    let log = hub.path("receipts/h.jsonl");
    let line = receipt("h", "ext/ocdb/sibling-good.db", &sha256(&bytes), 1);
    write(&log, &line);
    let report = indexer.index_receipts("h", &log).unwrap();
    assert_eq!((report.files, report.unrouted), (1, 0));
    assert_eq!(
        report.stats.files_scanned, 2,
        "an unbaselined sibling database is recovered with the targeted store"
    );
    assert_eq!(search(&indexer, "insidefilemarker", None).len(), 1);
    assert_eq!(search(&indexer, "siblinggoodmarker", None).len(), 1);
    let baselines: Vec<String> = {
        let db = hub.db();
        let mut statement = db
            .prepare(
                "SELECT store_path FROM opencode_store_baselines
                 WHERE host = 'h' ORDER BY store_path",
            )
            .unwrap();
        statement
            .query_map([], |row| row.get(0))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap()
    };
    assert_eq!(
        baselines,
        [
            "ext/ocdb/custom.db".to_string(),
            "home/ext/ocdb/sibling-good.db".to_string()
        ]
    );
    assert_eq!(hub.cursor_offset("h"), Some(line.len() as i64));
}

#[test]
fn opencode_storage_root_audits_sibling_symlink_outside_view() {
    let hub = Hub::new();
    let view = hub.path("view/h");
    write(
        &view.join(".sess-meta/roots.json"),
        json!({
            "schema": "sess-roots.v1",
            "host": "h",
            "sender_home": "/home/sender",
            "extra_roots": [opencode_extra_root(
                "ocstorage",
                "/srv/opencode/storage",
                "ext/ocstorage/storage"
            )],
        })
        .to_string(),
    );
    fs::create_dir_all(view.join("ext/ocstorage/storage")).unwrap();
    opencode_db(&hub.path("outside/canary.db"), "canary", "CANARYTOKEN");
    symlink(
        &hub.path("outside/canary.db"),
        &view.join("ext/ocstorage/escape.db"),
    );
    let mut indexer = hub.indexer();
    hub.configure(&indexer, &[("h", "view/h", &[])]);
    indexer.full_index().unwrap();
    assert_eq!(hub.scan_complete("h", "opencode"), Some(false));
    assert!(search(&indexer, "CANARYTOKEN", None).is_empty());
    assert!(hub.rows().iter().all(|row| row.1 != "opencode"));
}

#[test]
fn opencode_new_file_root_recovers_previously_unrouted_sibling_legacy_sessions() {
    let hub = Hub::new();
    let view = hub.path("view/h");
    fs::create_dir_all(view.join("home")).unwrap();
    write(
        &view.join(".sess-meta/roots.json"),
        json!({
            "schema": "sess-roots.v1",
            "host": "h",
            "sender_home": "/home/sender",
            "extra_roots": [opencode_extra_root(
                "ocdb",
                "/srv/opencode/custom.db",
                "ext/ocdb/custom.db"
            )],
        })
        .to_string(),
    );
    // The sibling legacy tree is directly beside the not-yet-present
    // file-valued root, so the first receipt cannot be routed yet.
    opencode_legacy_tree(
        &view.join("ext/ocdb"),
        "legacy-session",
        "legacyrecoveredsessionmarker",
    );
    let legacy_logical = "ext/ocdb/session/proj1/legacy-session.json";
    let legacy_file = view.join(legacy_logical);
    let mut indexer = hub.indexer();
    hub.configure(&indexer, &[("h", "view/h", &[])]);
    let log = hub.path("receipts/h.jsonl");
    let first = receipt(
        "h",
        legacy_logical,
        &sha256(&fs::read(&legacy_file).unwrap()),
        1,
    );
    write(&log, &first);
    let first_report = indexer.index_receipts("h", &log).unwrap();
    assert_eq!(first_report.files, 1);
    assert_eq!(
        first_report.unrouted, 1,
        "the missing file-valued root does not yet widen to its sibling"
    );
    assert!(search(&indexer, "legacyrecoveredsessionmarker", None).is_empty());
    assert_eq!(hub.cursor_offset("h"), Some(first.len() as i64));

    // The file-valued root appears with its own database and receipt.
    let db = view.join("ext/ocdb/custom.db");
    opencode_db(&db, "db-live", "newcustomdbmarker");
    append(
        &log,
        &receipt(
            "h",
            "ext/ocdb/custom.db",
            &sha256(&fs::read(&db).unwrap()),
            2,
        ),
    );
    let report = indexer.index_receipts("h", &log).unwrap();
    assert_eq!(report.files, 1);
    assert_eq!(report.stats.conversations_inserted, 2);
    assert_eq!(
        search(&indexer, "legacyrecoveredsessionmarker", None).len(),
        1
    );
    assert_eq!(search(&indexer, "newcustomdbmarker", None).len(), 1);
    let baseline: Vec<(String, String)> = {
        let db = hub.db();
        let mut statement = db
            .prepare(
                "SELECT store_path, session_id FROM opencode_store_sessions
                 WHERE host = 'h' ORDER BY store_path, session_id",
            )
            .unwrap();
        statement
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap()
    };
    assert!(
        baseline.contains(&("ext/ocdb".to_string(), "legacy-session".to_string())),
        "{baseline:?}"
    );
    assert!(
        baseline.contains(&("ext/ocdb/custom.db".to_string(), "db-live".to_string())),
        "{baseline:?}"
    );
    assert_eq!(
        hub.cursor_offset("h"),
        Some(fs::metadata(&log).unwrap().len() as i64)
    );
}

#[test]
fn opencode_incremental_recovery_clears_store_baseline_for_later_receipts() {
    let hub = Hub::new();
    let view = hub.path("view/h");
    let db_a = "home/.local/share/opencode/opencode.db";
    let db_b = "home/.local/share/opencode/opencode-local.db";
    opencode_db_sessions(&view.join(db_a), &[("seed-a", "seedaMarker")]);
    opencode_db_sessions(&view.join(db_b), &[("seed-b", "seedbMarker")]);
    let mut indexer = hub.indexer();
    hub.configure(&indexer, &[("h", "view/h", &[])]);
    indexer.full_index().unwrap();
    let baseline_count: i64 = hub
        .db()
        .query_row(
            "SELECT COUNT(*) FROM opencode_store_sessions WHERE host = 'h'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(baseline_count, 2);

    // Add a shared session to both stores and age them below the incremental
    // watermark. Only the inventory fallback can recover it, without
    // returning a fresh store inventory.
    for (db, text) in [
        (db_a, "recoveredacopymarker"),
        (db_b, "recoveredbcopymarker"),
    ] {
        let path = view.join(db);
        let connection = Connection::open(&path).unwrap();
        connection
            .execute(
                "INSERT INTO session VALUES
                    ('recovered', '/work/oc', 'Recovered', 1000, 2000, NULL)",
                [],
            )
            .unwrap();
        connection
            .execute(
                "INSERT INTO session_message VALUES
                    (?1, 'recovered', 'assistant', 1, 2000, 2000, ?2)",
                rusqlite::params![
                    format!("{db}-m1"),
                    format!(
                        r#"{{"time":{{"created":2000}},"content":[{{"type":"text","text":"{text}"}}]}}"#
                    ),
                ],
            )
            .unwrap();
        drop(connection);
        set_old_mtime(&path);
        let wal = PathBuf::from(format!("{}-wal", path.display()));
        if wal.exists() {
            set_old_mtime(&wal);
        }
    }
    indexer.incremental_index().unwrap();
    assert_eq!(search(&indexer, "recoveredacopymarker", None).len(), 1);
    assert_eq!(search(&indexer, "recoveredbcopymarker", None).len(), 1);
    let baseline_after_recovery: i64 = hub
        .db()
        .query_row(
            "SELECT COUNT(*) FROM opencode_store_sessions WHERE host = 'h'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(
        baseline_after_recovery, 0,
        "inventory-free recovery invalidates the store/session baseline"
    );

    // Remove the recovered session from A; a receipt for A alone must rebuild
    // it from B's surviving copy instead of leaving A's stale content behind.
    let connection = Connection::open(view.join(db_a)).unwrap();
    connection
        .execute(
            "DELETE FROM session_message WHERE session_id = 'recovered'",
            [],
        )
        .unwrap();
    connection
        .execute("DELETE FROM session WHERE id = 'recovered'", [])
        .unwrap();
    drop(connection);
    let log = hub.path("receipts/h.jsonl");
    let line = receipt("h", db_a, &sha256(&fs::read(view.join(db_a)).unwrap()), 1);
    write(&log, &line);
    let report = indexer.index_receipts("h", &log).unwrap();
    assert!(report.stats.files_scanned >= 1);
    assert!(
        search(&indexer, "recoveredacopymarker", None).is_empty(),
        "the removed store's content must not stay in the rebuilt session"
    );
    assert_eq!(search(&indexer, "recoveredbcopymarker", None).len(), 1);
    let rebuilt_membership: i64 = hub
        .db()
        .query_row(
            "SELECT COUNT(*) FROM opencode_store_sessions
             WHERE host = 'h' AND store_path = ?1 AND session_id = 'recovered'",
            [db_b],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(rebuilt_membership, 1);
}

#[test]
fn opencode_receipt_retry_pass_rescans_every_store() {
    let hub = Hub::new();
    let view = hub.path("view/h");
    let storage = view.join("home/.local/share/opencode/storage");
    opencode_legacy_tree(&storage, "shared", "legacystorepart");
    let session_file = storage.join("session/proj1/shared.json");
    let logical = "home/.local/share/opencode/storage/session/proj1/shared.json";
    let db = view.join("home/.local/share/opencode/opencode.db");
    opencode_db_sessions(&db, &[("shared", "databasesurvivormarker")]);
    let mut indexer = hub.indexer();
    hub.configure(&indexer, &[("h", "view/h", &[])]);
    let log = hub.path("receipts/h.jsonl");
    write(
        &log,
        receipt("h", logical, &sha256(&fs::read(&session_file).unwrap()), 1),
    );

    // After the first verification the targeted legacy file is replaced by
    // a version that drops the shared session, forcing a retry pass. Its new
    // receipt extends the batch.
    let replacement = json!({
        "id": "a-only",
        "projectID": "proj1",
        "directory": "/work/oc-legacy",
        "title": "Replaced",
        "time": {"created": 3000, "updated": 4000}
    })
    .to_string();
    let (hook_file, hook_log, hook_replacement) = (session_file, log.clone(), replacement);
    let mut replaced = false;
    indexer.set_receipt_verify_hook(move |point| {
        if point == VerifyHookPoint::Verified && !replaced {
            replaced = true;
            replace(&hook_file, &hook_replacement);
            append(
                &hook_log,
                &receipt("h", logical, &sha256(hook_replacement.as_bytes()), 2),
            );
        }
    });
    let report = indexer.index_receipts("h", &log).unwrap();
    assert_eq!(report.receipts, 2);
    assert_eq!(search(&indexer, "databasesurvivormarker", None).len(), 1);
    let membership: i64 = hub
        .db()
        .query_row(
            "SELECT COUNT(*) FROM opencode_store_sessions
             WHERE host = 'h'
               AND store_path = 'home/.local/share/opencode/opencode.db'
               AND session_id = 'shared'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(membership, 1);
    assert_eq!(
        hub.cursor_offset("h"),
        Some(fs::metadata(&log).unwrap().len() as i64)
    );
}

#[test]
fn opencode_db_receipt_beside_legacy_store_does_not_target_or_scan_legacy_sessions() {
    let hub = Hub::new();
    let view = hub.path("view/h");
    let root_rel = "home/.local/share/opencode";
    let root = view.join(root_rel);
    opencode_legacy_tree(&root, "legacy-only", "legacyonlymarker");
    let db = root.join("opencode.db");
    opencode_db(&db, "db-only", "dbonlymarker");
    let mut indexer = hub.indexer();
    hub.configure(&indexer, &[("h", "view/h", &[])]);
    let stats = indexer.full_index().unwrap();
    assert_eq!(stats.conversations_inserted, 2);

    // The legacy store shares the database's directory. Mark it with a
    // sentinel membership row; targeting the database must not overwrite or
    // scan the legacy store.
    hub.db()
        .execute(
            "INSERT INTO opencode_store_sessions (host, store_path, session_id)
             VALUES ('h', ?1, 'sentinel')",
            [root_rel],
        )
        .unwrap();
    let log = hub.path("receipts/h.jsonl");
    let line = receipt(
        "h",
        "home/.local/share/opencode/opencode.db",
        &sha256(&fs::read(&db).unwrap()),
        1,
    );
    write(&log, &line);
    let report = indexer.index_receipts("h", &log).unwrap();
    assert_eq!(report.files, 1);
    assert_eq!(
        report.stats.files_scanned, 1,
        "only the database's own session is scanned"
    );
    assert_eq!(search(&indexer, "legacyonlymarker", None).len(), 1);
    assert_eq!(search(&indexer, "dbonlymarker", None).len(), 1);
    let sentinel: i64 = hub
        .db()
        .query_row(
            "SELECT COUNT(*) FROM opencode_store_sessions
             WHERE host = 'h' AND store_path = ?1 AND session_id = 'sentinel'",
            [root_rel],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(sentinel, 1);
    let legacy_membership: i64 = hub
        .db()
        .query_row(
            "SELECT COUNT(*) FROM opencode_store_sessions
             WHERE host = 'h' AND store_path = ?1 AND session_id = 'legacy-only'",
            [root_rel],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(legacy_membership, 1);
}

#[test]
fn opencode_baselines_only_track_full_or_targeted_complete_scans() {
    let hub = Hub::new();
    let view = hub.path("view/h");
    let db_a = "home/.local/share/opencode/opencode.db";
    let db_b = "home/.local/share/opencode/opencode-local.db";
    opencode_db_sessions(&view.join(db_a), &[("shared", "alphastorepart")]);
    opencode_db_sessions(&view.join(db_b), &[("shared", "betastorepart")]);
    let mut indexer = hub.indexer();
    hub.configure(&indexer, &[("h", "view/h", &[])]);
    indexer.full_index().unwrap();
    let baselines = |hub: &Hub| -> std::collections::HashSet<String> {
        let db = hub.db();
        let mut statement = db
            .prepare("SELECT store_path FROM opencode_store_baselines WHERE host = 'h'")
            .unwrap();
        statement
            .query_map([], |row| row.get(0))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap()
    };
    let expected = std::collections::HashSet::from([db_a.to_string(), db_b.to_string()]);
    assert_eq!(baselines(&hub), expected);

    // Remove B's baseline while keeping its membership. A targeted A scan
    // contributes B membership but must not establish B's baseline.
    hub.db()
        .execute(
            "DELETE FROM opencode_store_baselines
             WHERE host = 'h' AND store_path = ?1",
            [db_b],
        )
        .unwrap();
    let digest_a = sha256(&fs::read(view.join(db_a)).unwrap());
    let log = hub.path("receipts/h.jsonl");
    write(&log, receipt("h", db_a, &digest_a, 1));
    indexer.index_receipts("h", &log).unwrap();
    assert!(baselines(&hub).contains(db_a));
    assert!(
        !baselines(&hub).contains(db_b),
        "a partial sibling contribution must not seed a baseline"
    );
    let membership_b: i64 = hub
        .db()
        .query_row(
            "SELECT COUNT(*) FROM opencode_store_sessions
             WHERE host = 'h' AND store_path = ?1 AND session_id = 'shared'",
            [db_b],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(membership_b, 1);

    // Targeting B replaces its complete membership and records its baseline.
    let digest_b = sha256(&fs::read(view.join(db_b)).unwrap());
    append(&log, &receipt("h", db_b, &digest_b, 2));
    indexer.index_receipts("h", &log).unwrap();
    assert!(baselines(&hub).contains(db_b));

    // Clearing the host membership invalidates baselines too.
    indexer
        .storage()
        .clear_opencode_store_sessions("h")
        .unwrap();
    assert!(baselines(&hub).is_empty());
}

#[test]
fn opencode_retry_only_widens_when_opencode_scanned_in_earlier_pass() {
    let hub = Hub::new();
    let view = hub.path("view/h");
    let seed_db = view.join("home/.local/share/opencode/opencode.db");
    opencode_db(&seed_db, "seed", "seedonlymarker");
    let mut indexer = hub.indexer();
    hub.configure(&indexer, &[("h", "view/h", &[])]);
    indexer.full_index().unwrap();
    assert_eq!(search(&indexer, "seedonlymarker", None).len(), 1);

    let unrelated = view.join("home/unrelated.bin");
    write(&unrelated, b"first unrelated");
    let log = hub.path("receipts/h.jsonl");
    write(
        &log,
        receipt(
            "h",
            "home/unrelated.bin",
            &sha256(&fs::read(&unrelated).unwrap()),
            1,
        ),
    );

    let custom_db = view.join("home/.local/share/opencode/custom.db");
    let (hook_unrelated, hook_log, hook_db) = (unrelated.clone(), log.clone(), custom_db.clone());
    let mut ran = false;
    indexer.set_receipt_verify_hook(move |point| {
        if point != VerifyHookPoint::Verified || ran {
            return;
        }
        ran = true;
        let replacement = "second unrelated";
        replace(&hook_unrelated, replacement);
        append(
            &hook_log,
            &receipt(
                "h",
                "home/unrelated.bin",
                &sha256(replacement.as_bytes()),
                2,
            ),
        );
        opencode_db(&hook_db, "custom", "customretrymarker");
        let digest = sha256(&fs::read(&hook_db).unwrap());
        append(
            &hook_log,
            &receipt("h", "home/.local/share/opencode/custom.db", &digest, 3),
        );
    });

    // Pass 1 has no routed OpenCode receipt; an unrelated raw-file replacement
    // forces pass 2, which routes the newly arrived OpenCode receipt. Because
    // OpenCode never scanned in pass 1, pass 2 must stay a targeted scan.
    let report = indexer.index_receipts("h", &log).unwrap();
    assert_eq!(report.receipts, 3);
    assert_eq!(search(&indexer, "customretrymarker", None).len(), 1);
    assert_eq!(
        report.stats.files_scanned, 1,
        "the unrelated retry must not force a full OpenCode store rescan"
    );
    assert_eq!(report.stats.conversations_inserted, 1);
}
