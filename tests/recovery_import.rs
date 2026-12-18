//! Track R recovery and `shuvbot-legacy` imports into the hub archive (B5 slice 7).
//!
//! Every test builds its staging tree, manifest, NAS root, and hub state in a
//! temp dir and uses `FakeNasGuard`; nothing reads or writes the real archive.

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime};

use assert_cmd::Command;
use rusqlite::Connection;
use session_search::archive::{
    Layout,
    guard::FakeNasGuard,
    import_recovery::{
        ImportSummary, LegacyOptions, RecoveryOptions, import_legacy_dir, import_recovery,
    },
    ledger, receipt, reconcile,
};
use session_search::connectors::source_home::SourceHomeConfig;
use session_search::indexer::Indexer;
use session_search::search::SearchQuery;
use session_search::search::query::execute_ranked;
use sha2::{Digest, Sha256};
use tempfile::TempDir;
use walkdir::WalkDir;

const HOST: &str = "shuvdev";
const ARCHIVE: &str = "shuvdev-2026-12-06_003926";
const SENDER_HOME: &str = "/home/shuv";
const PROJECT: &str = ".claude/projects/-home-shuv-work";
const ALLOW: FakeNasGuard = FakeNasGuard { allowed: true };

fn write(path: &Path, bytes: impl AsRef<[u8]>) {
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(path, bytes).unwrap();
}

fn set_mtime(path: &Path, secs: u64) -> SystemTime {
    let time = SystemTime::UNIX_EPOCH + Duration::from_secs(secs) + Duration::from_nanos(123_456);
    fs::File::options()
        .write(true)
        .open(path)
        .unwrap()
        .set_modified(time)
        .unwrap();
    time
}

fn mtime(path: &Path) -> SystemTime {
    fs::metadata(path).unwrap().modified().unwrap()
}

fn sha256(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

fn claude(session: &str, text: &str) -> String {
    format!(
        "{{\"type\":\"user\",\"sessionId\":\"{session}\",\"cwd\":\"/home/shuv/work\",\"message\":{{\"role\":\"user\",\"content\":\"{text}\"}},\"timestamp\":\"2026-11-04T10:00:00Z\"}}\n"
    )
}

fn pi(id: &str, text: &str) -> String {
    format!(
        "{{\"type\":\"session\",\"id\":\"{id}\",\"cwd\":\"/work/pi\",\"provider\":\"anthropic\",\"modelId\":\"claude\"}}\n{{\"type\":\"message\",\"timestamp\":\"2026-01-15T10:00:00Z\",\"message\":{{\"role\":\"user\",\"content\":[{{\"type\":\"text\",\"text\":\"{text}\"}}]}}}}\n"
    )
}

/// The symlinks under a view: what the central indexer reads.
fn links(root: &Path) -> BTreeMap<PathBuf, String> {
    tree(root)
        .into_iter()
        .filter(|(_, value)| value.starts_with("link "))
        .collect()
}

/// Every path under `root` with its type, size, mtime, digest, or link target.
fn tree(root: &Path) -> BTreeMap<PathBuf, String> {
    WalkDir::new(root)
        .follow_links(false)
        .into_iter()
        .map(|entry| {
            let entry = entry.unwrap();
            let meta = entry.path().symlink_metadata().unwrap();
            let value = if meta.is_symlink() {
                format!("link {}", fs::read_link(entry.path()).unwrap().display())
            } else if meta.is_dir() {
                "dir".into()
            } else {
                format!(
                    "file {} {:?} {}",
                    meta.len(),
                    meta.modified().unwrap(),
                    sha256(&fs::read(entry.path()).unwrap())
                )
            };
            (entry.path().strip_prefix(root).unwrap().to_owned(), value)
        })
        .collect()
}

struct Hub {
    temp: TempDir,
    manifest: Vec<String>,
}

impl Hub {
    fn new() -> Self {
        Self {
            temp: TempDir::new().unwrap(),
            manifest: Vec::new(),
        }
    }

    fn path(&self, rel: &str) -> PathBuf {
        self.temp.path().join(rel)
    }

    fn layout(&self) -> Layout {
        Layout {
            nas_mount: self.path("nas"),
            nas_root: self.path("nas/sess-archive"),
            state: self.path("state"),
        }
    }

    fn staging(&self) -> PathBuf {
        self.path("recovered/staging")
    }

    fn manifest_path(&self) -> PathBuf {
        self.path("recovered/recovery.jsonl")
    }

    fn live(&self, name: &str) -> PathBuf {
        self.layout()
            .raw(HOST)
            .join(format!("home/{PROJECT}/{name}"))
    }

    fn logical(name: &str) -> String {
        format!("home/{PROJECT}/{name}")
    }

    /// Stage a recovered file the way Track R extracted it and add its line.
    fn stage(&mut self, name: &str, body: &str, secs: u64) -> PathBuf {
        let staged = self
            .staging()
            .join(ARCHIVE)
            .join(format!("home/shuv/{PROJECT}/{name}"));
        write(&staged, body);
        set_mtime(&staged, secs);
        self.record(name, &staged, body.len() as u64, &sha256(body.as_bytes()));
        staged
    }

    fn record(&mut self, name: &str, staged: &Path, size: u64, sha: &str) {
        self.raw_line(
            serde_json::json!({
                "host": HOST,
                "source": format!("borg:{ARCHIVE}"),
                "path": format!("{SENDER_HOME}/{PROJECT}/{name}"),
                "staged": staged,
                "size": size,
                "mtime": "Wed, 2026-11-04 11:43:36",
                "sha256": sha,
                "was_indexed": true,
                "recovered_at": "2026-12-15T05:05:45.387599+00:00",
            })
            .to_string(),
        );
    }

    fn raw_line(&mut self, line: String) {
        self.manifest.push(line);
        let mut text = self.manifest.join("\n");
        text.push('\n');
        write(&self.manifest_path(), text);
    }

    fn import(&self, dry_run: bool) -> ImportSummary {
        self.try_import(&ALLOW, dry_run).unwrap()
    }

    fn try_import(&self, guard: &FakeNasGuard, dry_run: bool) -> anyhow::Result<ImportSummary> {
        let manifest = self.manifest_path();
        let staging = self.staging();
        import_recovery(
            &self.layout(),
            guard,
            &RecoveryOptions {
                manifest: &manifest,
                staging_root: &staging,
                host: HOST,
                sender_home: SENDER_HOME,
                dry_run,
            },
        )
    }

    fn ledger(&self) -> Vec<(String, String, String, String, String)> {
        let db = ledger::open(&self.layout().state).unwrap();
        let mut statement = db
            .prepare(
                "SELECT logical_path, physical_rel, storage_class, source, sha256
                 FROM archive_entries ORDER BY physical_rel",
            )
            .unwrap();
        statement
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
            .unwrap()
    }
}

fn assert_nothing_written(hub: &Hub) {
    let layout = hub.layout();
    assert!(!layout.nas_root.exists(), "NAS root was created");
    assert!(!layout.state.exists(), "hub state was created");
}

fn search(indexer: &Indexer, text: &str, host: &str) -> Vec<(String, String)> {
    indexer.tantivy().reload_reader().unwrap();
    let query = SearchQuery {
        text: text.to_string(),
        host_filter: Some(host.to_string()),
        limit: 50,
        ..Default::default()
    };
    execute_ranked(&query, indexer.tantivy(), None, &[])
        .unwrap()
        .hits
        .into_iter()
        .map(|hit| (hit.host, hit.source_path))
        .collect()
}

fn configure(indexer: &Indexer, layout: &Layout, host: &str) {
    let mut home = SourceHomeConfig::new(host, layout.view(host)).unwrap();
    home.backing_roots = vec![layout.raw(host)];
    indexer.storage().set_source_homes(&[home]).unwrap();
}

#[test]
fn dry_run_classifies_exactly_and_writes_nothing() {
    let mut hub = Hub::new();
    hub.stage("new.jsonl", &claude("new", "fresh"), 1_700_000_000);
    let same = claude("same", "identical");
    hub.stage("same.jsonl", &same, 1_700_000_100);
    hub.stage("old.jsonl", &claude("old", "recovered"), 1_700_000_200);
    let staged_new = hub
        .staging()
        .join(ARCHIVE)
        .join(format!("home/shuv/{PROJECT}/new.jsonl"));
    let body = fs::read_to_string(&staged_new).unwrap();
    // The same file listed twice counts once as an import.
    hub.record(
        "new.jsonl",
        &staged_new,
        body.len() as u64,
        &sha256(body.as_bytes()),
    );
    write(&hub.live("same.jsonl"), &same);
    write(&hub.live("old.jsonl"), claude("old", "newer live bytes"));

    let before = tree(hub.temp.path());
    let summary = hub.import(true);
    assert_eq!(tree(hub.temp.path()), before, "dry run changed the tree");
    assert!(summary.dry_run && summary.nas_guard_ok);
    assert_eq!(
        (
            summary.total,
            summary.would_import,
            summary.imported,
            summary.already_present,
            summary.collisions,
            summary.errors,
        ),
        (4, 1, 0, 2, 1, 0)
    );
    assert_eq!(
        summary.collision_details[0].physical_rel,
        format!("versions/recovered-{ARCHIVE}/{}", Hub::logical("old.jsonl"))
    );

    // A dry run reports even when the NAS guard fails, and still writes nothing.
    let summary = hub
        .try_import(&FakeNasGuard { allowed: false }, true)
        .unwrap();
    assert!(!summary.nas_guard_ok);
    assert_eq!(tree(hub.temp.path()), before);
}

#[test]
fn live_import_verifies_preserves_mtime_records_everything_and_reruns_as_a_noop() {
    let mut hub = Hub::new();
    let a = claude("a", "recoveredalpha");
    let b = claude("b", "recoveredbeta");
    let staged_a = hub.stage("a.jsonl", &a, 1_700_000_000);
    hub.stage("b.jsonl", &b, 1_700_000_500);
    let layout = hub.layout();

    let summary = hub.import(false);
    assert_eq!(
        (
            summary.total,
            summary.imported,
            summary.already_present,
            summary.collisions
        ),
        (2, 2, 0, 0)
    );
    assert_eq!(fs::read_to_string(hub.live("a.jsonl")).unwrap(), a);
    assert_eq!(mtime(&hub.live("a.jsonl")), mtime(&staged_a));
    let logical_a = Hub::logical("a.jsonl");
    assert_eq!(
        hub.ledger(),
        [
            (
                logical_a.clone(),
                logical_a.clone(),
                "raw_live".into(),
                "recovery".into(),
                sha256(a.as_bytes()),
            ),
            (
                Hub::logical("b.jsonl"),
                Hub::logical("b.jsonl"),
                "raw_live".into(),
                "recovery".into(),
                sha256(b.as_bytes()),
            ),
        ]
    );
    let receipts = receipt::read(&layout.state, HOST).unwrap();
    assert_eq!(receipts.len(), 2);
    assert!(
        receipts
            .iter()
            .all(|r| r.source == "recovery" && r.storage_class == "raw_live")
    );
    assert_eq!(
        fs::read_link(layout.view(HOST).join(&logical_a)).unwrap(),
        hub.live("a.jsonl").canonicalize().unwrap()
    );
    let manifest = fs::read(hub.manifest_path()).unwrap();
    assert_eq!(
        fs::read(layout.state.join("state/recovery.jsonl")).unwrap(),
        manifest
    );
    assert_eq!(
        fs::read_to_string(layout.state.join("state/recovery.jsonl.sha256")).unwrap(),
        format!("{}  recovery.jsonl\n", sha256(&manifest))
    );
    assert!(WalkDir::new(&layout.nas_root).into_iter().all(|e| {
        !e.unwrap()
            .file_name()
            .to_string_lossy()
            .starts_with(".sess-import-")
    }));

    // A second run changes nothing, including the ledger's first-seen times.
    let db = Connection::open(layout.state.join("state/ledger.db")).unwrap();
    db.execute("UPDATE archive_entries SET first_verified_at = 1", [])
        .unwrap();
    let archive = tree(&layout.nas_root);
    let view = links(&layout.view(HOST));
    let receipt_log = fs::read(layout.state.join("receipts/shuvdev.jsonl")).unwrap();
    let summary = hub.import(false);
    assert_eq!(
        (
            summary.imported,
            summary.already_present,
            summary.collisions
        ),
        (0, 2, 0)
    );
    assert_eq!(tree(&layout.nas_root), archive);
    assert_eq!(links(&layout.view(HOST)), view);
    assert_eq!(
        fs::read(layout.state.join("receipts/shuvdev.jsonl")).unwrap(),
        receipt_log
    );
    let first: Vec<i64> = db
        .prepare("SELECT first_verified_at FROM archive_entries")
        .unwrap()
        .query_map([], |row| row.get(0))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    assert_eq!(first, [1, 1]);

    // A run that died after installing restores the ledger row, receipt and
    // view link it never wrote, without touching the archive.
    db.execute("DELETE FROM archive_entries", []).unwrap();
    fs::remove_file(layout.state.join("receipts/shuvdev.jsonl")).unwrap();
    fs::remove_file(layout.view(HOST).join(&logical_a)).unwrap();
    let summary = hub.import(false);
    assert_eq!((summary.imported, summary.already_present), (0, 2));
    assert_eq!(tree(&layout.nas_root), archive);
    assert_eq!(hub.ledger().len(), 2);
    assert_eq!(receipt::read(&layout.state, HOST).unwrap().len(), 2);
    assert_eq!(links(&layout.view(HOST)), view);

    // The receiver's reconciler agrees nothing is missing.
    assert_eq!(reconcile::run(&layout, &ALLOW, HOST).unwrap(), 0);
}

#[test]
fn a_live_collision_is_versioned_without_clobbering_or_a_live_receipt() {
    let mut hub = Hub::new();
    let recovered = claude("c", "olderrecovered");
    let staged = hub.stage("c.jsonl", &recovered, 1_700_000_000);
    let live_bytes = claude("c", "newer live content");
    let live = hub.live("c.jsonl");
    write(&live, &live_bytes);
    let live_mtime = set_mtime(&live, 1_800_000_000);
    let layout = hub.layout();

    let summary = hub.import(false);
    assert_eq!((summary.imported, summary.collisions), (0, 1));
    assert_eq!(fs::read_to_string(&live).unwrap(), live_bytes);
    assert_eq!(mtime(&live), live_mtime);
    let physical = format!("versions/recovered-{ARCHIVE}/{}", Hub::logical("c.jsonl"));
    let version = layout.raw(HOST).join(&physical);
    assert_eq!(fs::read_to_string(&version).unwrap(), recovered);
    assert_eq!(mtime(&version), mtime(&staged));
    assert_eq!(
        summary.collision_details[0].live_sha256,
        sha256(live_bytes.as_bytes())
    );
    assert_eq!(
        hub.ledger(),
        [(
            Hub::logical("c.jsonl"),
            physical.clone(),
            "raw_versioned".into(),
            "recovery".into(),
            sha256(recovered.as_bytes()),
        )]
    );
    assert!(receipt::read(&layout.state, HOST).unwrap().is_empty());
    assert!(
        fs::symlink_metadata(layout.view(HOST).join(Hub::logical("c.jsonl"))).is_err(),
        "a versioned copy must not be published as live"
    );

    let summary = hub.import(false);
    assert_eq!(
        (
            summary.imported,
            summary.collisions,
            summary.already_present
        ),
        (0, 0, 1)
    );

    // The reconciler accepts recovered versions and only receipts the live file.
    assert_eq!(reconcile::run(&layout, &ALLOW, HOST).unwrap(), 1);
    let receipts = receipt::read(&layout.state, HOST).unwrap();
    assert_eq!(receipts.len(), 1);
    assert_eq!(receipts[0].storage_class, "raw_live");
    assert_eq!(receipts[0].sha256, sha256(live_bytes.as_bytes()));
}

#[test]
fn tampered_or_escaping_records_fail_the_batch_closed() {
    type Tamper = fn(&mut Hub);
    let cases: [(&str, Tamper); 11] = [
        ("tampered sha256", |hub| {
            let body = claude("x", "tampered");
            let staged = hub.stage("x.jsonl", &body, 1);
            hub.manifest.pop();
            hub.record("x.jsonl", &staged, body.len() as u64, &sha256(b"other"));
        }),
        ("size mismatch", |hub| {
            let body = claude("x", "size");
            let staged = hub.stage("x.jsonl", &body, 1);
            hub.manifest.pop();
            hub.record("x.jsonl", &staged, 1, &sha256(body.as_bytes()));
        }),
        ("staged outside the staging root", |hub| {
            let body = claude("x", "outside");
            let outside = hub.path("outside/x.jsonl");
            write(&outside, &body);
            hub.record(
                "x.jsonl",
                &outside,
                body.len() as u64,
                &sha256(body.as_bytes()),
            );
        }),
        ("staged through ..", |hub| {
            let body = claude("x", "dotdot");
            write(&hub.path("recovered/outside.jsonl"), &body);
            let sneaky = hub.staging().join("../outside.jsonl");
            hub.record(
                "x.jsonl",
                &sneaky,
                body.len() as u64,
                &sha256(body.as_bytes()),
            );
        }),
        ("staged symlink", |hub| {
            let body = claude("x", "link");
            let outside = hub.path("outside/x.jsonl");
            write(&outside, &body);
            let link = hub.staging().join(ARCHIVE).join("link.jsonl");
            std::os::unix::fs::symlink(&outside, &link).unwrap();
            hub.record(
                "x.jsonl",
                &link,
                body.len() as u64,
                &sha256(body.as_bytes()),
            );
        }),
        ("path outside the sender home", |hub| {
            hub.stage("x.jsonl", &claude("x", "foreign"), 1);
            let line = hub
                .manifest
                .pop()
                .unwrap()
                .replace("\"path\":\"/home/shuv/", "\"path\":\"/home/other/");
            hub.raw_line(line);
        }),
        ("path with ..", |hub| {
            hub.stage("x.jsonl", &claude("x", "parent"), 1);
            let line = hub
                .manifest
                .pop()
                .unwrap()
                .replace("\"path\":\"/home/shuv/", "\"path\":\"/home/shuv/../");
            hub.raw_line(line);
        }),
        ("unknown field", |hub| {
            hub.stage("x.jsonl", &claude("x", "extra"), 1);
            let line = hub.manifest.pop().unwrap().replacen('{', "{\"evil\":1,", 1);
            hub.raw_line(line);
        }),
        ("malformed line", |hub| hub.raw_line("{\"host\":".into())),
        ("non-object line", |hub| {
            hub.raw_line(format!("[\"{HOST}\",\"borg:{ARCHIVE}\"]"));
        }),
        ("archive ancestor is a file", |hub| {
            hub.stage("x.jsonl", &claude("x", "ancestor"), 1);
            let ancestor = hub.layout().raw(HOST).join("home/.claude");
            write(&ancestor, "not a directory");
        }),
    ];
    for (name, tamper) in cases {
        let mut hub = Hub::new();
        hub.stage("good.jsonl", &claude("good", "fine"), 1);
        tamper(&mut hub);
        let summary = hub.import(false);
        // The file ancestor also blocks the good record beneath it.
        let expected = if name == "archive ancestor is a file" {
            2
        } else {
            1
        };
        assert_eq!(
            summary.errors, expected,
            "{name}: {:?}",
            summary.error_details
        );
        assert_eq!(summary.imported, 0, "{name}");
        if name == "archive ancestor is a file" {
            assert!(
                !hub.layout().state.exists(),
                "{name}: hub state was created"
            );
            assert_eq!(fs::read_dir(hub.layout().raw(HOST)).unwrap().count(), 1);
        } else {
            assert_nothing_written(&hub);
        }
    }

    // A real run fails closed when the NAS guard rejects.
    let mut hub = Hub::new();
    hub.stage("good.jsonl", &claude("good", "fine"), 1);
    assert!(
        hub.try_import(&FakeNasGuard { allowed: false }, false)
            .is_err()
    );
    assert_nothing_written(&hub);
}

#[test]
fn the_binary_reports_a_dry_run_and_refuses_a_real_run_without_the_nas() {
    let mut hub = Hub::new();
    hub.stage("a.jsonl", &claude("a", "cli"), 1);
    let layout = hub.layout();
    let run = |extra: &[&str]| {
        let mut cmd = Command::cargo_bin("sess-archive-receive").unwrap();
        cmd.env_remove("SSH_CONNECTION")
            .env_remove("SSH_CLIENT")
            .env("SESS_ARCHIVE_NAS_MOUNT", &layout.nas_mount)
            .env("SESS_ARCHIVE_NAS_ROOT", &layout.nas_root)
            .env("SESS_ARCHIVE_STATE_DIR", &layout.state)
            .arg("import-recovery")
            .arg("--manifest")
            .arg(hub.manifest_path())
            .arg("--staging-root")
            .arg(hub.staging())
            .args(["--host", HOST, "--sender-home", SENDER_HOME])
            .args(extra);
        cmd.output().unwrap()
    };
    let out = run(&["--dry-run", "--json"]);
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let report: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(report["would_import"], 1);
    assert_eq!(report["nas_guard_ok"], false);
    assert_nothing_written(&hub);

    // The temp dir is not the NFS archive, so the real guard refuses.
    assert!(!run(&[]).status.success());
    assert_nothing_written(&hub);
    // Unknown flags are refused.
    assert!(!run(&["--overwrite"]).status.success());
}

#[test]
fn the_binary_refuses_imports_under_ssh() {
    let mut hub = Hub::new();
    hub.stage("a.jsonl", &claude("a", "ssh"), 1);
    let layout = hub.layout();
    let legacy = hub.path("legacy");
    write(&legacy.join("s.jsonl"), pi("s", "ssh"));
    let manifest = hub.manifest_path();
    let staging = hub.staging();
    let invocations: [Vec<&std::ffi::OsStr>; 2] = [
        vec![
            "import-recovery".as_ref(),
            "--manifest".as_ref(),
            manifest.as_os_str(),
            "--staging-root".as_ref(),
            staging.as_os_str(),
            "--host".as_ref(),
            HOST.as_ref(),
            "--sender-home".as_ref(),
            SENDER_HOME.as_ref(),
        ],
        vec![
            "import-legacy-dir".as_ref(),
            "--host".as_ref(),
            "shuvbot-legacy".as_ref(),
            "--source-dir".as_ref(),
            legacy.as_os_str(),
            "--logical-prefix".as_ref(),
            "home/.clawdbot/agents/main/sessions".as_ref(),
            "--agent".as_ref(),
            "pi_agent".as_ref(),
        ],
    ];
    for args in invocations {
        let out = Command::cargo_bin("sess-archive-receive")
            .unwrap()
            .env("SSH_CONNECTION", "10.0.0.1 2222 10.0.0.2 22")
            .env("SESS_ARCHIVE_NAS_MOUNT", &layout.nas_mount)
            .env("SESS_ARCHIVE_NAS_ROOT", &layout.nas_root)
            .env("SESS_ARCHIVE_STATE_DIR", &layout.state)
            .args(&args)
            .arg("--dry-run")
            .output()
            .unwrap();
        assert_eq!(out.status.code(), Some(126), "{:?}", args[0]);
        assert!(String::from_utf8_lossy(&out.stderr).contains("rejected under SSH"));
        assert_nothing_written(&hub);
    }
}

#[test]
fn recovered_transcripts_index_under_their_host() {
    let mut hub = Hub::new();
    hub.stage(
        "e2e.jsonl",
        &claude("e2e", "trackrsearchmarker"),
        1_700_000_000,
    );
    hub.import(false);
    let layout = hub.layout();

    let mut indexer = Indexer::new(&hub.path("index"), false).unwrap();
    configure(&indexer, &layout, HOST);
    let report = indexer
        .index_receipts(HOST, &layout.state.join("receipts/shuvdev.jsonl"))
        .unwrap();
    assert_eq!((report.receipts, report.files), (1, 1));
    let hits = search(&indexer, "trackrsearchmarker", HOST);
    assert_eq!(hits, [(HOST.into(), Hub::logical("e2e.jsonl"))]);
    assert!(search(&indexer, "trackrsearchmarker", "other").is_empty());
}

#[test]
fn legacy_import_copies_only_session_files_and_registers_the_root() {
    let hub = Hub::new();
    let host = "shuvbot-legacy";
    let prefix = "home/.clawdbot/agents/main/sessions";
    let source = hub.path("backups/shuvbot/.clawdbot/agents/main/sessions");
    let id = "0f8fad5b-d9cb-469f-a165-70867728950e";
    let session = source.join(format!("{id}.jsonl"));
    write(&session, pi(id, "clawdbotlegacymarker"));
    set_mtime(&session, 1_650_000_000);
    write(&source.join("oauth.json"), "{\"token\":\"secret\"}");
    write(&source.join("telegram-123.jsonl"), "{}\n");
    write(&source.join(".env"), "KEY=secret\n");
    write(&source.join("api_key.jsonl"), "{}\n");
    write(&source.join("private_key.jsonl"), "{}\n");
    write(&source.join("nested/inner.jsonl"), "{}\n");
    write(
        &hub.path("backups/shuvbot/.clawdbot/credentials.jsonl"),
        "{}\n",
    );
    std::os::unix::fs::symlink(
        hub.path("backups/shuvbot/.clawdbot/credentials.jsonl"),
        source.join("linked.jsonl"),
    )
    .unwrap();
    let layout = hub.layout();
    let import = |dry_run| {
        import_legacy_dir(
            &layout,
            &ALLOW,
            &LegacyOptions {
                host,
                source_dir: &source,
                logical_prefix: prefix,
                agent: "pi_agent",
                sender_home: Some("/Users/shuvbot"),
                dry_run,
            },
        )
        .unwrap()
    };

    let source_before = tree(&hub.path("backups"));
    let summary = import(true);
    assert_eq!(
        (
            summary.total,
            summary.would_import,
            summary.skipped,
            summary.errors
        ),
        (1, 1, 7, 0)
    );
    assert_nothing_written(&hub);

    let summary = import(false);
    assert_eq!((summary.imported, summary.skipped), (1, 7));
    assert_eq!(tree(&hub.path("backups")), source_before);
    let logical = format!("{prefix}/{id}.jsonl");
    let archived = layout.raw(host).join(&logical);
    assert_eq!(fs::read(&archived).unwrap(), fs::read(&session).unwrap());
    assert_eq!(mtime(&archived), mtime(&session));
    let names: Vec<String> = [layout.nas_root.clone(), layout.view(host)]
        .iter()
        .flat_map(|root| WalkDir::new(root).into_iter())
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    for secret in [
        "oauth.json",
        "telegram-123.jsonl",
        ".env",
        "linked.jsonl",
        "inner.jsonl",
        "credentials.jsonl",
        "api_key.jsonl",
        "private_key.jsonl",
    ] {
        assert!(!names.iter().any(|n| n == secret), "{secret} was imported");
    }
    let receipts = receipt::read(&layout.state, host).unwrap();
    assert_eq!(receipts.len(), 1);
    assert_eq!(receipts[0].source, "legacy_import");
    let roots: serde_json::Value =
        serde_json::from_slice(&fs::read(layout.raw(host).join(".sess-meta/roots.json")).unwrap())
            .unwrap();
    assert_eq!(
        roots,
        serde_json::json!({
            "schema": "sess-roots.v1",
            "host": host,
            "sender_home": "/Users/shuvbot",
            "extra_roots": [{
                "id": "clawdbot-agents-main-sessions",
                "agent": "pi_agent",
                "origin": "legacy_import",
                "sender_path": "/Users/shuvbot/.clawdbot/agents/main/sessions",
                "view_rel": prefix,
            }],
        })
    );
    assert_eq!(
        fs::read(layout.view(host).join(".sess-meta/roots.json")).unwrap(),
        fs::read(layout.raw(host).join(".sess-meta/roots.json")).unwrap()
    );

    let rerun = import(false);
    assert_eq!((rerun.imported, rerun.already_present), (0, 1));
    assert_eq!(receipt::read(&layout.state, host).unwrap().len(), 1);

    let mut indexer = Indexer::new(&hub.path("index"), false).unwrap();
    configure(&indexer, &layout, host);
    indexer
        .index_receipts(host, &layout.state.join(format!("receipts/{host}.jsonl")))
        .unwrap();
    assert_eq!(
        search(&indexer, "clawdbotlegacymarker", host),
        [(host.into(), logical.clone())]
    );
    let db = Connection::open(hub.path("index/sess.db")).unwrap();
    let row: (String, String, String) = db
        .query_row(
            "SELECT host, agent, record_kind FROM conversations",
            [],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .unwrap();
    assert_eq!(row, (host.into(), "pi_agent".into(), "automation".into()));
}

#[test]
fn a_legacy_file_differing_from_the_archive_is_never_overwritten() {
    let hub = Hub::new();
    let host = "shuvbot-legacy";
    let prefix = "home/.clawdbot/agents/main/sessions";
    let source = hub.path("legacy");
    write(&source.join("s.jsonl"), pi("s", "legacy"));
    let layout = hub.layout();
    let archived = layout.raw(host).join(format!("{prefix}/s.jsonl"));
    write(&archived, pi("s", "already archived and different"));
    let before = tree(hub.temp.path());
    let summary = import_legacy_dir(
        &layout,
        &ALLOW,
        &LegacyOptions {
            host,
            source_dir: &source,
            logical_prefix: prefix,
            agent: "pi_agent",
            sender_home: None,
            dry_run: false,
        },
    )
    .unwrap();
    assert_eq!((summary.errors, summary.imported), (1, 0));
    assert_eq!(tree(hub.temp.path()), before);
}

fn legacy_options<'a>(source: &'a Path, dry_run: bool) -> LegacyOptions<'a> {
    LegacyOptions {
        host: "shuvbot-legacy",
        source_dir: source,
        logical_prefix: "home/.clawdbot/agents/main/sessions",
        agent: "pi_agent",
        sender_home: Some("/Users/new"),
        dry_run,
    }
}

#[test]
fn legacy_roots_are_published_before_any_receipt() {
    let hub = Hub::new();
    let source = hub.path("legacy");
    write(&source.join("s.jsonl"), pi("s", "ordered"));
    let layout = hub.layout();
    // A receipt log that cannot be written stops the import at its first receipt.
    fs::create_dir_all(layout.state.join("receipts/shuvbot-legacy.jsonl")).unwrap();
    assert!(import_legacy_dir(&layout, &ALLOW, &legacy_options(&source, false)).is_err());
    for root in [layout.raw("shuvbot-legacy"), layout.view("shuvbot-legacy")] {
        let roots: serde_json::Value =
            serde_json::from_slice(&fs::read(root.join(".sess-meta/roots.json")).unwrap()).unwrap();
        assert_eq!(
            roots["extra_roots"][0]["view_rel"],
            "home/.clawdbot/agents/main/sessions"
        );
    }
    assert!(
        layout
            .state
            .join("receipts/shuvbot-legacy.jsonl")
            .read_dir()
            .unwrap()
            .next()
            .is_none()
    );
}

#[test]
fn legacy_roots_merge_keeps_existing_roots_and_sender_home() {
    let hub = Hub::new();
    let source = hub.path("legacy");
    write(&source.join("s.jsonl"), pi("s", "merge"));
    let layout = hub.layout();
    let existing = serde_json::json!({
        "id": "work",
        "agent": "claude_code",
        "origin": "manual",
        "sender_path": "/srv/claude/projects",
        "view_rel": "ext/work/projects",
    });
    write(
        &layout.raw("shuvbot-legacy").join(".sess-meta/roots.json"),
        serde_json::json!({
            "schema": "sess-roots.v1",
            "host": "shuvbot-legacy",
            "sender_home": "/Users/old",
            "extra_roots": [existing.clone()],
        })
        .to_string(),
    );
    import_legacy_dir(&layout, &ALLOW, &legacy_options(&source, false)).unwrap();
    let roots: serde_json::Value = serde_json::from_slice(
        &fs::read(layout.raw("shuvbot-legacy").join(".sess-meta/roots.json")).unwrap(),
    )
    .unwrap();
    assert_eq!(roots["sender_home"], "/Users/old");
    let extra = roots["extra_roots"].as_array().unwrap();
    assert_eq!(extra.len(), 2);
    assert_eq!(extra[0], existing);
    assert_eq!(extra[1]["view_rel"], "home/.clawdbot/agents/main/sessions");
}

/// Passes its first `passes` checks, then rejects.
struct FlakyGuard {
    passes: std::cell::Cell<usize>,
}
impl session_search::archive::guard::NasGuard for FlakyGuard {
    fn check(&self) -> anyhow::Result<()> {
        let left = self.passes.get();
        anyhow::ensure!(left > 0, "NAS guard rejected");
        self.passes.set(left - 1);
        Ok(())
    }
}

#[test]
fn the_nas_is_rechecked_under_the_lock_before_anything_is_created() {
    let mut hub = Hub::new();
    hub.stage("a.jsonl", &claude("a", "recheck"), 1);
    let layout = hub.layout();
    let manifest = hub.manifest_path();
    let staging = hub.staging();
    let guard = FlakyGuard {
        passes: std::cell::Cell::new(1),
    };
    let result = import_recovery(
        &layout,
        &guard,
        &RecoveryOptions {
            manifest: &manifest,
            staging_root: &staging,
            host: HOST,
            sender_home: SENDER_HOME,
            dry_run: false,
        },
    );
    assert!(result.is_err());
    assert!(!layout.nas_root.exists());
    assert!(!layout.state.join("state").exists());
    assert!(!layout.state.join("receipts").exists());

    let source = hub.path("legacy");
    write(&source.join("s.jsonl"), pi("s", "recheck"));
    let guard = FlakyGuard {
        passes: std::cell::Cell::new(1),
    };
    assert!(import_legacy_dir(&layout, &guard, &legacy_options(&source, false)).is_err());
    assert!(!layout.nas_root.exists());
    assert!(!layout.state.join("state").exists());
}
