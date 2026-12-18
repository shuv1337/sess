use session_search::archive::{
    Layout, guard::FakeNasGuard, ledger, receipt, receive, reconcile, ssh_cmd, valid_host,
    valid_rel,
};
use std::fs;
use tempfile::TempDir;

fn layout(t: &TempDir) -> Layout {
    Layout {
        nas_mount: t.path().into(),
        nas_root: t.path().join("sess-archive"),
        state: t.path().join("state-local"),
    }
}
#[test]
fn adversarial_command_matrix() {
    let rejects = [
        "sh -c id",
        "rsync --server --sender -rt . .",
        "rsync --server --delete -rt . .",
        "rsync --server --append -rt . .",
        "rsync --server -lrt . .",
        "rsync --server -rt --backup-dir=../../x . .",
        "rsync --server -rt --log-file=/tmp/x . .",
        "rsync --server -rt . ../../etc",
        "rsync --server -rt . /tmp/x",
        "rsync --server -rt . home/../x",
        "rsync --server -rt . .;touch /tmp/x",
        "rsync --server -rt . $(id)",
        "rsync --server - . .",
        "rsync --server -rpt . .",
        "rsync --server -rt --backup-dir=versions/20261217T000000Z --backup-dir=versions/20261217T000001Z . .",
        "sqlite3_rsync --origin home/x.db",
        "sqlite3_rsync --replica --ssh evil home/x.db",
        "sqlite3_rsync --replica home/../x.db",
        "sqlite3_rsync --replica /tmp/x.db",
        "sqlite3_rsync --replica home/a.db home/b.db",
        "sqlite3_rsync --replica -p 22 home/a.db",
        "PATH=/tmp sqlite3_rsync --replica a.db home/a.db",
        "VAR=x sqlite3_rsync --replica a.db home/a.db",
    ];
    for cmd in rejects {
        assert!(ssh_cmd::parse(cmd).is_err(), "accepted {cmd}");
    }
    for cmd in [
        "rsync --server -btrcRe.iLsfxCIvu --backup-dir versions/20261217T000000Z . .",
        "sqlite3_rsync --replica --protocol 2 --wal-only home/x.db",
        "PATH=$HOME/bin:/usr/local/bin:/opt/homebrew/bin:/opt/local/bin:$PATH sqlite3_rsync --replica a.db home/x.db",
    ] {
        assert!(ssh_cmd::parse(cmd).is_ok(), "rejected {cmd}");
    }
    for host in ["../x", "Foo", "-foo", "a/b", ""] {
        assert!(!valid_host(host));
    }
    assert!(valid_host("shuvdev_2"));
    assert!(valid_rel("ext/root_1/a.db"));
    assert!(!valid_rel("home/../x"));
}
#[test]
fn failed_guard_writes_nothing() {
    let t = TempDir::new().unwrap();
    let l = layout(&t);
    assert!(
        receive::dispatch(
            &l,
            &FakeNasGuard { allowed: false },
            "host",
            "rsync --server -rt . ."
        )
        .is_err()
    );
    assert!(!l.nas_root.exists());
    assert!(!l.state.exists());
}
#[test]
fn ledger_age_and_reconcile() {
    let t = TempDir::new().unwrap();
    let l = layout(&t);
    let p = l.raw("host").join("home/a.jsonl");
    fs::create_dir_all(p.parent().unwrap()).unwrap();
    fs::write(&p, b"first").unwrap();
    let first = reconcile::record(&l, "host", "home/a.jsonl", false, "rsync").unwrap();
    reconcile::publish(&l, &first).unwrap();
    let db = ledger::open(&l.state).unwrap();
    db.execute(
        "UPDATE archive_entries SET first_verified_at=1 WHERE host='host'",
        [],
    )
    .unwrap();
    reconcile::publish(&l, &first).unwrap();
    let age: i64 = db
        .query_row(
            "SELECT first_verified_at FROM archive_entries WHERE host='host'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(age, 1);
    fs::write(&p, b"second").unwrap();
    let version = l.raw("host").join("versions/20261217T000000Z/home/a.jsonl");
    fs::create_dir_all(version.parent().unwrap()).unwrap();
    fs::write(&version, b"first").unwrap();
    let live = reconcile::record(&l, "host", "home/a.jsonl", false, "rsync").unwrap();
    let old = reconcile::record(
        &l,
        "host",
        "versions/20261217T000000Z/home/a.jsonl",
        false,
        "rsync",
    )
    .unwrap();
    reconcile::publish(&l, &old).unwrap();
    reconcile::publish(&l, &live).unwrap();
    assert_ne!(live.sha256, old.sha256);
    assert_eq!(
        db.query_row(
            "SELECT count(*) FROM archive_entries WHERE host='host'",
            [],
            |r| r.get::<_, i64>(0)
        )
        .unwrap(),
        2
    );
    let version_age: i64 = db
        .query_row(
            "SELECT first_verified_at FROM archive_entries WHERE storage_class='raw_versioned'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(version_age, 1);
    assert_eq!(
        fs::read_link(l.view("host").join("home/a.jsonl")).unwrap(),
        p
    );
    db.execute("DELETE FROM archive_entries", []).unwrap();
    fs::remove_file(l.state.join("receipts/host.jsonl")).unwrap();
    assert_eq!(
        reconcile::run(&l, &FakeNasGuard { allowed: true }, "host").unwrap(),
        1
    );
    assert_eq!(
        reconcile::run(&l, &FakeNasGuard { allowed: true }, "host").unwrap(),
        0
    );
    assert_eq!(receipt::read(&l.state, "host").unwrap().len(), 1);
}
#[test]
fn nofollow_rejects_symlink() {
    let t = TempDir::new().unwrap();
    let l = layout(&t);
    let root = l.raw("host");
    fs::create_dir_all(root.join("home")).unwrap();
    fs::write(t.path().join("secret"), b"secret").unwrap();
    std::os::unix::fs::symlink(t.path().join("secret"), root.join("home/x")).unwrap();
    assert!(reconcile::record(&l, "host", "home/x", false, "rsync").is_err());
}
#[test]
fn real_rsync_receiver_roundtrip() {
    if !std::path::Path::new("/usr/bin/rsync").exists() {
        return;
    }
    let t = TempDir::new().unwrap();
    let l = layout(&t);
    fs::create_dir_all(&l.nas_root).unwrap();
    fs::write(l.nas_root.join(".archive-marker"), b"test marker\n").unwrap();
    let mount = std::process::Command::new("/usr/bin/findmnt")
        .args([
            "--noheadings",
            "--raw",
            "--first-only",
            "-o",
            "SOURCE,FSTYPE",
            "--target",
        ])
        .arg(t.path())
        .output()
        .unwrap();
    let mount = String::from_utf8(mount.stdout).unwrap();
    let fields: Vec<_> = mount.split_whitespace().collect();
    assert_eq!(fields.len(), 2);
    let src = t.path().join("src");
    fs::create_dir_all(src.join("home")).unwrap();
    fs::write(src.join("home/a.jsonl"), b"first").unwrap();
    fs::create_dir_all(src.join(".sess-meta")).unwrap();
    fs::write(
        src.join(".sess-meta/roots.json"),
        br#"{"schema":"sess-roots.v1","host":"host","sender_home":"/first","extra_roots":[]}"#,
    )
    .unwrap();
    let bin = env!("CARGO_BIN_EXE_sess-archive-receive");
    let push = || {
        let mut cmd = std::process::Command::new("/usr/bin/rsync");
        cmd.args([
            "-rtcb",
            "--checksum",
            "--no-links",
            "--files-from=-",
            "--from0",
            "--backup-dir=versions/20261217T000000Z",
            "-e",
        ])
        .arg(format!("{bin} --local-rsh host"))
        .arg(format!("{}/", src.display()))
        .arg("dummy:.")
        .env("SESS_ARCHIVE_NAS_MOUNT", t.path())
        .env("SESS_ARCHIVE_STATE_DIR", &l.state)
        .env("SESS_ARCHIVE_EXPECTED_SOURCE", fields[0])
        .env("SESS_ARCHIVE_EXPECTED_FSTYPE", fields[1])
        .env("SESS_ARCHIVE_EXPECTED_MARKER", "test marker")
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::piped());
        let mut child = cmd.spawn().unwrap();
        std::io::Write::write_all(
            child.stdin.as_mut().unwrap(),
            b"home/a.jsonl\0.sess-meta/roots.json\0",
        )
        .unwrap();
        drop(child.stdin.take());
        let out = child.wait_with_output().unwrap();
        assert!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
    };
    push();
    let receipts = receipt::read(&l.state, "host").unwrap();
    assert_eq!(receipts.len(), 1, "{receipts:?}");
    assert_eq!(receipts[0].logical_path, "home/a.jsonl");
    fs::write(src.join("home/a.jsonl"), b"second").unwrap();
    fs::write(
        src.join(".sess-meta/roots.json"),
        br#"{"schema":"sess-roots.v1","host":"host","sender_home":"/second","extra_roots":[]}"#,
    )
    .unwrap();
    push();
    reconcile::run(&l, &FakeNasGuard { allowed: true }, "host").unwrap();
    let roots: serde_json::Value =
        serde_json::from_slice(&fs::read(l.view("host").join(".sess-meta/roots.json")).unwrap())
            .unwrap();
    assert_eq!(roots["sender_home"], "/second");
    let receipts = receipt::read(&l.state, "host").unwrap();
    assert!(
        receipts.iter().all(|r| r.storage_class != "raw_versioned"),
        "{receipts:?}"
    );
    let ledger = ledger::open(&l.state).unwrap();
    let versions: i64 = ledger
        .query_row(
            "SELECT count(*) FROM archive_entries WHERE storage_class='raw_versioned'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(versions, 1);
    assert_eq!(
        fs::read(l.raw("host").join("home/a.jsonl")).unwrap(),
        b"second"
    );
}
#[test]
fn real_sqlite_replica_roundtrip() {
    if !std::path::Path::new("/usr/bin/sqlite3_rsync").exists() {
        return;
    }
    let t = TempDir::new().unwrap();
    let l = layout(&t);
    fs::create_dir_all(&l.nas_root).unwrap();
    fs::write(l.nas_root.join(".archive-marker"), b"test marker\n").unwrap();
    let mount = std::process::Command::new("/usr/bin/findmnt")
        .args([
            "--noheadings",
            "--raw",
            "--first-only",
            "-o",
            "SOURCE,FSTYPE",
            "--target",
        ])
        .arg(t.path())
        .output()
        .unwrap();
    let mount = String::from_utf8(mount.stdout).unwrap();
    let fields: Vec<_> = mount.split_whitespace().collect();
    assert_eq!(fields.len(), 2);
    let source = t.path().join("live.db");
    let db = rusqlite::Connection::open(&source).unwrap();
    db.execute_batch(
        "PRAGMA journal_mode=WAL; CREATE TABLE t(x TEXT); INSERT INTO t VALUES('live');",
    )
    .unwrap();
    let bin = env!("CARGO_BIN_EXE_sess-archive-receive");
    let ssh = t.path().join("sqlite-rsh");
    fs::write(
        &ssh,
        format!("#!/bin/sh\nexec {bin} --local-rsh host \"$@\"\n"),
    )
    .unwrap();
    use std::os::unix::fs::PermissionsExt;
    fs::set_permissions(&ssh, fs::Permissions::from_mode(0o700)).unwrap();
    let out = std::process::Command::new("/usr/bin/sqlite3_rsync")
        .arg(&source)
        .arg("dummy:home/live.db")
        .arg("--ssh")
        .arg(&ssh)
        .env("SESS_ARCHIVE_NAS_MOUNT", t.path())
        .env("SESS_ARCHIVE_STATE_DIR", &l.state)
        .env("SESS_ARCHIVE_EXPECTED_SOURCE", fields[0])
        .env("SESS_ARCHIVE_EXPECTED_FSTYPE", fields[1])
        .env("SESS_ARCHIVE_EXPECTED_MARKER", "test marker")
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let replica = rusqlite::Connection::open(l.replica("host").join("home/live.db")).unwrap();
    assert_eq!(
        replica
            .query_row("PRAGMA integrity_check", [], |r| r.get::<_, String>(0))
            .unwrap(),
        "ok"
    );
    assert_eq!(
        replica
            .query_row("SELECT x FROM t", [], |r| r.get::<_, String>(0))
            .unwrap(),
        "live"
    );
    assert!(
        receipt::read(&l.state, "host")
            .unwrap()
            .iter()
            .any(|r| r.storage_class == "sqlite_replica")
    );
}
#[test]
fn findmnt_guard_failure_matrix() {
    use session_search::archive::guard::{FindmntNasGuard, NasGuard};
    let t = TempDir::new().unwrap();
    let l = layout(&t);
    fs::create_dir_all(&l.nas_root).unwrap();
    let mount = std::process::Command::new("/usr/bin/findmnt")
        .args([
            "--noheadings",
            "--raw",
            "--first-only",
            "-o",
            "SOURCE,FSTYPE",
            "--target",
        ])
        .arg(t.path())
        .output()
        .unwrap();
    let mount = String::from_utf8(mount.stdout).unwrap();
    let fields: Vec<_> = mount.split_whitespace().collect();
    assert_eq!(fields.len(), 2);
    let mut g = FindmntNasGuard::new(t.path(), &l.nas_root);
    g.source = fields[0].into();
    g.fstype = fields[1].into();
    g.marker = "expected".into();
    assert!(g.check().is_err()); // absent marker
    fs::write(l.nas_root.join(".archive-marker"), b"wrong").unwrap();
    assert!(g.check().is_err());
    fs::remove_file(l.nas_root.join(".archive-marker")).unwrap();
    fs::write(t.path().join("outside"), b"expected").unwrap();
    std::os::unix::fs::symlink(t.path().join("outside"), l.nas_root.join(".archive-marker"))
        .unwrap();
    assert!(g.check().is_err());
    fs::remove_file(l.nas_root.join(".archive-marker")).unwrap();
    fs::write(l.nas_root.join(".archive-marker"), b"expected\n").unwrap();
    assert!(g.check().is_ok());
    g.source = "wrong".into();
    assert!(g.check().is_err());
    g.source = fields[0].into();
    g.fstype = "wrong".into();
    assert!(g.check().is_err());
    assert!(!l.state.exists());
    assert!(!l.raw("host").exists());
}
#[test]
fn rejected_command_exits_126_before_guard_or_writes() {
    let t = TempDir::new().unwrap();
    let l = layout(&t);
    let bin = env!("CARGO_BIN_EXE_sess-archive-receive");
    let out = std::process::Command::new(bin)
        .args(["receive", "host"])
        .env("SSH_ORIGINAL_COMMAND", "rsync --server --delete -rt . .")
        .env("SESS_ARCHIVE_NAS_MOUNT", t.path())
        .env("SESS_ARCHIVE_STATE_DIR", &l.state)
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(126));
    assert!(!l.state.exists());
    assert!(!l.nas_root.exists());
}

#[test]
fn local_mode_rejects_ssh_context_and_bad_assignment() {
    let t = TempDir::new().unwrap();
    let l = layout(&t);
    let bin = env!("CARGO_BIN_EXE_sess-archive-receive");
    let out = std::process::Command::new(bin)
        .args([
            "--local-rsh",
            "host",
            "dummy",
            "rsync",
            "--server",
            "-rt",
            ".",
            ".",
        ])
        .env("SSH_CONNECTION", "fake")
        .env("SESS_ARCHIVE_NAS_MOUNT", t.path())
        .env("SESS_ARCHIVE_STATE_DIR", &l.state)
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(126));
    let out = std::process::Command::new(bin)
        .args(["receive", "host"])
        .env(
            "SSH_ORIGINAL_COMMAND",
            "PATH=/tmp sqlite3_rsync --replica a.db home/a.db",
        )
        .env("SESS_ARCHIVE_NAS_MOUNT", t.path())
        .env("SESS_ARCHIVE_STATE_DIR", &l.state)
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(126));
    assert!(!l.state.exists());
}
#[test]
fn hostile_versions_filelist_never_reaches_raw() {
    if !std::path::Path::new("/usr/bin/rsync").exists() {
        return;
    }
    let t = TempDir::new().unwrap();
    let l = layout(&t);
    fs::create_dir_all(&l.nas_root).unwrap();
    fs::write(l.nas_root.join(".archive-marker"), b"test marker\n").unwrap();
    let out = std::process::Command::new("/usr/bin/findmnt")
        .args([
            "--direction",
            "backward",
            "--noheadings",
            "--raw",
            "--first-only",
            "-o",
            "SOURCE,FSTYPE",
            "--target",
        ])
        .arg(&l.nas_root)
        .output()
        .unwrap();
    let mount = String::from_utf8(out.stdout).unwrap();
    let fields: Vec<_> = mount.split_whitespace().collect();
    assert_eq!(fields.len(), 2);
    let source = t.path().join("sender");
    let malicious = source.join("versions/20261217T000000Z/home/a.jsonl");
    fs::create_dir_all(malicious.parent().unwrap()).unwrap();
    fs::write(&malicious, b"hostile").unwrap();
    let bin = env!("CARGO_BIN_EXE_sess-archive-receive");
    let mut child = std::process::Command::new("/usr/bin/rsync")
        .args([
            "-rtcb",
            "--checksum",
            "--no-links",
            "--files-from=-",
            "--from0",
            "--backup-dir=versions/20261217T000000Z",
            "-e",
        ])
        .arg(format!("{bin} --local-rsh host"))
        .arg(format!("{}/", source.display()))
        .arg("dummy:.")
        .env("SESS_ARCHIVE_NAS_MOUNT", t.path())
        .env("SESS_ARCHIVE_STATE_DIR", &l.state)
        .env("SESS_ARCHIVE_EXPECTED_SOURCE", fields[0])
        .env("SESS_ARCHIVE_EXPECTED_FSTYPE", fields[1])
        .env("SESS_ARCHIVE_EXPECTED_MARKER", "test marker")
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    std::io::Write::write_all(
        child.stdin.as_mut().unwrap(),
        b"versions/20261217T000000Z/home/a.jsonl\0",
    )
    .unwrap();
    drop(child.stdin.take());
    let out = child.wait_with_output().unwrap();
    assert!(!out.status.success(), "malicious transfer accepted");
    assert!(String::from_utf8_lossy(&out.stderr).contains("invalid staged"));
    assert_eq!(fs::read_dir(l.raw("host")).unwrap().count(), 0);
    assert!(!l.raw("host").join("versions").exists());
    assert!(receipt::read(&l.state, "host").unwrap().is_empty());
}
#[test]
fn torn_receipt_tail_is_truncated_before_append() {
    use session_search::archive::HostLock;
    let t = TempDir::new().unwrap();
    let l = layout(&t);
    let _lock = HostLock::take(&l.state, "host").unwrap();
    let r = receipt::Receipt {
        schema: "sess-receipt.v1".into(),
        host: "host".into(),
        logical_path: "home/a".into(),
        physical_rel: "home/a".into(),
        storage_class: "raw_live".into(),
        size_bytes: 1,
        sha256: "0".repeat(64),
        received_at: 1,
        source: "test".into(),
    };
    receipt::append(&l.state, &r).unwrap();
    let path = l.state.join("receipts/host.jsonl");
    use std::io::Write;
    std::fs::OpenOptions::new()
        .append(true)
        .open(&path)
        .unwrap()
        .write_all(b"{\"partial\":")
        .unwrap();
    receipt::append(&l.state, &r).unwrap();
    assert_eq!(receipt::read(&l.state, "host").unwrap().len(), 2);
    assert_eq!(
        fs::read(path)
            .unwrap()
            .iter()
            .filter(|b| **b == b'\n')
            .count(),
        2
    );
}
#[test]
fn view_replaces_stale_symlink_ancestor_without_touching_target() {
    let t = TempDir::new().unwrap();
    let l = layout(&t);
    let raw = l.raw("host").join("home/a.jsonl");
    fs::create_dir_all(raw.parent().unwrap()).unwrap();
    fs::write(&raw, b"safe").unwrap();
    let outside = t.path().join("outside");
    fs::create_dir_all(&outside).unwrap();
    fs::write(outside.join("sentinel"), b"untouched").unwrap();
    fs::create_dir_all(l.view("host")).unwrap();
    std::os::unix::fs::symlink(&outside, l.view("host").join("home")).unwrap();
    session_search::archive::view::publish(&l, "host", "home/a.jsonl", false).unwrap();
    assert_eq!(fs::read(outside.join("sentinel")).unwrap(), b"untouched");
    assert!(
        l.view("host")
            .join("home")
            .symlink_metadata()
            .unwrap()
            .is_dir()
    );
    assert_eq!(
        fs::read(l.view("host").join("home/a.jsonl")).unwrap(),
        b"safe"
    );
}
#[test]
fn reconcile_reemits_reverted_digest() {
    let t = TempDir::new().unwrap();
    let l = layout(&t);
    let p = l.raw("host").join("home/a.jsonl");
    fs::create_dir_all(p.parent().unwrap()).unwrap();
    fs::write(&p, b"H1").unwrap();
    let h1 = reconcile::record(&l, "host", "home/a.jsonl", false, "rsync").unwrap();
    reconcile::publish(&l, &h1).unwrap();
    fs::write(&p, b"H2").unwrap();
    let h2 = reconcile::record(&l, "host", "home/a.jsonl", false, "rsync").unwrap();
    reconcile::publish(&l, &h2).unwrap();
    fs::write(&p, b"H1").unwrap();
    assert_eq!(
        reconcile::run(&l, &FakeNasGuard { allowed: true }, "host").unwrap(),
        1
    );
    let receipts = receipt::read(&l.state, "host").unwrap();
    assert_eq!(receipts.len(), 3);
    assert_eq!(receipts[2].sha256, h1.sha256);
    assert_eq!(
        reconcile::run(&l, &FakeNasGuard { allowed: true }, "host").unwrap(),
        0
    );
}
#[test]
fn ssh_context_ignores_environment_guard_overrides() {
    let t = TempDir::new().unwrap();
    let l = layout(&t);
    fs::create_dir_all(&l.nas_root).unwrap();
    fs::write(l.nas_root.join(".archive-marker"), b"test marker\n").unwrap();
    let out = std::process::Command::new("/usr/bin/findmnt")
        .args([
            "--direction",
            "backward",
            "--noheadings",
            "--raw",
            "--first-only",
            "-o",
            "SOURCE,FSTYPE",
            "--target",
        ])
        .arg(&l.nas_root)
        .output()
        .unwrap();
    let mount = String::from_utf8(out.stdout).unwrap();
    let fields: Vec<_> = mount.split_whitespace().collect();
    assert_eq!(fields.len(), 2);
    let cfg = t.path().join("receiver.toml");
    fs::write(&cfg,format!("nas_mount = {:?}\nnas_root = {:?}\nstate_dir = {:?}\nexpected_source = {:?}\nexpected_fstype = {:?}\nexpected_marker = \"test marker\"\n",t.path().display().to_string(),l.nas_root.display().to_string(),l.state.display().to_string(),fields[0],fields[1])).unwrap();
    let out = std::process::Command::new(env!("CARGO_BIN_EXE_sess-archive-receive"))
        .arg("--config")
        .arg(cfg)
        .arg("check-nas-guard")
        .env("SSH_CONNECTION", "fake")
        .env("SESS_ARCHIVE_EXPECTED_MARKER", "wrong")
        .env("SESS_ARCHIVE_EXPECTED_SOURCE", "wrong")
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
}
