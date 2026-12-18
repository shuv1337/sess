use session_search::archive::{
    Layout,
    fetch::{self, FetchError},
    guard::FakeNasGuard,
    reconcile,
};
use sha2::{Digest, Sha256};
use std::{
    fs,
    io::{Cursor, Write},
    process::{Command, Stdio},
};
use tempfile::TempDir;

fn layout(t: &TempDir) -> Layout {
    Layout {
        nas_mount: t.path().into(),
        nas_root: t.path().join("sess-archive"),
        state: t.path().join("state-local"),
    }
}
fn sha(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}
fn request(host: &str, path: &str, digest: &str) -> Vec<u8> {
    serde_json::to_vec(&serde_json::json!({"schema":"sess-archive-fetch.v1","host":host,"logical_path":path,"expected_sha256":digest})).unwrap()
}
fn run(l: &Layout, allowed: bool, input: &[u8]) -> (Result<(), FetchError>, Vec<u8>) {
    let mut output = Vec::new();
    let result = fetch::run(
        l,
        &FakeNasGuard { allowed },
        &mut Cursor::new(input),
        &mut output,
    );
    (result, output)
}
#[test]
fn live_versioned_corrupt_and_missing() {
    let t = TempDir::new().unwrap();
    let l = layout(&t);
    let logical = "home/a.jsonl.zst";
    let path = l.raw("host").join(logical);
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    let first = b"first\0binary";
    fs::write(&path, first).unwrap();
    let req = request("host", logical, &sha(first));
    assert_eq!(run(&l, true, &req), (Ok(()), first.to_vec()));
    let first_live = reconcile::record(&l, "host", logical, false, "rsync").unwrap();
    reconcile::publish(&l, &first_live).unwrap();
    fs::write(&path, b"corrupt live").unwrap();
    assert_eq!(
        run(&l, true, &req),
        (Err(FetchError::DigestMismatch), vec![])
    );
    fs::write(&path, first).unwrap();
    let version = l
        .raw("host")
        .join("versions/20261217T000000Z/home/a.jsonl.zst");
    fs::create_dir_all(version.parent().unwrap()).unwrap();
    fs::rename(&path, &version).unwrap();
    fs::write(&path, b"second").unwrap();
    let live = reconcile::record(&l, "host", logical, false, "rsync").unwrap();
    reconcile::publish(&l, &live).unwrap();
    let old = reconcile::record(
        &l,
        "host",
        "versions/20261217T000000Z/home/a.jsonl.zst",
        false,
        "rsync",
    )
    .unwrap();
    reconcile::publish(&l, &old).unwrap();
    assert_eq!(run(&l, true, &req), (Ok(()), first.to_vec()));
    fs::write(&version, b"corrupt").unwrap();
    assert_eq!(
        run(&l, true, &req),
        (Err(FetchError::DigestMismatch), vec![])
    );
    fs::remove_file(&version).unwrap();
    assert_eq!(run(&l, true, &req), (Err(FetchError::NotFound), vec![]));
    fs::remove_file(&path).unwrap();
    assert_eq!(run(&l, true, &req), (Err(FetchError::NotFound), vec![]));
}
#[test]
fn rejects_bad_requests_guard_and_symlink() {
    let t = TempDir::new().unwrap();
    let l = layout(&t);
    let path = l.raw("host").join("home/a");
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(&path, b"safe").unwrap();
    let good = request("host", "home/a", &sha(b"safe"));
    assert_eq!(run(&l, false, &good), (Err(FetchError::Guard), vec![]));
    assert_eq!(
        run(&l, true, &request("host", "home/../a", &sha(b"safe"))),
        (Err(FetchError::BadRequest), vec![])
    );
    assert_eq!(
        run(&l, true, &request("wrong", "home/a", &sha(b"safe"))),
        (Err(FetchError::NotFound), vec![])
    );
    assert_eq!(
        run(&l, true, &request("host", "home/a", "A")),
        (Err(FetchError::BadRequest), vec![])
    );
    assert_eq!(
        run(&l, true, &vec![b' '; 4097]),
        (Err(FetchError::BadRequest), vec![])
    );
    let mut unknown: serde_json::Value = serde_json::from_slice(&good).unwrap();
    unknown["extra"] = serde_json::json!(1);
    assert_eq!(
        run(&l, true, &serde_json::to_vec(&unknown).unwrap()),
        (Err(FetchError::BadRequest), vec![])
    );
    fs::remove_file(&path).unwrap();
    std::os::unix::fs::symlink(t.path().join("outside"), &path).unwrap();
    assert_eq!(run(&l, true, &good), (Err(FetchError::NotFound), vec![]));
    fs::remove_file(&path).unwrap();
    fs::remove_dir(path.parent().unwrap()).unwrap();
    std::os::unix::fs::symlink(t.path(), path.parent().unwrap()).unwrap();
    assert_eq!(run(&l, true, &good), (Err(FetchError::NotFound), vec![]));
}
#[test]
fn flush_failure_is_an_error() {
    struct BadFlush(Vec<u8>);
    impl Write for BadFlush {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0.extend_from_slice(bytes);
            Ok(bytes.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Err(std::io::Error::other("EIO"))
        }
    }
    let t = TempDir::new().unwrap();
    let l = layout(&t);
    let path = l.raw("host").join("home/a");
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(&path, b"safe").unwrap();
    let mut output = BadFlush(Vec::new());
    let result = fetch::run(
        &l,
        &FakeNasGuard { allowed: true },
        &mut Cursor::new(request("host", "home/a", &sha(b"safe"))),
        &mut output,
    );
    assert_eq!(result, Err(FetchError::DigestMismatch));
}
#[test]
fn cli_rejects_extra_flags_and_ssh_ignores_env() {
    let t = TempDir::new().unwrap();
    let l = layout(&t);
    let cfg = t.path().join("receiver.toml");
    fs::create_dir_all(&l.nas_root).unwrap();
    fs::write(l.nas_root.join(".archive-marker"), b"test marker\n").unwrap();
    let mount = Command::new("/usr/bin/findmnt")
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
    let fields = String::from_utf8(mount.stdout).unwrap();
    let fields: Vec<_> = fields.split_whitespace().collect();
    fs::write(&cfg, format!("nas_mount = {:?}\nnas_root = {:?}\nstate_dir = {:?}\nexpected_source = {:?}\nexpected_fstype = {:?}\nexpected_marker = 'test marker'\n", l.nas_mount.display().to_string(), l.nas_root.display().to_string(), l.state.display().to_string(), fields[0], fields[1])).unwrap();
    let path = l.raw("host").join("home/a");
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(&path, b"safe").unwrap();
    let invoke = |extra: &[&str], ssh: &str| {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_sess-archive-fetch"));
        cmd.args(["--config", cfg.to_str().unwrap()])
            .args(extra)
            .env("SESS_ARCHIVE_NAS_ROOT", t.path().join("wrong"))
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        cmd.env(ssh, "test");
        let mut child = cmd.spawn().unwrap();
        std::io::Write::write_all(
            child.stdin.as_mut().unwrap(),
            &request("host", "home/a", &sha(b"safe")),
        )
        .unwrap();
        drop(child.stdin.take());
        child.wait_with_output().unwrap()
    };
    let ok = invoke(&[], "SSH_CONNECTION");
    assert_eq!(
        ok.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&ok.stderr)
    );
    assert_eq!(ok.stdout, b"safe");
    let client = invoke(&[], "SSH_CLIENT");
    assert_eq!(client.status.code(), Some(0));
    assert_eq!(client.stdout, b"safe");
    let bad = invoke(&["--host", "host"], "SSH_CONNECTION");
    assert_eq!(bad.status.code(), Some(5));
    assert!(bad.stdout.is_empty());
    let canary = t.path().join("secret-canary");
    let leak = Command::new(env!("CARGO_BIN_EXE_sess-archive-fetch"))
        .args(["--config", cfg.to_str().unwrap(), canary.to_str().unwrap()])
        .output()
        .unwrap();
    assert_eq!(leak.status.code(), Some(5));
    assert!(leak.stdout.is_empty());
    assert!(!String::from_utf8_lossy(&leak.stderr).contains("secret-canary"));
}

#[test]
fn sqlite_replica_row_cannot_supply_raw_fetch() {
    let t = TempDir::new().unwrap();
    let l = layout(&t);
    let root = l.raw("host");
    let path = root.join("versions/20261217T000000Z/home/a");
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(&path, b"secret").unwrap();
    let db = session_search::archive::ledger::open(&l.state).unwrap();
    db.execute(
        "INSERT INTO archive_entries VALUES (?1,?2,?3,?4,'sqlite_replica',6,1,1,'test')",
        rusqlite::params![
            "host",
            "home/a",
            sha(b"secret"),
            "versions/20261217T000000Z/home/a"
        ],
    )
    .unwrap();
    assert_eq!(
        run(&l, true, &request("host", "home/a", &sha(b"secret"))),
        (Err(FetchError::NotFound), vec![])
    );
}
