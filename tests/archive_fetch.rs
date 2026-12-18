use session_search::archive::{
    Layout,
    fetch::{self, FetchError},
    guard::FakeNasGuard,
    reconcile,
};
use sha2::{Digest, Sha256};
use std::{
    fs,
    io::Cursor,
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
    let version = l
        .raw("host")
        .join("versions/20261217T000000Z/home/a.jsonl.zst");
    fs::create_dir_all(version.parent().unwrap()).unwrap();
    fs::rename(&path, &version).unwrap();
    fs::write(&path, b"second").unwrap();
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
    for bad in [request("host", "home/../a", &sha(b"safe")), request("wrong", "home/a", &sha(b"safe")), request("host", "home/a", "A"), vec![b' '; 4097], br#"{"schema":"sess-archive-fetch.v1","host":"host","logical_path":"home/a","expected_sha256":"x","extra":1}"#.to_vec()] {
        let (result, output) = run(&l, true, &bad);
        assert!(result.is_err()); assert!(output.is_empty());
    }
    fs::remove_file(&path).unwrap();
    std::os::unix::fs::symlink(t.path().join("outside"), &path).unwrap();
    assert_eq!(run(&l, true, &good), (Err(FetchError::NotFound), vec![]));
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
    let invoke = |extra: &[&str], ssh: bool| {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_sess-archive-fetch"));
        cmd.args(["--config", cfg.to_str().unwrap()])
            .args(extra)
            .env("SESS_ARCHIVE_NAS_ROOT", t.path().join("wrong"))
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        if ssh {
            cmd.env("SSH_CONNECTION", "test");
        }
        let mut child = cmd.spawn().unwrap();
        std::io::Write::write_all(
            child.stdin.as_mut().unwrap(),
            &request("host", "home/a", &sha(b"safe")),
        )
        .unwrap();
        drop(child.stdin.take());
        child.wait_with_output().unwrap()
    };
    let ok = invoke(&[], true);
    assert_eq!(
        ok.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&ok.stderr)
    );
    assert_eq!(ok.stdout, b"safe");
    let bad = invoke(&["--host", "host"], true);
    assert_eq!(bad.status.code(), Some(5));
    assert!(bad.stdout.is_empty());
}
