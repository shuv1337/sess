//! `contrib/archive` scripts, run in temp directories against stub tools.
//! Nothing here touches the NAS, `/var/lib/sess-archive`, ssh or systemd.
#![cfg(unix)]

use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tempfile::TempDir;

fn contrib(name: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("contrib/archive")
        .join(name)
}

fn have(tool: &str) -> bool {
    Command::new("sh")
        .args(["-c", &format!("command -v {tool}")])
        .stdout(Stdio::null())
        .status()
        .is_ok_and(|status| status.success())
}

fn write(path: &Path, text: &str) {
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(path, text).unwrap();
}

fn write_exe(path: &Path, text: &str) {
    write(path, text);
    fs::set_permissions(path, fs::Permissions::from_mode(0o755)).unwrap();
}

fn read(path: &Path) -> String {
    fs::read_to_string(path).unwrap_or_default()
}

fn wait_for(path: &Path) {
    let start = Instant::now();
    while !path.exists() {
        assert!(
            start.elapsed() < Duration::from_secs(20),
            "timed out waiting for {}",
            path.display()
        );
        std::thread::sleep(Duration::from_millis(20));
    }
}

fn stderr(output: &Output) -> String {
    String::from_utf8_lossy(&output.stderr).into_owned()
}

/// A temp home, a stub tool directory and a log directory for one host.
struct PushEnv {
    temp: TempDir,
}

impl PushEnv {
    fn new() -> Self {
        let env = Self {
            temp: TempDir::new().unwrap(),
        };
        let bin = env.bin();
        // `sess`: prints the inventory the test wrote, optionally blocking so
        // a second run can collide with this one.
        write_exe(
            &bin.join("sess"),
            r#"#!/bin/sh
printf '%s\n' "$*" >> "$STUB_LOG/sess.calls"
if [ -n "${SESS_STUB_BLOCK:-}" ]; then
  : > "$SESS_STUB_BLOCK.started"
  i=0
  while [ ! -e "$SESS_STUB_BLOCK.release" ] && [ $i -lt 1000 ]; do sleep 0.02; i=$((i + 1)); done
fi
cat "$STUB_INVENTORY"
"#,
        );
        // `rsync`: records its arguments, the NUL list and the staged roots.json.
        write_exe(
            &bin.join("rsync"),
            r#"#!/bin/sh
n=$(ls "$STUB_LOG" | grep -c '^rsync\.args\.' || true)
: > "$STUB_LOG/rsync.args.$n"
src=
prev=
for a in "$@"; do
  printf '%s\n' "$a" >> "$STUB_LOG/rsync.args.$n"
  case "$a" in --files-from=*) cp "${a#--files-from=}" "$STUB_LOG/rsync.list.$n" ;; esac
  src=$prev
  prev=$a
done
cp "${src}.sess-meta/roots.json" "$STUB_LOG/roots.json.$n"
exit "${RSYNC_EXIT:-0}"
"#,
        );
        // `sqlite3_rsync`: like the real tool, hands the remote command to the
        // `--ssh` executable as `-e none -- HOST CMD...`.
        write_exe(
            &bin.join("sqlite3_rsync"),
            r#"#!/bin/sh
[ "$1" = --ssh ] || { echo "stub: expected --ssh" >&2; exit 9; }
ssh=$2 origin=$3 replica=$4
printf '%s|%s|%s|%s\n' "$PWD" "$ssh" "$origin" "$replica" >> "$STUB_LOG/sqlite3_rsync.calls"
[ -x "$ssh" ] || { echo "stub: --ssh is not one executable" >&2; exit 9; }
"$ssh" -e none -- "${replica%%:*}" sqlite3_rsync --replica "$origin" "${replica#*:}" || exit $?
exit "${SQLITE_RSYNC_EXIT:-0}"
"#,
        );
        write_exe(
            &bin.join("sess-archive-receive"),
            r#"#!/bin/sh
printf '%s\n' "$*" >> "$STUB_LOG/receive.calls"
"#,
        );
        fs::create_dir_all(env.log()).unwrap();
        env
    }

    fn root(&self) -> &Path {
        self.temp.path()
    }
    fn home(&self) -> PathBuf {
        self.root().join("home")
    }
    fn bin(&self) -> PathBuf {
        self.root().join("bin")
    }
    fn log(&self) -> PathBuf {
        self.root().join("log")
    }
    fn state(&self) -> PathBuf {
        self.root().join("state")
    }

    fn file(&self, rel: &str, text: &str) -> PathBuf {
        let path = self.home().join(rel);
        write(&path, text);
        path
    }

    fn set_inventory(&self, agents: Value) {
        let inventory = json!({"home": self.home(), "complete": true, "agents": agents});
        write(&self.root().join("inventory.json"), &inventory.to_string());
    }

    fn command(&self, extra: &[(&str, &str)]) -> Command {
        let mut command = Command::new("bash");
        command
            .arg(contrib("sess-push"))
            .env_clear()
            .env(
                "PATH",
                format!("{}:/usr/bin:/bin:/usr/local/bin", self.bin().display()),
            )
            .env("HOME", self.home())
            .env("STUB_LOG", self.log())
            .env("STUB_INVENTORY", self.root().join("inventory.json"))
            .env("SESS_PUSH_HOST", "testhost")
            .env("SESS_PUSH_MODE", "local")
            .env(
                "SESS_PUSH_RECEIVE_BIN",
                self.bin().join("sess-archive-receive"),
            )
            .env("SESS_PUSH_STATE_DIR", self.state());
        for (key, value) in extra {
            command.env(key, value);
        }
        command
    }

    fn run(&self, extra: &[(&str, &str)]) -> Output {
        self.command(extra).output().unwrap()
    }

    fn spawn(&self, extra: &[(&str, &str)]) -> Child {
        self.command(extra)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap()
    }

    fn rsync_runs(&self) -> usize {
        fs::read_dir(self.log())
            .unwrap()
            .filter(|entry| {
                entry
                    .as_ref()
                    .unwrap()
                    .file_name()
                    .to_string_lossy()
                    .starts_with("rsync.args.")
            })
            .count()
    }

    fn rsync_args(&self, run: usize) -> Vec<String> {
        read(&self.log().join(format!("rsync.args.{run}")))
            .lines()
            .map(str::to_owned)
            .collect()
    }

    fn rsync_list(&self, run: usize) -> Vec<String> {
        let bytes = fs::read(self.log().join(format!("rsync.list.{run}"))).unwrap();
        bytes
            .split(|byte| *byte == 0)
            .filter(|entry| !entry.is_empty())
            .map(|entry| String::from_utf8(entry.to_vec()).unwrap())
            .collect()
    }

    fn sqlite_calls(&self) -> Vec<String> {
        read(&self.log().join("sqlite3_rsync.calls"))
            .lines()
            .map(str::to_owned)
            .collect()
    }

    fn sqlite_state(&self) -> Value {
        serde_json::from_str(&read(&self.state().join("sqlite-state.json"))).unwrap()
    }
}

fn source(path: &Path, home: &Path, kind: &str, mtime_ms: i64, wal_mtime_ms: Option<i64>) -> Value {
    let mut entry = json!({
        "path": path,
        "kind": kind,
        "role": "indexable",
        "size": fs::metadata(path).map(|m| m.len()).unwrap_or(0),
        "mtime_ms": mtime_ms,
    });
    if let Ok(rel) = path.strip_prefix(home) {
        entry["home_relative"] = json!(rel);
    }
    if let Some(wal) = wal_mtime_ms {
        entry["wal_mtime_ms"] = json!(wal);
    }
    entry
}

fn agent(name: &str, complete: bool, roots: Value, sources: Vec<Value>) -> Value {
    let origins: Vec<Value> = roots
        .as_array()
        .unwrap()
        .iter()
        .map(|root| json!({"path": root, "origin": "env"}))
        .collect();
    json!({
        "agent": name,
        "roots": roots,
        "root_origins": origins,
        "complete": complete,
        "sources": sources,
    })
}

fn backup_dir(args: &[String]) -> String {
    args.iter()
        .find_map(|arg| arg.strip_prefix("--backup-dir=versions/"))
        .expect("rsync gets --backup-dir=versions/<ts>")
        .to_owned()
}

#[test]
fn archive_scripts_pass_bash_syntax_check() {
    let mut checked = 0;
    for entry in fs::read_dir(contrib("")).unwrap() {
        let path = entry.unwrap().path();
        if !path.is_file() || path.extension().is_some() {
            continue;
        }
        let output = Command::new("bash").arg("-n").arg(&path).output().unwrap();
        assert!(
            output.status.success(),
            "{}: {}",
            path.display(),
            stderr(&output)
        );
        let mode = fs::metadata(&path).unwrap().permissions().mode();
        assert!(mode & 0o111 != 0, "{} is not executable", path.display());
        checked += 1;
    }
    assert_eq!(
        checked, 3,
        "sess-push, sess-push-rsh and sess-sqlite-backup"
    );
    if have("python3") {
        let plist = contrib("launchd/com.shuv.sess-push.plist");
        let output = Command::new("python3")
            .args([
                "-c",
                "import plistlib,sys; p=plistlib.load(open(sys.argv[1],'rb')); \
                 assert p['StartInterval']==120; \
                 assert '/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin' in p['EnvironmentVariables']['PATH']",
            ])
            .arg(plist)
            .output()
            .unwrap();
        assert!(output.status.success(), "{}", stderr(&output));
    }
}

fn is_monotonic_timer_key(key: &str) -> bool {
    matches!(
        key,
        "OnActiveSec" | "OnBootSec" | "OnStartupSec" | "OnUnitActiveSec" | "OnUnitInactiveSec"
    )
}

/// Effective monotonic timer directives after applying systemd's rule that any
/// empty monotonic assignment resets the entire list. The boolean records
/// whether any monotonic key appeared in `[Timer]` at all.
fn effective_monotonic_timer_directives(text: &str) -> (bool, Vec<String>) {
    use std::collections::BTreeSet;

    let mut in_timer = false;
    let mut saw_monotonic = false;
    let mut effective = BTreeSet::new();
    for line in text.lines() {
        let line = line.trim();
        if line.starts_with('[') && line.ends_with(']') {
            in_timer = line == "[Timer]";
            continue;
        }
        if !in_timer || line.is_empty() || line.starts_with('#') || line.starts_with(';') {
            continue;
        }
        let Some((key, value)) = line.split_once('=') else {
            continue;
        };
        let key = key.trim();
        if !is_monotonic_timer_key(key) {
            continue;
        }
        saw_monotonic = true;
        if value.trim().is_empty() {
            effective.clear();
        } else {
            effective.insert(key.to_owned());
        }
    }
    (saw_monotonic, effective.into_iter().collect())
}

#[test]
fn monotonic_timer_templates_define_on_active_sec_alongside_on_unit_active_sec() {
    // A trailing empty assignment resets everything before it, including
    // OnActiveSec=, so the effective set must be tracked sequentially.
    let (saw, effective) = effective_monotonic_timer_directives(
        "[Timer]\nOnActiveSec=2min\nOnStartupSec=2min\nOnUnitActiveSec=2min\nOnUnitActiveSec=\n",
    );
    assert!(saw);
    assert!(
        effective.is_empty(),
        "trailing empty reset must clear effective monotonic timers: {effective:?}"
    );

    let systemd = contrib("systemd");
    let mut monotonic = Vec::new();
    for entry in fs::read_dir(&systemd).unwrap() {
        let path = entry.unwrap().path();
        if path.extension().and_then(|ext| ext.to_str()) != Some("timer") {
            continue;
        }
        let name = path.file_name().unwrap().to_string_lossy().into_owned();
        let text = read(&path);
        let (saw, effective) = effective_monotonic_timer_directives(&text);
        if !saw {
            continue;
        }
        monotonic.push(name.clone());
        for required in ["OnStartupSec", "OnActiveSec", "OnUnitActiveSec"] {
            assert!(
                effective.iter().any(|key| key == required),
                "{name}: {required}= is not effective at the end of [Timer] (empty assignments reset all monotonic timers)"
            );
        }
    }
    monotonic.sort();
    assert_eq!(
        monotonic,
        ["sess-central-index.timer", "sess-push.timer"],
        "expected the two monotonic archive timer templates"
    );
}

#[test]
fn push_keeps_key_named_project_dirs_and_drops_hermes_and_secret_basenames() {
    let env = PushEnv::new();
    let home = env.home();
    let kept = env.file(
        ".claude/projects/-home-shuv-repos-api-key-service/s1.jsonl",
        "{}\n",
    );
    let spaced = env.file(".claude/projects/-home-shuv-my repo/s 2.jsonl", "{}\n");
    let secrets = [
        env.file(".claude/projects/p/auth.json", "secret"),
        env.file(".claude/projects/p/.env", "secret"),
        env.file(".claude/projects/p/.env.local", "secret"),
        env.file(".claude/projects/p/id_ed25519", "secret"),
        env.file(".claude/projects/p/Credentials.json", "secret"),
        env.file(".claude/projects/p/server.pem", "secret"),
        env.file(".claude/projects/p/api_key", "secret"),
    ];
    let link = home.join(".claude/projects/p/link.jsonl");
    std::os::unix::fs::symlink(&kept, &link).unwrap();
    let hermes = env.file(".hermes/sessions/h.jsonl", "{}\n");
    let outside_root = env.root().join("work/claude");
    let outside = outside_root.join("projects/x/o.jsonl");
    write(&outside, "{}\n");

    let mut sources = vec![
        source(&kept, &home, "file", 1, None),
        source(&spaced, &home, "file", 1, None),
        source(&link, &home, "file", 1, None),
        source(&outside, &home, "file", 1, None),
    ];
    sources.extend(secrets.iter().map(|p| source(p, &home, "file", 1, None)));
    let mut claude = agent(
        "claude_code",
        true,
        json!([home.join(".claude/projects"), outside_root]),
        sources,
    );
    claude["root_origins"][0]["origin"] = json!("default");
    env.set_inventory(json!([
        claude,
        // The stub ignores --exclude-agent, so this also proves the script's
        // own Hermes filter.
        agent(
            "hermes",
            true,
            json!([home.join(".hermes")]),
            vec![source(&hermes, &home, "file", 1, None)]
        ),
    ]));

    let output = env.run(&[]);
    assert!(output.status.success(), "{}", stderr(&output));
    assert_eq!(
        read(&env.log().join("sess.calls")).trim(),
        "sources --json --exclude-agent hermes"
    );

    let roots: Value = serde_json::from_str(&read(&env.log().join("roots.json.0"))).unwrap();
    assert_eq!(roots["schema"], "sess-roots.v1");
    assert_eq!(roots["host"], "testhost");
    assert_eq!(roots["sender_home"], json!(home));
    let extra = roots["extra_roots"].as_array().unwrap();
    assert_eq!(extra.len(), 1, "{roots}");
    assert_eq!(extra[0]["agent"], "claude_code");
    assert_eq!(extra[0]["sender_path"], json!(outside_root));
    let id = extra[0]["id"].as_str().unwrap();
    assert!(
        id.len() == 8 && id.bytes().all(|b| b.is_ascii_hexdigit()),
        "{id}"
    );
    assert_eq!(extra[0]["view_rel"], format!("ext/{id}"));

    let mut list = env.rsync_list(0);
    list.sort();
    assert_eq!(
        list,
        [
            ".sess-meta/roots.json".to_owned(),
            format!("ext/{id}/projects/x/o.jsonl"),
            "home/.claude/projects/-home-shuv-my repo/s 2.jsonl".to_owned(),
            "home/.claude/projects/-home-shuv-repos-api-key-service/s1.jsonl".to_owned(),
        ]
    );

    let args = env.rsync_args(0);
    for flag in ["-rt", "--checksum", "--no-links", "--from0", "--backup"] {
        assert!(
            args.iter().any(|arg| arg == flag),
            "missing {flag}: {args:?}"
        );
    }
    for arg in &args {
        assert!(
            !arg.starts_with("--delete")
                && !arg.starts_with("--append")
                && !arg.starts_with("--itemize")
                && !arg.starts_with("--log-format")
                && !arg.starts_with("--inplace")
                && arg != "--links"
                && !(arg.starts_with('-')
                    && !arg.starts_with("--")
                    && (arg.contains('a') || arg.contains('l'))),
            "forbidden rsync option {arg}"
        );
    }
    let ts = backup_dir(&args);
    assert!(
        ts.len() == 16 && &ts[8..9] == "T" && ts.ends_with('Z'),
        "{ts}"
    );
    assert_eq!(args.last().unwrap(), "testhost:.");
    let rsh = args.iter().position(|arg| arg == "-e").unwrap();
    let wrapper = contrib("sess-push-rsh").display().to_string();
    if wrapper.contains(char::is_whitespace) {
        assert_eq!(args[rsh + 1], format!("'{wrapper}'"));
    } else {
        // openrsync on macOS does not strip quotes, so plain paths stay bare.
        assert_eq!(args[rsh + 1], wrapper);
    }

    // Unchanged inventory: nothing to send.
    let output = env.run(&[]);
    assert!(output.status.success(), "{}", stderr(&output));
    assert_eq!(env.rsync_runs(), 1);

    // A changed file goes alone, under a later backup directory, and the
    // extra root keeps its id.
    let mut inventory: Value =
        serde_json::from_str(&read(&env.root().join("inventory.json"))).unwrap();
    inventory["agents"][0]["sources"][0]["mtime_ms"] = json!(2);
    write(&env.root().join("inventory.json"), &inventory.to_string());
    let output = env.run(&[]);
    assert!(output.status.success(), "{}", stderr(&output));
    assert_eq!(
        env.rsync_list(1),
        [
            ".sess-meta/roots.json",
            "home/.claude/projects/-home-shuv-repos-api-key-service/s1.jsonl"
        ]
    );
    assert!(backup_dir(&env.rsync_args(1)) > ts);
    let again: Value = serde_json::from_str(&read(&env.log().join("roots.json.1"))).unwrap();
    assert_eq!(again["extra_roots"][0]["id"], id);
}

#[test]
fn failed_or_oversized_push_does_not_advance_file_state() {
    let env = PushEnv::new();
    let home = env.home();
    let file = env.file(".codex/sessions/r.jsonl", "0123456789");
    env.set_inventory(json!([agent(
        "codex",
        true,
        json!([home.join(".codex")]),
        vec![source(&file, &home, "file", 1, None)]
    )]));

    let output = env.run(&[("SESS_PUSH_MAX_BATCH_BYTES", "5")]);
    assert_eq!(output.status.code(), Some(1), "{}", stderr(&output));
    assert!(stderr(&output).contains("SESS_PUSH_MAX_BATCH_BYTES"));
    assert_eq!(env.rsync_runs(), 0);

    let output = env.run(&[("RSYNC_EXIT", "23")]);
    assert_eq!(output.status.code(), Some(1), "{}", stderr(&output));
    let failed_ts = backup_dir(&env.rsync_args(0));

    let output = env.run(&[]);
    assert!(output.status.success(), "{}", stderr(&output));
    assert_eq!(env.rsync_list(1)[1], "home/.codex/sessions/r.jsonl");
    // The hub refuses a backup directory that already holds files, so a
    // failed run's name is never reused.
    assert!(backup_dir(&env.rsync_args(1)) > failed_ts);
}

#[test]
fn incomplete_inventory_exits_degraded_after_pushing_complete_agents() {
    let env = PushEnv::new();
    let home = env.home();
    let claude = env.file(".claude/projects/p/a.jsonl", "{}\n");
    let codex = env.file(".codex/sessions/r.jsonl", "{}\n");
    let mut broken = agent(
        "codex",
        false,
        json!([home.join(".codex")]),
        vec![source(&codex, &home, "file", 1, None)],
    );
    broken["error"] = json!("permission denied");
    env.set_inventory(json!([
        agent(
            "claude_code",
            true,
            json!([home.join(".claude")]),
            vec![source(&claude, &home, "file", 1, None)]
        ),
        broken,
    ]));

    let output = env.run(&[]);
    assert_eq!(output.status.code(), Some(3), "{}", stderr(&output));
    assert!(stderr(&output).contains("incomplete inventory for codex"));
    assert_eq!(
        env.rsync_list(0),
        [".sess-meta/roots.json", "home/.claude/projects/p/a.jsonl"]
    );
}

fn meta(env: &PushEnv) -> Value {
    serde_json::from_str(&read(&env.state().join("meta.json"))).unwrap()
}

fn files_state(env: &PushEnv) -> Value {
    serde_json::from_str(&read(&env.state().join("files-state.json"))).unwrap()
}

#[test]
fn batch_cap_counts_only_changed_bytes_during_a_full_sweep() {
    let env = PushEnv::new();
    let home = env.home();
    let a = env.file(".codex/sessions/a.jsonl", "0123456789");
    let b = env.file(".codex/sessions/b.jsonl", "0123456789");
    let set = |a_mtime: i64| {
        env.set_inventory(json!([agent(
            "codex",
            true,
            json!([home.join(".codex")]),
            vec![
                source(&a, &home, "file", a_mtime, None),
                source(&b, &home, "file", 1, None)
            ]
        )]));
    };
    set(1);
    let output = env.run(&[]);
    assert!(output.status.success(), "{}", stderr(&output));

    // Every run is a full sweep, and the 20-byte corpus is over the cap, but
    // nothing changed, so the sweep proceeds and records its time.
    let sweep = [
        ("SESS_PUSH_FULL_INTERVAL", "0"),
        ("SESS_PUSH_MAX_BATCH_BYTES", "15"),
    ];
    let before = meta(&env)["last_full_at"].clone();
    std::thread::sleep(Duration::from_millis(1100));
    let output = env.run(&sweep);
    assert!(output.status.success(), "{}", stderr(&output));
    assert_eq!(
        env.rsync_list(1).len(),
        3,
        "full sweep re-checks both files"
    );
    assert_ne!(meta(&env)["last_full_at"], before, "sweep is not wedged");

    set(2);
    let output = env.run(&sweep);
    assert!(
        output.status.success(),
        "10 changed bytes fit: {}",
        stderr(&output)
    );
    set(3);
    let output = env.run(&[
        ("SESS_PUSH_FULL_INTERVAL", "0"),
        ("SESS_PUSH_MAX_BATCH_BYTES", "5"),
    ]);
    assert_eq!(output.status.code(), Some(1), "{}", stderr(&output));
}

#[test]
fn push_registers_custom_home_roots_and_file_valued_roots() {
    let env = PushEnv::new();
    let home = env.home();
    let codex_root = home.join("alt-codex");
    let rollout = env.file("alt-codex/sessions/r.jsonl", "{}\n");
    let claude = env.file(".claude/projects/p/a.jsonl", "{}\n");
    let db = env.root().join("srv/opencode.db");
    write(&db, "db");
    let mut claude_agent = agent(
        "claude_code",
        true,
        json!([home.join(".claude")]),
        vec![source(&claude, &home, "file", 1, None)],
    );
    claude_agent["root_origins"][0]["origin"] = json!("default");
    env.set_inventory(json!([
        claude_agent,
        agent(
            "codex",
            true,
            json!([&codex_root]),
            vec![source(&rollout, &home, "file", 1, None)]
        ),
        agent(
            "opencode",
            true,
            json!([&db]),
            vec![source(&db, &home, "sqlite", 1, Some(2))]
        ),
    ]));

    let output = env.run(&[]);
    assert!(output.status.success(), "{}", stderr(&output));
    let roots: Value = serde_json::from_str(&read(&env.log().join("roots.json.0"))).unwrap();
    let extra = roots["extra_roots"].as_array().unwrap();
    assert_eq!(extra.len(), 2, "default roots are not registered: {roots}");
    let by_agent = |name: &str| extra.iter().find(|e| e["agent"] == name).unwrap();
    assert_eq!(by_agent("codex")["view_rel"], "home/alt-codex");
    assert_eq!(by_agent("codex")["sender_path"], json!(codex_root));
    let opencode = by_agent("opencode");
    let id = opencode["id"].as_str().unwrap();
    assert_eq!(opencode["sender_path"], json!(db));
    assert_eq!(opencode["view_rel"], format!("ext/{id}/opencode.db"));
    assert!(
        env.sqlite_calls()[0].ends_with(&format!("|opencode.db|testhost:ext/{id}/opencode.db")),
        "{:?}",
        env.sqlite_calls()
    );
}

#[test]
fn incomplete_inventory_keeps_roots_file_state_and_full_sweep_time() {
    let env = PushEnv::new();
    let home = env.home();
    let outside_root = env.root().join("work/claude");
    let outside = outside_root.join("o.jsonl");
    write(&outside, "{}\n");
    let codex = env.file(".codex/sessions/r.jsonl", "{}\n");
    let claude = |complete: bool| {
        agent(
            "claude_code",
            complete,
            json!([&outside_root]),
            if complete {
                vec![source(&outside, &home, "file", 1, None)]
            } else {
                vec![]
            },
        )
    };
    let codex_agent = |mtime: i64| {
        agent(
            "codex",
            true,
            json!([home.join(".codex")]),
            vec![source(&codex, &home, "file", mtime, None)],
        )
    };
    env.set_inventory(json!([claude(true), codex_agent(1)]));
    let output = env.run(&[]);
    assert!(output.status.success(), "{}", stderr(&output));
    let first: Value = serde_json::from_str(&read(&env.log().join("roots.json.0"))).unwrap();
    let full_at = meta(&env)["last_full_at"].clone();
    let key = outside.to_str().unwrap();
    assert!(files_state(&env).get(key).is_some());

    std::thread::sleep(Duration::from_millis(1100));
    env.set_inventory(json!([claude(false), codex_agent(2)]));
    let output = env.run(&[("SESS_PUSH_FULL_INTERVAL", "0")]);
    assert_eq!(output.status.code(), Some(3), "{}", stderr(&output));
    let second: Value = serde_json::from_str(&read(&env.log().join("roots.json.1"))).unwrap();
    assert_eq!(second["extra_roots"], first["extra_roots"]);
    assert!(
        files_state(&env).get(key).is_some(),
        "an incomplete agent's files are not pruned"
    );
    assert_eq!(meta(&env)["last_full_at"], full_at);
}

#[test]
fn remapped_destination_re_sends_an_unchanged_file() {
    let env = PushEnv::new();
    let home = env.home();
    let outer = env.root().join("work");
    let inner = outer.join("claude");
    let file = inner.join("o.jsonl");
    write(&file, "{}\n");
    let set = |roots: Value| {
        env.set_inventory(json!([agent(
            "claude_code",
            true,
            roots,
            vec![source(&file, &home, "file", 1, None)]
        )]));
    };
    set(json!([&inner]));
    let output = env.run(&[]);
    assert!(output.status.success(), "{}", stderr(&output));
    set(json!([&inner, &outer]));
    let output = env.run(&[]);
    assert!(output.status.success(), "{}", stderr(&output));
    assert_eq!(env.rsync_runs(), 2, "same size and mtime, new destination");
    let rel = &env.rsync_list(1)[1];
    assert!(rel.ends_with("/claude/o.jsonl"), "{rel}");
}

fn assert_overlapping_runs_skip(lock_mode: &str) {
    let env = PushEnv::new();
    env.set_inventory(json!([]));
    let gate = env.root().join("gate");
    let gate_str = gate.to_str().unwrap();
    let mode = [("SESS_PUSH_LOCK_MODE", lock_mode)];

    let first = env.spawn(&[mode[0], ("SESS_STUB_BLOCK", gate_str)]);
    wait_for(&gate.with_extension("started"));
    let second = env.run(&mode);
    assert!(second.status.success(), "{}", stderr(&second));
    assert!(
        stderr(&second).contains("another run holds the lock"),
        "{}",
        stderr(&second)
    );
    write(&gate.with_extension("release"), "");
    let first = first.wait_with_output().unwrap();
    assert!(first.status.success(), "{}", stderr(&first));
    assert_eq!(read(&env.log().join("sess.calls")).lines().count(), 1);

    // The lock is released: the next run proceeds.
    let third = env.run(&mode);
    assert!(third.status.success(), "{}", stderr(&third));
    assert_eq!(read(&env.log().join("sess.calls")).lines().count(), 2);
    assert!(!env.state().join("lock.d").exists());
}

#[test]
fn flock_lock_prevents_overlapping_runs() {
    if !have("flock") {
        eprintln!("skipping: flock is not installed");
        return;
    }
    assert_overlapping_runs_skip("flock");
}

#[test]
fn mkdir_lock_prevents_overlapping_runs_and_clears_stale_locks() {
    assert_overlapping_runs_skip("mkdir");

    let env = PushEnv::new();
    env.set_inventory(json!([]));
    let mut gone = Command::new("true").spawn().unwrap();
    let dead_pid = gone.id();
    gone.wait().unwrap();
    write(&env.state().join("lock.d/pid"), &format!("{dead_pid}\n"));
    let output = env.run(&[("SESS_PUSH_LOCK_MODE", "mkdir")]);
    assert!(output.status.success(), "{}", stderr(&output));
    assert!(stderr(&output).contains("removing stale lock"));
    assert_eq!(read(&env.log().join("sess.calls")).lines().count(), 1);
    assert!(!env.state().join("lock.d").exists());
}

#[test]
fn sqlite_wal_only_change_pushes_and_failure_keeps_state() {
    let env = PushEnv::new();
    let home = env.home();
    let db = env.file(".local/share/opencode/opencode.db", "db");
    let set = |mtime: i64, wal: i64| {
        env.set_inventory(json!([agent(
            "opencode",
            true,
            json!([home.join(".local/share/opencode")]),
            vec![source(&db, &home, "sqlite", mtime, Some(wal))]
        )]));
    };
    let key = db.to_str().unwrap();

    set(1000, 2000);
    let output = env.run(&[]);
    assert!(output.status.success(), "{}", stderr(&output));
    let calls = env.sqlite_calls();
    assert_eq!(calls.len(), 1);
    let rsh = contrib("sess-push-rsh");
    assert_eq!(
        calls[0],
        format!(
            "{}|{}|opencode.db|testhost:home/.local/share/opencode/opencode.db",
            db.parent().unwrap().display(),
            rsh.display()
        )
    );
    assert_eq!(
        read(&env.log().join("receive.calls")).trim(),
        "--local-rsh testhost -e none -- testhost sqlite3_rsync --replica opencode.db \
         home/.local/share/opencode/opencode.db"
    );
    assert_eq!(env.sqlite_state()[key]["effective_mtime_ms"], 2000);
    // SQLite stores never go through rsync.
    assert_eq!(env.rsync_list(0), [".sess-meta/roots.json"]);

    let output = env.run(&[]);
    assert!(output.status.success(), "{}", stderr(&output));
    assert_eq!(
        env.sqlite_calls().len(),
        1,
        "unchanged store is not re-pushed"
    );

    set(1000, 3000);
    let output = env.run(&[]);
    assert!(output.status.success(), "{}", stderr(&output));
    assert_eq!(env.sqlite_calls().len(), 2, "WAL-only change is pushed");
    assert_eq!(env.sqlite_state()[key]["effective_mtime_ms"], 3000);

    set(1000, 4000);
    let output = env.run(&[("SQLITE_RSYNC_EXIT", "1")]);
    assert_eq!(output.status.code(), Some(1), "{}", stderr(&output));
    assert_eq!(env.sqlite_calls().len(), 3);
    assert_eq!(
        env.sqlite_state()[key]["effective_mtime_ms"],
        3000,
        "failed sqlite3_rsync must not advance state"
    );

    let output = env.run(&[]);
    assert!(output.status.success(), "{}", stderr(&output));
    assert_eq!(env.sqlite_calls().len(), 4, "failed store is retried");
    assert_eq!(env.sqlite_state()[key]["effective_mtime_ms"], 4000);

    // Unchanged stores are re-pushed once the refresh interval passes.
    let output = env.run(&[("SESS_PUSH_SQLITE_INTERVAL", "0")]);
    assert!(output.status.success(), "{}", stderr(&output));
    assert_eq!(env.sqlite_calls().len(), 5);
}

#[test]
fn archive_only_sqlite_is_not_periodically_re_pushed_but_changes_are() {
    let env = PushEnv::new();
    let home = env.home();
    let agy_root = home.join(".gemini/antigravity");
    let agy = env.file(".gemini/antigravity/conversations/a.db", "archive-only-db");
    let oc_root = home.join(".local/share/opencode");
    let opencode = env.file(".local/share/opencode/opencode.db", "indexable-db");

    let archive_only = |mtime: i64| {
        let mut entry = source(&agy, &home, "sqlite", mtime, None);
        entry["role"] = json!("archive_only");
        entry
    };
    let set = |agy_mtime: i64| {
        env.set_inventory(json!([
            agent(
                "antigravity",
                true,
                json!([agy_root]),
                vec![archive_only(agy_mtime)]
            ),
            agent(
                "opencode",
                true,
                json!([oc_root]),
                vec![source(&opencode, &home, "sqlite", 1000, None)]
            ),
        ]));
    };
    let pushes = |calls: &[String], base: &str| {
        calls
            .iter()
            .filter(|line| line.split('|').nth(2) == Some(base))
            .count()
    };

    // A new archive-only store is pushed immediately, like any other store.
    set(2000);
    let output = env.run(&[]);
    assert!(output.status.success(), "{}", stderr(&output));
    let calls = env.sqlite_calls();
    assert_eq!(pushes(&calls, "a.db"), 1);
    assert_eq!(pushes(&calls, "opencode.db"), 1);

    // Once the SQLite refresh interval elapses, only the indexable store is
    // re-pushed; the unchanged archive-only store stays idle.
    let output = env.run(&[("SESS_PUSH_SQLITE_INTERVAL", "0")]);
    assert!(output.status.success(), "{}", stderr(&output));
    let calls = env.sqlite_calls();
    assert_eq!(pushes(&calls, "a.db"), 1);
    assert_eq!(pushes(&calls, "opencode.db"), 2);

    // A modified archive-only store is still pushed without waiting for the
    // interval.
    set(3000);
    let output = env.run(&[]);
    assert!(output.status.success(), "{}", stderr(&output));
    let calls = env.sqlite_calls();
    assert_eq!(pushes(&calls, "a.db"), 2);
    assert_eq!(pushes(&calls, "opencode.db"), 2);
    assert_eq!(
        env.sqlite_state()[agy.to_str().unwrap()]["effective_mtime_ms"],
        3000
    );
}

#[test]
fn archive_only_sqlite_stamp_tracks_remaps_and_db_and_wal_changes() {
    let env = PushEnv::new();
    let home = env.home();
    let root = home.join(".gemini/antigravity");
    let db = env.file(".gemini/antigravity/conversations/a.db", "db");
    let mut wal_os = db.as_os_str().to_os_string();
    wal_os.push("-wal");
    let wal = PathBuf::from(wal_os);

    let set = |rel_override: Option<&str>, mtime: i64, wal_mtime: i64| {
        let mut entry = source(&db, &home, "sqlite", mtime, Some(wal_mtime));
        entry["role"] = json!("archive_only");
        if let Some(rel) = rel_override {
            entry["home_relative"] = json!(rel);
        }
        env.set_inventory(json!([agent(
            "antigravity",
            true,
            json!([root]),
            vec![entry]
        )]));
    };
    let pushes = || env.sqlite_calls().len();

    set(None, 1000, 2000);
    let output = env.run(&[]);
    assert!(output.status.success(), "{}", stderr(&output));
    assert_eq!(pushes(), 1);

    // Nothing changed: not re-pushed even after the interval elapses.
    let output = env.run(&[("SESS_PUSH_SQLITE_INTERVAL", "0")]);
    assert!(output.status.success(), "{}", stderr(&output));
    assert_eq!(pushes(), 1);

    // Destination remap alone re-pushes.
    let moved = ".gemini/antigravity/conversations/moved.db";
    set(Some(moved), 1000, 2000);
    let output = env.run(&[]);
    assert!(output.status.success(), "{}", stderr(&output));
    assert_eq!(pushes(), 2);
    assert_eq!(
        env.sqlite_state()[db.to_str().unwrap()]["rel"],
        format!("home/{moved}")
    );

    // DB size changes independently of timestamps.
    fs::write(&db, "db with larger size").unwrap();
    set(Some(moved), 1000, 2000);
    let output = env.run(&[]);
    assert!(output.status.success(), "{}", stderr(&output));
    assert_eq!(pushes(), 3);

    // DB mtime changes while the WAL's later mtime keeps `effective` fixed.
    set(Some(moved), 1500, 2000);
    let output = env.run(&[]);
    assert!(output.status.success(), "{}", stderr(&output));
    assert_eq!(pushes(), 4);

    // WAL mtime changes.
    set(Some(moved), 1500, 2500);
    let output = env.run(&[]);
    assert!(output.status.success(), "{}", stderr(&output));
    assert_eq!(pushes(), 5);

    // WAL size changes while its mtime and `effective` stay fixed.
    write(&wal, "wal payload");
    set(Some(moved), 1500, 2500);
    let output = env.run(&[]);
    assert!(output.status.success(), "{}", stderr(&output));
    assert_eq!(pushes(), 6);
    let state = env.sqlite_state();
    let entry = &state[db.to_str().unwrap()];
    assert_eq!(entry["rel"], format!("home/{moved}"));
    assert_eq!(entry["size"], fs::metadata(&db).unwrap().len());
    assert_eq!(entry["mtime_ms"], 1500);
    assert_eq!(entry["wal_size"], fs::metadata(&wal).unwrap().len());
    assert_eq!(entry["wal_mtime_ms"], 2500);

    // Unchanged once more.
    let output = env.run(&[("SESS_PUSH_SQLITE_INTERVAL", "0")]);
    assert!(output.status.success(), "{}", stderr(&output));
    assert_eq!(pushes(), 6);

    // Changing archive target host or receive binary re-pushes.
    let output = env.run(&[("SESS_PUSH_HOST", "otherhost")]);
    assert!(output.status.success(), "{}", stderr(&output));
    assert_eq!(pushes(), 7);
    let alt_receive = env.bin().join("sess-archive-receive-alt");
    fs::copy(env.bin().join("sess-archive-receive"), &alt_receive).unwrap();
    let alt_receive = alt_receive.to_str().unwrap();
    let output = env.run(&[
        ("SESS_PUSH_HOST", "otherhost"),
        ("SESS_PUSH_RECEIVE_BIN", alt_receive),
    ]);
    assert!(output.status.success(), "{}", stderr(&output));
    assert_eq!(pushes(), 8);
    let state = env.sqlite_state();
    let entry = &state[db.to_str().unwrap()];
    assert_eq!(entry["host"], "otherhost");
    assert_eq!(entry["mode"], "local");
    assert_eq!(entry["receive_bin"], alt_receive);

    // The archive-only slow recovery interval defaults to 30 days, so the
    // ordinary hourly interval still does not re-push; overriding the slow
    // interval forces one recovery refresh.
    let output = env.run(&[
        ("SESS_PUSH_HOST", "otherhost"),
        ("SESS_PUSH_RECEIVE_BIN", alt_receive),
    ]);
    assert!(output.status.success(), "{}", stderr(&output));
    assert_eq!(pushes(), 8);
    let output = env.run(&[
        ("SESS_PUSH_HOST", "otherhost"),
        ("SESS_PUSH_RECEIVE_BIN", alt_receive),
        ("SESS_PUSH_ARCHIVE_ONLY_SQLITE_INTERVAL", "0"),
    ]);
    assert!(output.status.success(), "{}", stderr(&output));
    assert_eq!(pushes(), 9);
}

#[test]
fn target_change_resends_roots_manifest_and_transcripts() {
    let env = PushEnv::new();
    let home = env.home();
    let file = env.file(".claude/projects/-w/a.jsonl", "{}\n");
    env.set_inventory(json!([agent(
        "claude_code",
        true,
        json!([home.join(".claude/projects")]),
        vec![source(&file, &home, "file", 1000, None)]
    )]));

    let output = env.run(&[]);
    assert!(output.status.success(), "{}", stderr(&output));
    assert_eq!(env.rsync_runs(), 1);
    assert!(
        env.rsync_list(0)
            .contains(&".sess-meta/roots.json".to_string())
    );

    let output = env.run(&[]);
    assert!(output.status.success(), "{}", stderr(&output));
    assert_eq!(env.rsync_runs(), 1, "unchanged file needs no rsync");

    // A target switch counts every transferred transcript byte against the
    // batch cap even though the local file stamp is unchanged.
    let cap = (fs::metadata(&file).unwrap().len() - 1).to_string();
    let output = env.run(&[
        ("SESS_PUSH_HOST", "otherhost"),
        ("SESS_PUSH_MAX_BATCH_BYTES", &cap),
    ]);
    assert_eq!(output.status.code(), Some(1), "{}", stderr(&output));
    assert_eq!(env.rsync_runs(), 1, "capped target switch pushes nothing");

    // Changing the archive target re-sends roots.json and every unchanged
    // transcript to the new destination.
    let output = env.run(&[("SESS_PUSH_HOST", "otherhost")]);
    assert!(output.status.success(), "{}", stderr(&output));
    assert_eq!(env.rsync_runs(), 2);
    assert_eq!(
        env.rsync_list(1),
        [".sess-meta/roots.json", "home/.claude/projects/-w/a.jsonl"]
    );
    let meta: Value = serde_json::from_str(&read(&env.state().join("meta.json"))).unwrap();
    assert_eq!(meta["archive_target"]["host"], "otherhost");

    let output = env.run(&[("SESS_PUSH_HOST", "otherhost")]);
    assert!(output.status.success(), "{}", stderr(&output));
    assert_eq!(env.rsync_runs(), 2);
}

#[test]
fn upgrading_pr42_local_target_does_not_resend_corpus_or_trip_batch_cap() {
    let env = PushEnv::new();
    let home = env.home();
    let file = env.file(
        ".claude/projects/-w/a.jsonl",
        "corpus payload longer than the tight cap\n",
    );
    env.set_inventory(json!([agent(
        "claude_code",
        true,
        json!([home.join(".claude/projects")]),
        vec![source(&file, &home, "file", 1000, None)]
    )]));

    let output = env.run(&[]);
    assert!(output.status.success(), "{}", stderr(&output));
    assert_eq!(env.rsync_runs(), 1);

    // Rewrite meta.json to PR #42's old 4-key local target shape.
    let meta_path = env.state().join("meta.json");
    let mut old_meta: Value = serde_json::from_str(&read(&meta_path)).unwrap();
    let receive_bin = old_meta["archive_target"]["receive_bin"].clone();
    old_meta["archive_target"] = json!({
        "host": "testhost",
        "mode": "local",
        "remote": "",
        "receive_bin": receive_bin,
    });
    write(&meta_path, &old_meta.to_string());

    // The schema backfill must not charge the whole corpus against the cap
    // or resend transcripts.
    let cap = (fs::metadata(&file).unwrap().len() - 1).to_string();
    let output = env.run(&[("SESS_PUSH_MAX_BATCH_BYTES", &cap)]);
    assert!(output.status.success(), "{}", stderr(&output));
    assert_eq!(env.rsync_runs(), 2);
    assert_eq!(env.rsync_list(1), [".sess-meta/roots.json"]);
    let upgraded: Value = serde_json::from_str(&read(&meta_path)).unwrap();
    assert_eq!(upgraded["archive_target"]["host"], "testhost");
    assert!(
        upgraded["archive_target"]
            .get("archive_config_sha256")
            .is_some()
    );
    assert!(
        upgraded["archive_target"]
            .get("archive_state_dir")
            .is_some()
    );

    let output = env.run(&[]);
    assert!(output.status.success(), "{}", stderr(&output));
    assert_eq!(env.rsync_runs(), 2, "backfilled target is idle next run");
}

#[test]
fn ssh_archive_target_keeps_only_remote_identity_keys() {
    let env = PushEnv::new();
    let home = env.home();
    let file = env.file(".claude/projects/-w/a.jsonl", "{}\n");
    env.set_inventory(json!([agent(
        "claude_code",
        true,
        json!([home.join(".claude/projects")]),
        vec![source(&file, &home, "file", 1000, None)]
    )]));
    let key = env.root().join("push-key");
    write(&key, "dummy key");
    let output = env.run(&[
        ("SESS_PUSH_MODE", "ssh"),
        ("SESS_PUSH_REMOTE", "shuv@hub"),
        ("SESS_PUSH_SSH_KEY", key.to_str().unwrap()),
    ]);
    assert!(output.status.success(), "{}", stderr(&output));
    let meta: Value = serde_json::from_str(&read(&env.state().join("meta.json"))).unwrap();
    let mut keys: Vec<_> = meta["archive_target"]
        .as_object()
        .unwrap()
        .keys()
        .cloned()
        .collect();
    keys.sort();
    assert_eq!(keys, ["host", "mode", "receive_bin", "remote"]);
}

#[test]
fn incomplete_target_switch_keeps_target_pending() {
    let env = PushEnv::new();
    let home = env.home();
    let claude = env.file(".claude/projects/-w/a.jsonl", "{}\n");
    let codex = env.file(".codex/sessions/r.jsonl", "{}\n");
    let complete = json!([
        agent(
            "claude_code",
            true,
            json!([home.join(".claude/projects")]),
            vec![source(&claude, &home, "file", 1000, None)]
        ),
        agent(
            "codex",
            true,
            json!([home.join(".codex")]),
            vec![source(&codex, &home, "file", 1000, None)]
        ),
    ]);
    env.set_inventory(complete.clone());
    let output = env.run(&[]);
    assert!(output.status.success(), "{}", stderr(&output));
    assert_eq!(meta(&env)["archive_target"]["host"], "testhost");

    // The target changes while codex is incomplete: only claude is sent, and
    // the old target stays recorded so the next complete run still resends
    // codex to the new destination.
    let mut broken = agent(
        "codex",
        false,
        json!([home.join(".codex")]),
        vec![source(&codex, &home, "file", 1000, None)],
    );
    broken["error"] = json!("permission denied");
    env.set_inventory(json!([
        agent(
            "claude_code",
            true,
            json!([home.join(".claude/projects")]),
            vec![source(&claude, &home, "file", 1000, None)]
        ),
        broken,
    ]));
    let output = env.run(&[("SESS_PUSH_HOST", "otherhost")]);
    assert_eq!(output.status.code(), Some(3), "{}", stderr(&output));
    assert_eq!(env.rsync_runs(), 2);
    assert_eq!(
        meta(&env)["archive_target"]["host"],
        "testhost",
        "an incomplete target switch must stay pending"
    );
    let files = env.rsync_list(1);
    assert!(
        files.contains(&".sess-meta/roots.json".to_string()),
        "{files:?}"
    );
    assert!(
        files.contains(&"home/.claude/projects/-w/a.jsonl".to_string()),
        "{files:?}"
    );

    env.set_inventory(complete);
    let output = env.run(&[("SESS_PUSH_HOST", "otherhost")]);
    assert!(output.status.success(), "{}", stderr(&output));
    assert_eq!(env.rsync_runs(), 3);
    let files = env.rsync_list(2);
    assert!(
        files.contains(&"home/.codex/sessions/r.jsonl".to_string()),
        "{files:?}"
    );
    assert!(
        files.contains(&"home/.claude/projects/-w/a.jsonl".to_string()),
        "{files:?}"
    );
    assert_eq!(meta(&env)["archive_target"]["host"], "otherhost");
}

#[test]
fn local_receiver_config_content_change_repushes_stores_roots_and_transcripts() {
    let env = PushEnv::new();
    let home = env.home();
    let store = env.file(".gemini/antigravity/conversations/a.db", "archive-only-db");
    let transcript = env.file(".claude/projects/-w/a.jsonl", "{}\n");
    let mut archive_only = source(&store, &home, "sqlite", 1000, None);
    archive_only["role"] = json!("archive_only");
    env.set_inventory(json!([
        agent(
            "antigravity",
            true,
            json!([home.join(".gemini/antigravity")]),
            vec![archive_only]
        ),
        agent(
            "claude_code",
            true,
            json!([home.join(".claude/projects")]),
            vec![source(&transcript, &home, "file", 1000, None)]
        ),
    ]));
    let config = env.root().join("receiver.toml");
    let config_arg = config.to_str().unwrap();
    let first_config = "nas_root = \"/nas/one\"\nstate_dir = \"/state/one\"\n";
    write(&config, first_config);
    let first_hash = format!("{:x}", Sha256::digest(first_config.as_bytes()));

    let output = env.run(&[("SESS_ARCHIVE_CONFIG", config_arg)]);
    assert!(output.status.success(), "{}", stderr(&output));
    assert_eq!(env.rsync_runs(), 1);
    assert_eq!(env.sqlite_calls().len(), 1);
    assert_eq!(
        meta(&env)["archive_target"]["archive_config_sha256"],
        first_hash
    );
    assert_eq!(
        env.sqlite_state()[store.to_str().unwrap()]["archive_config_sha256"],
        first_hash
    );

    let output = env.run(&[("SESS_ARCHIVE_CONFIG", config_arg)]);
    assert!(output.status.success(), "{}", stderr(&output));
    assert_eq!(env.rsync_runs(), 1);
    assert_eq!(env.sqlite_calls().len(), 1);

    // Editing the receiver config bytes alone invalidates the target stamp.
    let second_config = "nas_root = \"/nas/two\"\nstate_dir = \"/state/two\"\n";
    write(&config, second_config);
    let second_hash = format!("{:x}", Sha256::digest(second_config.as_bytes()));
    let output = env.run(&[("SESS_ARCHIVE_CONFIG", config_arg)]);
    assert!(output.status.success(), "{}", stderr(&output));
    assert_eq!(env.rsync_runs(), 2);
    let files = env.rsync_list(1);
    assert!(
        files.contains(&".sess-meta/roots.json".to_string()),
        "{files:?}"
    );
    assert!(
        files.contains(&"home/.claude/projects/-w/a.jsonl".to_string()),
        "{files:?}"
    );
    assert_eq!(env.sqlite_calls().len(), 2);
    assert_eq!(
        meta(&env)["archive_target"]["archive_config_sha256"],
        second_hash
    );
    assert_eq!(
        env.sqlite_state()[store.to_str().unwrap()]["archive_config_sha256"],
        second_hash
    );
}

#[test]
fn local_receiver_storage_change_repushes_stores_roots_and_transcripts() {
    let env = PushEnv::new();
    let home = env.home();
    let store = env.file(".gemini/antigravity/conversations/a.db", "archive-only-db");
    let transcript = env.file(".claude/projects/-w/a.jsonl", "{}\n");
    let mut archive_only = source(&store, &home, "sqlite", 1000, None);
    archive_only["role"] = json!("archive_only");
    env.set_inventory(json!([
        agent(
            "antigravity",
            true,
            json!([home.join(".gemini/antigravity")]),
            vec![archive_only]
        ),
        agent(
            "claude_code",
            true,
            json!([home.join(".claude/projects")]),
            vec![source(&transcript, &home, "file", 1000, None)]
        ),
    ]));

    let output = env.run(&[]);
    assert!(output.status.success(), "{}", stderr(&output));
    assert_eq!(env.rsync_runs(), 1);
    assert_eq!(env.sqlite_calls().len(), 1);
    let meta: Value = serde_json::from_str(&read(&env.state().join("meta.json"))).unwrap();
    let target = &meta["archive_target"];
    assert_eq!(target["archive_state_dir"], "");
    assert_eq!(target["archive_nas_root"], "");
    assert_eq!(target["archive_nas_mount"], "");
    assert_eq!(target["archive_config"], "");

    // Nothing changed: no rsync and no SQLite refresh.
    let output = env.run(&[]);
    assert!(output.status.success(), "{}", stderr(&output));
    assert_eq!(env.rsync_runs(), 1);
    assert_eq!(env.sqlite_calls().len(), 1);

    // Changing the local receiver's state destination invalidates every
    // stamp, including the slow archive-only SQLite store.
    let state = env.root().join("receiver-state");
    let state_arg = format!("{}/./", state.display());
    let state_norm = state.to_string_lossy().into_owned();
    let output = env.run(&[("SESS_ARCHIVE_STATE_DIR", &state_arg)]);
    assert!(output.status.success(), "{}", stderr(&output));
    assert_eq!(env.rsync_runs(), 2);
    let files = env.rsync_list(1);
    assert!(
        files.contains(&".sess-meta/roots.json".to_string()),
        "{files:?}"
    );
    assert!(
        files.contains(&"home/.claude/projects/-w/a.jsonl".to_string()),
        "{files:?}"
    );
    assert_eq!(env.sqlite_calls().len(), 2);
    let meta: Value = serde_json::from_str(&read(&env.state().join("meta.json"))).unwrap();
    assert_eq!(meta["archive_target"]["archive_state_dir"], state_norm);
    let entry = &env.sqlite_state()[store.to_str().unwrap()];
    assert_eq!(entry["archive_state_dir"], state_norm);

    // A repeated run with the same destination is idle again.
    let output = env.run(&[("SESS_ARCHIVE_STATE_DIR", &state_arg)]);
    assert!(output.status.success(), "{}", stderr(&output));
    assert_eq!(env.rsync_runs(), 2);
    assert_eq!(env.sqlite_calls().len(), 2);

    // Changing the NAS root triggers the same re-send.
    let nas_root = env.root().join("receiver-nas");
    let nas_root_arg = nas_root.to_string_lossy().into_owned();
    let output = env.run(&[
        ("SESS_ARCHIVE_STATE_DIR", &state_arg),
        ("SESS_ARCHIVE_NAS_ROOT", &nas_root_arg),
    ]);
    assert!(output.status.success(), "{}", stderr(&output));
    assert_eq!(env.rsync_runs(), 3);
    let files = env.rsync_list(2);
    assert!(
        files.contains(&".sess-meta/roots.json".to_string()),
        "{files:?}"
    );
    assert!(
        files.contains(&"home/.claude/projects/-w/a.jsonl".to_string()),
        "{files:?}"
    );
    assert_eq!(env.sqlite_calls().len(), 3);
    let entry = &env.sqlite_state()[store.to_str().unwrap()];
    assert_eq!(entry["archive_nas_root"], nas_root_arg);

    // Mount and receiver config are part of the same identity too.
    let nas_mount = env.root().join("receiver-mount");
    let config = env.root().join("receiver.toml");
    let output = env.run(&[
        ("SESS_ARCHIVE_STATE_DIR", &state_arg),
        ("SESS_ARCHIVE_NAS_ROOT", &nas_root_arg),
        ("SESS_ARCHIVE_NAS_MOUNT", nas_mount.to_str().unwrap()),
        ("SESS_ARCHIVE_CONFIG", config.to_str().unwrap()),
    ]);
    assert!(output.status.success(), "{}", stderr(&output));
    assert_eq!(env.rsync_runs(), 4);
    assert_eq!(env.sqlite_calls().len(), 4);
    let meta: Value = serde_json::from_str(&read(&env.state().join("meta.json"))).unwrap();
    assert_eq!(
        meta["archive_target"]["archive_nas_mount"],
        nas_mount.to_str().unwrap()
    );
    assert_eq!(
        meta["archive_target"]["archive_config"],
        config.to_str().unwrap()
    );
}

#[test]
fn push_rsh_runs_ssh_with_the_dedicated_key_only() {
    let temp = TempDir::new().unwrap();
    let fake_ssh = temp.path().join("ssh");
    let log = temp.path().join("ssh.args");
    write_exe(
        &fake_ssh,
        &format!("#!/bin/sh\nprintf '%s\\n' \"$@\" > '{}'\n", log.display()),
    );
    let output = Command::new(contrib("sess-push-rsh"))
        .args(["-e", "none", "--", "shuv@hub", "sqlite3_rsync", "--replica"])
        .env_clear()
        .env("PATH", "/usr/bin:/bin")
        .env("SESS_PUSH_RSH_MODE", "ssh")
        .env("SESS_PUSH_SSH_BIN", &fake_ssh)
        .env("SESS_PUSH_SSH_KEY", "/keys/push key")
        .output()
        .unwrap();
    assert!(output.status.success(), "{}", stderr(&output));
    assert_eq!(
        read(&log).lines().collect::<Vec<_>>(),
        [
            "-i",
            "/keys/push key",
            "-o",
            "BatchMode=yes",
            "-o",
            "ConnectTimeout=15",
            "-o",
            "IdentitiesOnly=yes",
            "-e",
            "none",
            "--",
            "shuv@hub",
            "sqlite3_rsync",
            "--replica"
        ]
    );
}

/// Real rsync and sqlite3_rsync, with a stand-in for ssh that runs the remote
/// command in a local directory, so the flags are checked by the real tools.
#[test]
fn push_round_trips_through_real_rsync_and_sqlite3_rsync() {
    if !(have("rsync") && have("sqlite3_rsync") && have("sqlite3") && have("python3")) {
        eprintln!("skipping: rsync, sqlite3_rsync, sqlite3 or python3 is not installed");
        return;
    }
    let env = PushEnv::new();
    for tool in ["rsync", "sqlite3_rsync"] {
        fs::remove_file(env.bin().join(tool)).unwrap();
    }
    let dest = env.root().join("hub");
    fs::create_dir_all(&dest).unwrap();
    let fake_ssh = env.root().join("ssh dir/fake-ssh");
    write_exe(
        &fake_ssh,
        &format!(
            r#"#!/bin/sh
while [ $# -gt 0 ]; do case "$1" in -e) shift 2 ;; --) shift ;; -*) shift ;; *) break ;; esac; done
shift
cd '{}' || exit 1
for a in "$@"; do case "$a" in home/*.db) mkdir -p "$(dirname "$a")" ;; esac; done
exec sh -c "$*"
"#,
            dest.display()
        ),
    );
    let home = env.home();
    let transcript = env.file(".claude/projects/-a b/s1.jsonl", "one\n");
    let db = home.join(".local/share/opencode/opencode.db");
    fs::create_dir_all(db.parent().unwrap()).unwrap();
    let sql = |path: &Path, sql: &str| {
        let output = Command::new("sqlite3").arg(path).arg(sql).output().unwrap();
        assert!(output.status.success(), "{}", stderr(&output));
        String::from_utf8(output.stdout).unwrap()
    };
    sql(
        &db,
        "PRAGMA journal_mode=WAL; CREATE TABLE t(x); INSERT INTO t VALUES (42);",
    );
    let inventory = || {
        let mtime = |path: &Path| {
            fs::metadata(path)
                .unwrap()
                .modified()
                .unwrap()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_millis() as i64
        };
        env.set_inventory(json!([
            agent(
                "claude_code",
                true,
                json!([home.join(".claude")]),
                vec![source(&transcript, &home, "file", mtime(&transcript), None)]
            ),
            agent(
                "opencode",
                true,
                json!([home.join(".local/share/opencode")]),
                vec![source(&db, &home, "sqlite", mtime(&db), None)]
            ),
        ]));
    };
    let rsh = fake_ssh.to_str().unwrap();

    inventory();
    let output = env.run(&[("SESS_PUSH_RSH", rsh)]);
    assert!(output.status.success(), "{}", stderr(&output));
    assert_eq!(
        read(&dest.join("home/.claude/projects/-a b/s1.jsonl")),
        "one\n"
    );
    let roots: Value = serde_json::from_str(&read(&dest.join(".sess-meta/roots.json"))).unwrap();
    assert_eq!(roots["host"], "testhost");
    let replica = dest.join("home/.local/share/opencode/opencode.db");
    assert_eq!(sql(&replica, "SELECT x FROM t;").trim(), "42");

    write(&transcript, "two\n");
    inventory();
    let output = env.run(&[("SESS_PUSH_RSH", rsh)]);
    assert!(output.status.success(), "{}", stderr(&output));
    assert_eq!(
        read(&dest.join("home/.claude/projects/-a b/s1.jsonl")),
        "two\n"
    );
    let versions: Vec<_> = fs::read_dir(dest.join("versions"))
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .collect();
    assert_eq!(versions.len(), 1);
    assert_eq!(
        read(&versions[0].join("home/.claude/projects/-a b/s1.jsonl")),
        "one\n"
    );
}

/// The hub's replica tree, stub receiver/borg and real `flock`.
struct BackupEnv {
    temp: TempDir,
}

impl BackupEnv {
    fn new() -> Self {
        let env = Self {
            temp: TempDir::new().unwrap(),
        };
        write_exe(
            &env.bin().join("sess-archive-receive"),
            r#"#!/bin/sh
printf '%s\n' "$*" >> "$STUB_LOG/receive.calls"
exit "${GUARD_EXIT:-0}"
"#,
        );
        write_exe(
            &env.bin().join("borg"),
            r#"#!/bin/sh
printf '%s|%s\n' "$PWD" "$*" >> "$STUB_LOG/borg.calls"
if [ "$1" = create ]; then find . -type f | sort > "$STUB_LOG/borg.files"; fi
exit "${BORG_EXIT:-0}"
"#,
        );
        fs::create_dir_all(env.root().join("log")).unwrap();
        fs::create_dir_all(env.tmp()).unwrap();
        fs::create_dir_all(env.repo()).unwrap();
        env
    }

    fn root(&self) -> &Path {
        self.temp.path()
    }
    fn bin(&self) -> PathBuf {
        self.root().join("bin")
    }
    fn state(&self) -> PathBuf {
        self.root().join("state")
    }
    fn tmp(&self) -> PathBuf {
        self.state().join("tmp")
    }
    fn repo(&self) -> PathBuf {
        self.root().join("nas/sess-archive/sqlite-borg")
    }
    fn log(&self, name: &str) -> String {
        read(&self.root().join("log").join(name))
    }

    fn replica(&self, host: &str, rel: &str) -> PathBuf {
        let path = self.state().join("replica").join(host).join(rel);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        let output = Command::new("sqlite3")
            .arg(&path)
            .arg("CREATE TABLE t(x); INSERT INTO t VALUES (1);")
            .output()
            .unwrap();
        assert!(output.status.success(), "{}", stderr(&output));
        path
    }

    fn command(&self, extra: &[(&str, &str)]) -> Command {
        let mut command = Command::new("bash");
        command
            .arg(contrib("sess-sqlite-backup"))
            .env_clear()
            .env(
                "PATH",
                format!("{}:/usr/bin:/bin:/usr/local/bin", self.bin().display()),
            )
            .env("STUB_LOG", self.root().join("log"))
            .env("SESS_ARCHIVE_STATE_DIR", self.state())
            .env("SESS_ARCHIVE_NAS_MOUNT", self.root().join("nas"))
            .env("SESS_SQLITE_BORG_REPO", self.repo());
        for (key, value) in extra {
            command.env(key, value);
        }
        command
    }

    fn run(&self, extra: &[(&str, &str)]) -> Output {
        self.command(extra).output().unwrap()
    }

    fn tmp_is_empty(&self) -> bool {
        fs::read_dir(self.tmp()).unwrap().next().is_none()
    }
}

fn backup_tools_present() -> bool {
    let ok = have("flock") && have("sqlite3");
    if !ok {
        eprintln!("skipping: flock or sqlite3 is not installed");
    }
    ok
}

#[test]
fn sqlite_backup_fails_closed_when_nas_guard_fails() {
    if !backup_tools_present() {
        return;
    }
    let env = BackupEnv::new();
    env.replica("shuvbot", "home/.local/share/opencode/opencode.db");
    let output = env.run(&[("GUARD_EXIT", "1")]);
    assert!(!output.status.success());
    assert!(stderr(&output).contains("NAS guard failed"));
    assert_eq!(env.log("receive.calls").trim(), "check-nas-guard");
    assert!(env.log("borg.calls").is_empty());
    assert!(env.tmp_is_empty());
}

#[test]
fn sqlite_backup_copies_checks_archives_prunes_and_cleans_up() {
    if !backup_tools_present() {
        return;
    }
    let env = BackupEnv::new();
    env.replica("shuvbot", "home/.local/share/opencode/opencode.db");
    env.replica("shuvmbp", "home/.cursor/store.db");
    // An operator's sqliterc must not change what quick_check prints.
    let rc = env.root().join("rc");
    write(&rc.join(".sqliterc"), ".headers on\n");
    write(&rc.join(".config/sqlite3/sqliterc"), ".headers on\n");
    write(&rc.join("xdg/sqlite3/sqliterc"), ".headers on\n");
    // Reached through a symlinked mount, borg still gets the resolved path.
    let mount_link = env.root().join("nas-link");
    std::os::unix::fs::symlink(env.root().join("nas"), &mount_link).unwrap();
    let repo_via_link = mount_link.join("sess-archive/sqlite-borg");
    let output = env.run(&[
        ("HOME", rc.to_str().unwrap()),
        ("XDG_CONFIG_HOME", rc.join("xdg").to_str().unwrap()),
        ("SESS_ARCHIVE_NAS_MOUNT", mount_link.to_str().unwrap()),
        ("SESS_SQLITE_BORG_REPO", repo_via_link.to_str().unwrap()),
    ]);
    assert!(output.status.success(), "{}", stderr(&output));

    assert_eq!(
        env.log("receive.calls").lines().collect::<Vec<_>>(),
        ["check-nas-guard", "check-nas-guard"]
    );
    assert_eq!(
        env.log("borg.files").lines().collect::<Vec<_>>(),
        [
            "./shuvbot/home/.local/share/opencode/opencode.db",
            "./shuvmbp/home/.cursor/store.db"
        ]
    );
    let calls: Vec<String> = env.log("borg.calls").lines().map(str::to_owned).collect();
    assert_eq!(calls.len(), 2, "{calls:?}");
    let (create_dir, create) = calls[0].split_once('|').unwrap();
    assert!(Path::new(create_dir).starts_with(env.tmp()), "{create_dir}");
    let repo = fs::canonicalize(env.repo()).unwrap().display().to_string();
    let prefix = format!("create --stats --compression zstd,3 {repo}::sqlite-");
    assert!(
        create.starts_with(&prefix) && create.ends_with(" ."),
        "{create}"
    );
    assert_eq!(
        calls[1].split_once('|').unwrap().1,
        format!("prune --keep-hourly=168 --keep-daily=90 --keep-weekly=-1 {repo}")
    );
    assert!(env.tmp_is_empty());
}

#[test]
fn sqlite_backup_aborts_on_failed_quick_check_or_borg_and_cleans_up() {
    if !backup_tools_present() {
        return;
    }
    let env = BackupEnv::new();
    env.replica("shuvbot", "home/a.db");
    // Wrap the real sqlite3 so the copy happens but quick_check reports damage.
    write_exe(
        &env.bin().join("sqlite3"),
        r#"#!/bin/sh
for last; do :; done
case "$last" in "PRAGMA quick_check;") echo "*** in database main ***"; exit 0 ;; esac
exec env PATH=/usr/bin:/bin:/usr/local/bin sqlite3 "$@"
"#,
    );
    let output = env.run(&[]);
    assert!(!output.status.success());
    assert!(
        stderr(&output).contains("quick_check failed"),
        "{}",
        stderr(&output)
    );
    assert!(env.log("borg.calls").is_empty());
    assert!(env.tmp_is_empty());
    fs::remove_file(env.bin().join("sqlite3")).unwrap();

    let output = env.run(&[("BORG_EXIT", "2")]);
    assert!(!output.status.success());
    assert!(stderr(&output).contains("borg create failed"));
    assert_eq!(env.log("borg.calls").lines().count(), 1, "no prune");
    assert!(env.tmp_is_empty());
}

#[test]
fn sqlite_backup_waits_for_the_host_receiver_lock() {
    if !backup_tools_present() {
        return;
    }
    let env = BackupEnv::new();
    env.replica("shuvbot", "home/a.db");
    let lock = env.state().join("locks/shuvbot.lock");
    fs::create_dir_all(lock.parent().unwrap()).unwrap();
    let ready = env.root().join("held");
    let mut holder = Command::new("flock")
        .arg(&lock)
        .args(["sh", "-c"])
        .arg(format!(": > '{}'; sleep 3", ready.display()))
        .spawn()
        .unwrap();
    wait_for(&ready);
    let output = env.run(&[("SESS_SQLITE_LOCK_WAIT", "1")]);
    holder.wait().unwrap();
    assert!(!output.status.success());
    assert!(stderr(&output).contains("backup of"), "{}", stderr(&output));
    assert!(env.log("borg.calls").is_empty());
    assert!(env.tmp_is_empty());
}

#[test]
fn sqlite_backup_refuses_repositories_outside_the_archive_root() {
    let env = BackupEnv::new();
    let nas = env.root().join("nas");
    for repo in [
        "/mnt/nas/Backups/borg/archlinux".to_owned(),
        "relative/sqlite-borg".to_owned(),
        format!("{}/sess-archive/../borg", nas.display()),
        format!("{}/sess-archive", nas.display()),
    ] {
        let output = env.run(&[("SESS_SQLITE_BORG_REPO", &repo)]);
        assert_eq!(output.status.code(), Some(2), "{repo}: {}", stderr(&output));
    }
    assert!(
        env.log("receive.calls").is_empty(),
        "refused before the guard"
    );

    // Lexically inside, but a symlink that resolves elsewhere.
    let elsewhere = env.root().join("elsewhere");
    fs::create_dir_all(&elsewhere).unwrap();
    let escape = nas.join("sess-archive/escape");
    std::os::unix::fs::symlink(&elsewhere, &escape).unwrap();
    let output = env.run(&[("SESS_SQLITE_BORG_REPO", escape.to_str().unwrap())]);
    assert_eq!(output.status.code(), Some(2), "{}", stderr(&output));
    assert!(
        stderr(&output).contains("resolves to"),
        "{}",
        stderr(&output)
    );
    assert!(env.log("borg.calls").is_empty());
}

#[test]
fn target_switch_incomplete_then_complete_restores_from_target_b() {
    if !(have("rsync") && have("sqlite3_rsync") && have("sqlite3") && have("python3")) {
        eprintln!("skipping: rsync, sqlite3_rsync, sqlite3 or python3 is not installed");
        return;
    }
    let env = PushEnv::new();
    for tool in ["rsync", "sqlite3_rsync"] {
        fs::remove_file(env.bin().join(tool)).unwrap();
    }
    let home = env.home();
    let dest = env.root().join("hub");
    fs::create_dir_all(dest.join("targethost-a")).unwrap();
    fs::create_dir_all(dest.join("targethost-b")).unwrap();
    let fake_ssh = env.root().join("ssh dir/fake-ssh");
    write_exe(
        &fake_ssh,
        &format!(
            r#"#!/bin/sh
while [ $# -gt 0 ]; do case "$1" in -e) shift 2 ;; --) shift ;; -*) shift ;; *) break ;; esac; done
shift
cd '{}'/"$SESS_PUSH_HOST" || exit 1
for a in "$@"; do case "$a" in home/*.db) mkdir -p "$(dirname "$a")" ;; esac; done
exec sh -c "$*"
"#,
            dest.display()
        ),
    );
    let rsh = fake_ssh.to_str().unwrap();
    let transcript = env.file(".claude/projects/-w/a.jsonl", "transcript from A and B\n");
    let codex = env.file(".codex/sessions/r.jsonl", "codex transcript payload\n");
    let store = home.join(".gemini/antigravity/conversations/a.db");
    fs::create_dir_all(store.parent().unwrap()).unwrap();
    let sql = |path: &Path, statement: &str| {
        let output = Command::new("sqlite3")
            .arg(path)
            .arg(statement)
            .output()
            .unwrap();
        assert!(output.status.success(), "{}", stderr(&output));
        String::from_utf8(output.stdout).unwrap()
    };
    sql(&store, "CREATE TABLE t(x); INSERT INTO t VALUES (7);");
    let inventory = |codex_incomplete: bool| {
        let mtime = |path: &Path| {
            fs::metadata(path)
                .unwrap()
                .modified()
                .unwrap()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_millis() as i64
        };
        let mut archive_only = source(&store, &home, "sqlite", mtime(&store), None);
        archive_only["role"] = json!("archive_only");
        let mut codex_agent = agent(
            "codex",
            !codex_incomplete,
            json!([home.join(".codex")]),
            vec![source(&codex, &home, "file", mtime(&codex), None)],
        );
        if codex_incomplete {
            codex_agent["error"] = json!("permission denied");
        }
        env.set_inventory(json!([
            agent(
                "claude_code",
                true,
                json!([home.join(".claude/projects")]),
                vec![source(&transcript, &home, "file", mtime(&transcript), None)]
            ),
            agent(
                "antigravity",
                true,
                json!([home.join(".gemini/antigravity")]),
                vec![archive_only]
            ),
            codex_agent,
        ]));
    };

    // Initial push to target A.
    inventory(false);
    let output = env.run(&[("SESS_PUSH_RSH", rsh), ("SESS_PUSH_HOST", "targethost-a")]);
    assert!(output.status.success(), "{}", stderr(&output));
    let dest_a = dest.join("targethost-a");
    assert_eq!(
        read(&dest_a.join("home/.claude/projects/-w/a.jsonl")),
        "transcript from A and B\n"
    );
    assert_eq!(
        read(&dest_a.join("home/.codex/sessions/r.jsonl")),
        "codex transcript payload\n"
    );
    assert_eq!(
        sql(
            &dest_a.join("home/.gemini/antigravity/conversations/a.db"),
            "SELECT x FROM t;"
        )
        .trim(),
        "7"
    );
    let roots_a: Value =
        serde_json::from_str(&read(&dest_a.join(".sess-meta/roots.json"))).unwrap();
    assert_eq!(roots_a["host"], "targethost-a");
    let target_a = meta(&env)["archive_target"].clone();
    let files_state_a = read(&env.state().join("files-state.json"));
    let sqlite_state_a = read(&env.state().join("sqlite-state.json"));
    let roots_state_a = read(&env.state().join("roots.json"));

    // Switch to target B with an incomplete inventory: B stays pending and
    // target A's state is not committed.
    inventory(true);
    let output = env.run(&[("SESS_PUSH_RSH", rsh), ("SESS_PUSH_HOST", "targethost-b")]);
    assert_eq!(output.status.code(), Some(3), "{}", stderr(&output));
    assert_eq!(
        meta(&env)["archive_target"],
        target_a,
        "target B remains pending after an incomplete switch"
    );
    assert_eq!(
        read(&env.state().join("files-state.json")),
        files_state_a,
        "target A file stamps stay intact"
    );
    assert_eq!(
        read(&env.state().join("sqlite-state.json")),
        sqlite_state_a,
        "target A SQLite stamps stay intact"
    );
    assert_eq!(
        read(&env.state().join("roots.json")),
        roots_state_a,
        "target A roots state stays intact"
    );
    let dest_b = dest.join("targethost-b");
    assert!(
        !dest_b.join("home/.codex/sessions/r.jsonl").exists(),
        "the incomplete agent is not pushed to B yet"
    );

    // Recover a complete inventory on B: every unchanged transcript, roots,
    // and the archive-only SQLite store arrive at B.
    inventory(false);
    let output = env.run(&[("SESS_PUSH_RSH", rsh), ("SESS_PUSH_HOST", "targethost-b")]);
    assert!(output.status.success(), "{}", stderr(&output));
    assert_eq!(meta(&env)["archive_target"]["host"], "targethost-b");
    assert_eq!(
        read(&dest_b.join("home/.claude/projects/-w/a.jsonl")),
        "transcript from A and B\n"
    );
    assert_eq!(
        read(&dest_b.join("home/.codex/sessions/r.jsonl")),
        "codex transcript payload\n"
    );
    let roots_b: Value =
        serde_json::from_str(&read(&dest_b.join(".sess-meta/roots.json"))).unwrap();
    assert_eq!(roots_b["host"], "targethost-b");
    assert_eq!(
        sql(
            &dest_b.join("home/.gemini/antigravity/conversations/a.db"),
            "SELECT x FROM t;"
        )
        .trim(),
        "7"
    );

    // Verify and restore the transcript contents from target B.
    let b_transcript = read(&dest_b.join("home/.claude/projects/-w/a.jsonl"));
    assert_eq!(b_transcript, "transcript from A and B\n");
    fs::remove_file(&transcript).unwrap();
    fs::copy(dest_b.join("home/.claude/projects/-w/a.jsonl"), &transcript).unwrap();
    assert_eq!(read(&transcript), "transcript from A and B\n");
}
