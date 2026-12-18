use anyhow::{Result, bail};
use serde::Deserialize;
use session_search::archive::{
    Layout,
    guard::{FindmntNasGuard, NasGuard},
    receive, reconcile, ssh_cmd,
};
use std::{
    env,
    path::{Path, PathBuf},
};
#[derive(Default, Deserialize)]
struct Config {
    nas_mount: Option<PathBuf>,
    nas_root: Option<PathBuf>,
    state_dir: Option<PathBuf>,
    expected_source: Option<String>,
    expected_fstype: Option<String>,
    expected_marker: Option<String>,
}
fn main() {
    if let Err(e) = run() {
        eprintln!("sess-archive-receive: {e:#}");
        std::process::exit(
            if e.to_string().contains("not allowed")
                || e.to_string().contains("invalid")
                || e.to_string().contains("rejected")
            {
                126
            } else {
                1
            },
        );
    }
}
fn load_config(path: &Path, required: bool) -> Result<Config> {
    match std::fs::read_to_string(path) {
        Ok(text) => Ok(toml::from_str(&text)?),
        Err(e) if !required && e.kind() == std::io::ErrorKind::NotFound => Ok(Config::default()),
        Err(e) => Err(e.into()),
    }
}
fn run() -> Result<()> {
    let all: Vec<_> = env::args().skip(1).collect();
    let (config_path, args, required) = if all.first().is_some_and(|s| s == "--config") {
        if all.len() < 3 {
            bail!("invalid --config invocation");
        }
        (PathBuf::from(&all[1]), &all[2..], true)
    } else {
        (
            PathBuf::from("/etc/sess-archive/receiver.toml"),
            all.as_slice(),
            false,
        )
    };
    let cfg = load_config(&config_path, required)?;
    let ssh = env::var_os("SSH_CONNECTION").is_some() || env::var_os("SSH_CLIENT").is_some();
    let value = |key: &str, configured: Option<String>, default: &str| -> String {
        if ssh {
            configured.unwrap_or_else(|| default.into())
        } else {
            env::var(key)
                .ok()
                .or(configured)
                .unwrap_or_else(|| default.into())
        }
    };
    let mount = PathBuf::from(value(
        "SESS_ARCHIVE_NAS_MOUNT",
        cfg.nas_mount.map(|v| v.to_string_lossy().into_owned()),
        "/mnt/nas/Backups",
    ));
    let archive = PathBuf::from(value(
        "SESS_ARCHIVE_NAS_ROOT",
        cfg.nas_root.map(|v| v.to_string_lossy().into_owned()),
        &mount.join("sess-archive").to_string_lossy(),
    ));
    let state = PathBuf::from(value(
        "SESS_ARCHIVE_STATE_DIR",
        cfg.state_dir.map(|v| v.to_string_lossy().into_owned()),
        "/var/lib/sess-archive",
    ));
    let layout = Layout {
        nas_mount: mount.clone(),
        nas_root: archive.clone(),
        state,
    };
    let mut guard = FindmntNasGuard::new(&mount, &archive);
    guard.source = value(
        "SESS_ARCHIVE_EXPECTED_SOURCE",
        cfg.expected_source,
        &guard.source,
    );
    guard.fstype = value(
        "SESS_ARCHIVE_EXPECTED_FSTYPE",
        cfg.expected_fstype,
        &guard.fstype,
    );
    guard.marker = value(
        "SESS_ARCHIVE_EXPECTED_MARKER",
        cfg.expected_marker,
        &guard.marker,
    );
    match args {
        [cmd] if cmd == "check-nas-guard" => guard.check(),
        [cmd, host] if cmd == "reconcile" => {
            reconcile::run(&layout, &guard, host)?;
            Ok(())
        }
        [cmd, host] if cmd == "receive" => {
            let original = env::var("SSH_ORIGINAL_COMMAND")?;
            ssh_cmd::parse(&original).map_err(|_| anyhow::anyhow!("rejected command"))?;
            receive::dispatch(&layout, &guard, host, &original)
        }
        [cmd, host, tail @ ..] if cmd == "--local-rsh" => {
            if ssh {
                bail!("local-rsh rejected under SSH");
            }
            let tail = if tail.len() >= 4 && tail[0] == "-e" && tail[1] == "none" && tail[2] == "--"
            {
                &tail[3..]
            } else {
                tail
            };
            let Some((_dummy, original)) = tail.split_first() else {
                bail!("invalid local-rsh invocation");
            };
            let original = original.join(" ");
            ssh_cmd::parse(&original).map_err(|_| anyhow::anyhow!("rejected command"))?;
            receive::dispatch(&layout, &guard, host, &original)
        }
        _ => bail!("command not allowed"),
    }
}
