use serde::Deserialize;
use session_search::archive::{
    Layout,
    fetch::{self, FetchError},
    guard::FindmntNasGuard,
};
use std::{
    env,
    path::{Path, PathBuf},
};

#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct Config {
    nas_mount: Option<PathBuf>,
    nas_root: Option<PathBuf>,
    state_dir: Option<PathBuf>,
    expected_source: Option<String>,
    expected_fstype: Option<String>,
    expected_marker: Option<String>,
}

fn load_config(path: &Path, required: bool) -> Result<Config, FetchError> {
    match std::fs::read_to_string(path) {
        Ok(text) => toml::from_str(&text).map_err(|_| FetchError::BadRequest),
        Err(e) if !required && e.kind() == std::io::ErrorKind::NotFound => Ok(Config::default()),
        Err(_) => Err(FetchError::BadRequest),
    }
}

fn run() -> Result<(), FetchError> {
    let args: Vec<_> = env::args_os().skip(1).collect();
    let (path, required) = match args.as_slice() {
        [] => (PathBuf::from("/etc/sess-archive/receiver.toml"), false),
        [flag, path] if flag == "--config" && !path.is_empty() => (PathBuf::from(path), true),
        _ => return Err(FetchError::BadRequest),
    };
    let cfg = load_config(&path, required)?;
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
    fetch::run(
        &layout,
        &guard,
        &mut std::io::stdin(),
        &mut std::io::stdout(),
    )
}

fn main() {
    if let Err(e) = run() {
        eprintln!("sess-archive-fetch: {}", e.category());
        std::process::exit(e.code());
    }
}
