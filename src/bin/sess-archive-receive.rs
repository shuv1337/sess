use anyhow::{Result, bail};
use session_search::archive::{
    Layout,
    guard::{FindmntNasGuard, NasGuard},
    receive, reconcile, ssh_cmd,
};
use std::{env, path::PathBuf};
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
fn run() -> Result<()> {
    let args: Vec<_> = env::args().skip(1).collect();
    let mount = PathBuf::from(
        env::var("SESS_ARCHIVE_NAS_MOUNT").unwrap_or_else(|_| "/mnt/nas/Backups".into()),
    );
    let archive = mount.join("sess-archive");
    let state = PathBuf::from(
        env::var("SESS_ARCHIVE_STATE_DIR").unwrap_or_else(|_| "/var/lib/sess-archive".into()),
    );
    let layout = Layout {
        nas_mount: mount.clone(),
        nas_root: archive.clone(),
        state,
    };
    let mut guard = FindmntNasGuard::new(&mount, &archive);
    if let Ok(v) = env::var("SESS_ARCHIVE_EXPECTED_SOURCE") {
        guard.source = v;
    }
    if let Ok(v) = env::var("SESS_ARCHIVE_EXPECTED_FSTYPE") {
        guard.fstype = v;
    }
    if let Ok(v) = env::var("SESS_ARCHIVE_EXPECTED_MARKER") {
        guard.marker = v;
    }
    match args.as_slice() {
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
            if env::var_os("SSH_CONNECTION").is_some() || env::var_os("SSH_CLIENT").is_some() {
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
