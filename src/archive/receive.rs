use super::{
    HostLock, Layout, ensure_contained,
    guard::NasGuard,
    reconcile,
    ssh_cmd::{self, Transfer},
    valid_host,
};
use anyhow::{Result, bail};
use std::{
    collections::HashSet,
    fs,
    process::{Command, Stdio},
};
use walkdir::WalkDir;

pub fn dispatch(layout: &Layout, guard: &dyn NasGuard, host: &str, original: &str) -> Result<()> {
    if !valid_host(host) {
        bail!("invalid host");
    }
    let transfer = ssh_cmd::parse(original)?;
    guard.check()?;
    let _lock = HostLock::take(&layout.state, host)?;
    match transfer {
        Transfer::Rsync { args } => rsync(layout, guard, host, &args),
        Transfer::Sqlite {
            flags,
            origin,
            path,
        } => sqlite(layout, guard, host, &flags, &origin, &path),
    }
}
fn rsync(layout: &Layout, guard: &dyn NasGuard, host: &str, args: &[String]) -> Result<()> {
    let root = layout.raw(host);
    fs::create_dir_all(&root)?;
    if fs::symlink_metadata(layout.nas_root.join("raw"))?
        .file_type()
        .is_symlink()
        || fs::symlink_metadata(&root)?.file_type().is_symlink()
    {
        bail!("raw host directory symlink rejected");
    }
    if !root
        .canonicalize()?
        .starts_with(layout.nas_root.canonicalize()?)
    {
        bail!("raw host root escapes NAS archive");
    }
    let logfile = format!(".sess-xfer-{}.log", uuid::Uuid::new_v4());
    let dot = args
        .iter()
        .position(|x| x == ".")
        .ok_or_else(|| anyhow::anyhow!("missing rsync dot"))?;
    let mut injected = args.to_vec();
    injected.insert(dot, format!("--log-file={logfile}"));
    let command = format!("rsync --server {}", injected.join(" "));
    let backup = args
        .iter()
        .find_map(|x| x.strip_prefix("--backup-dir=").map(str::to_owned))
        .or_else(|| {
            args.windows(2)
                .find(|w| w[0] == "--backup-dir")
                .map(|w| w[1].clone())
        });
    if let Some(dir) = &backup {
        let path = root.join(dir);
        if path.exists()
            && WalkDir::new(&path)
                .follow_links(false)
                .into_iter()
                .nth(1)
                .is_some()
        {
            bail!("backup directory already populated");
        }
    }
    let mut child = Command::new("/usr/bin/rrsync")
        .args(["-wo", "-no-del", "-munge", "-no-lock"])
        .arg(&root)
        .env("SSH_ORIGINAL_COMMAND", command)
        .stdin(Stdio::inherit())
        .stdout(Stdio::inherit())
        .stderr(Stdio::inherit())
        .spawn()?;
    let status = child.wait()?;
    let logpath = root.join(&logfile);
    let log = fs::read_to_string(&logpath);
    let _ = fs::remove_file(&logpath);
    if !status.success() {
        bail!("rrsync failed: {status}");
    }
    let log = log?;
    guard.check()?;
    let mut files = HashSet::new();
    for line in log.lines() {
        let Some((_, body)) = line.split_once("] ") else {
            continue;
        };
        if body.starts_with(">f") || body.starts_with("<f") {
            let (_, path) = body
                .split_once(' ')
                .ok_or_else(|| anyhow::anyhow!("invalid transfer log"))?;
            if path != ".sess-meta/roots.json" && !super::valid_rel(path) {
                bail!("invalid transferred path");
            }
            files.insert(path.to_owned());
        }
    }
    // The backup directory contains displaced versions; hash every regular object there.
    if let Some(backup) = backup {
        let dir = root.join(&backup);
        if dir.exists() {
            for entry in WalkDir::new(&dir).follow_links(false) {
                let entry = entry?;
                if !entry.file_type().is_file() {
                    continue;
                }
                let rel = entry
                    .path()
                    .strip_prefix(&root)?
                    .to_str()
                    .ok_or_else(|| anyhow::anyhow!("bad path"))?;
                guard.check()?;
                let r = reconcile::record(layout, host, rel, false, "rsync")?;
                reconcile::publish(layout, &r)?;
            }
        }
    }
    for path in files {
        if path == ".sess-meta/roots.json" {
            super::view::roots(layout, host)?;
            continue;
        }
        guard.check()?;
        let r = reconcile::record(layout, host, &path, false, "rsync")?;
        reconcile::publish(layout, &r)?;
    }
    Ok(())
}
fn sqlite(
    layout: &Layout,
    guard: &dyn NasGuard,
    host: &str,
    flags: &[String],
    origin: &str,
    path: &str,
) -> Result<()> {
    let root = layout.replica(host);
    fs::create_dir_all(&root)?;
    let target = root.join(path);
    fs::create_dir_all(target.parent().unwrap())?;
    ensure_contained(&root, &target)?;
    if target
        .symlink_metadata()
        .is_ok_and(|m| m.file_type().is_symlink())
    {
        bail!("replica symlink rejected");
    }
    let status = Command::new("/usr/bin/sqlite3_rsync")
        .arg("--replica")
        .args(flags)
        .arg(origin)
        .arg(&target)
        .stdin(Stdio::inherit())
        .stdout(Stdio::inherit())
        .stderr(Stdio::inherit())
        .status()?;
    if !status.success() {
        bail!("sqlite3_rsync failed: {status}");
    }
    guard.check()?;
    guard.check()?;
    let r = reconcile::record(layout, host, path, true, "sqlite3_rsync")?;
    reconcile::publish(layout, &r)
}
