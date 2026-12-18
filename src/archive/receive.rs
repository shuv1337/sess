use super::{
    HostLock, Layout, ensure_contained,
    guard::NasGuard,
    ledger, reconcile,
    ssh_cmd::{self, Transfer},
    valid_host, valid_rel, view,
};
use anyhow::{Result, bail};
use std::{
    fs,
    path::{Path, PathBuf},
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
struct Stage(PathBuf);
impl Drop for Stage {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}
pub(crate) fn safe_parent(root: &Path, rel: &Path) -> Result<()> {
    let mut path = root.to_path_buf();
    for c in rel.components() {
        if !matches!(c, std::path::Component::Normal(_)) {
            bail!("invalid parent");
        }
        path.push(c);
        match fs::symlink_metadata(&path) {
            Ok(m) if m.is_dir() => {}
            Ok(_) => bail!("non-directory archive ancestor"),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => fs::create_dir(&path)?,
            Err(e) => return Err(e.into()),
        }
    }
    Ok(())
}
/// Create `raw/<host>/` and refuse it when it is a symlink or escapes the NAS root.
pub(crate) fn raw_root(layout: &Layout, host: &str) -> Result<PathBuf> {
    let root = layout.raw(host);
    fs::create_dir_all(&root)?;
    if fs::symlink_metadata(layout.nas_root.join("raw"))?
        .file_type()
        .is_symlink()
        || fs::symlink_metadata(&root)?.file_type().is_symlink()
        || !root
            .canonicalize()?
            .starts_with(layout.nas_root.canonicalize()?)
    {
        bail!("raw host directory symlink or escape");
    }
    Ok(root)
}
fn valid_stage_dir(rel: &str) -> bool {
    rel == "home" || rel == "ext" || rel == ".sess-meta" || valid_rel(&format!("{rel}/file"))
}
fn rsync(layout: &Layout, guard: &dyn NasGuard, host: &str, args: &[String]) -> Result<()> {
    let root = raw_root(layout, host)?;
    let name = format!(".sess-stage-{}", uuid::Uuid::new_v4());
    let stage = root.join(name);
    fs::create_dir(&stage)?;
    let _cleanup = Stage(stage.clone());
    // The sender's backup flags are transport noise. Only the receiver may create versions.
    let dot = args
        .iter()
        .position(|x| x == ".")
        .ok_or_else(|| anyhow::anyhow!("missing rsync dot"))?;
    let mut server = Vec::new();
    let mut i = 0;
    while i < dot {
        let a = &args[i];
        if a == "--backup-dir" {
            i += 2;
            continue;
        }
        if a.starts_with("--backup-dir=") || a == "--backup" {
            i += 1;
            continue;
        }
        if let Some(cluster) = a.strip_prefix('-').filter(|_| !a.starts_with("--")) {
            let cleaned = if let Some((flags, capability)) = cluster.split_once('e') {
                format!("{}e{capability}", flags.replace('b', ""))
            } else {
                cluster.replace('b', "")
            };
            if !cleaned.is_empty() {
                server.push(format!("-{cleaned}"));
            }
            i += 1;
            continue;
        }
        server.push(a.clone());
        i += 1;
    }
    let mut command = vec!["rsync".to_owned(), "--server".to_owned()];
    command.extend(server);
    command.extend([
        "--munge-links".into(),
        format!("--compare-dest={}", root.display()),
        ".".into(),
        ".".into(),
    ]);
    let status = Command::new("/usr/bin/rsync")
        .current_dir(&stage)
        .args(&command[1..])
        .stdin(Stdio::inherit())
        .stdout(Stdio::inherit())
        .stderr(Stdio::inherit())
        .status()?;
    if !status.success() {
        bail!("rsync failed: {status}");
    }
    guard.check()?;
    let mut files = Vec::new();
    for entry in WalkDir::new(&stage).follow_links(false).into_iter().skip(1) {
        let entry = entry?;
        let rel = entry
            .path()
            .strip_prefix(&stage)?
            .to_str()
            .ok_or_else(|| anyhow::anyhow!("non-UTF-8 staged path"))?
            .to_owned();
        if entry.file_type().is_dir() {
            if !valid_stage_dir(&rel) {
                bail!("invalid staged directory");
            }
            continue;
        }
        if !entry.file_type().is_file() || !(valid_rel(&rel) || rel == ".sess-meta/roots.json") {
            bail!("invalid staged file");
        }
        files.push(rel);
    }
    let db = ledger::open(&layout.state)?;
    for rel in files {
        guard.check()?;
        let src = stage.join(&rel);
        let target = root.join(&rel);
        safe_parent(&root, Path::new(&rel).parent().unwrap())?;
        if let Ok(meta) = fs::symlink_metadata(&target) {
            if !meta.is_file() {
                bail!("non-file archive target");
            }
            let (old_sha, _) = super::hash_file(&root, &target)?;
            let (new_sha, _) = super::hash_file(&stage, &src)?;
            if old_sha == new_sha {
                fs::remove_file(src)?;
                continue;
            }
            if rel == ".sess-meta/roots.json" {
                fs::rename(&src, &target)?;
                continue;
            }
            let version = format!(
                "versions/{}-{}",
                chrono::Utc::now().format("%Y%m%dT%H%M%SZ"),
                uuid::Uuid::new_v4()
            );
            let dest = root.join(&version).join(&rel);
            safe_parent(&root, dest.parent().unwrap().strip_prefix(&root)?)?;
            fs::rename(&target, &dest)?;
            if rel != ".sess-meta/roots.json" {
                let physical = format!("{version}/{rel}");
                let old = reconcile::record(layout, host, &physical, false, "rsync")?;
                reconcile::publish_with_db(layout, &db, &old)?;
            }
        }
        fs::rename(&src, &target)?;
        if rel != ".sess-meta/roots.json" {
            let r = reconcile::record(layout, host, &rel, false, "rsync")?;
            reconcile::publish_with_db(layout, &db, &r)?;
        }
    }
    view::roots(layout, host)?;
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
    safe_parent(&root, Path::new(path).parent().unwrap())?;
    ensure_contained(&root, &target)?;
    for p in [
        target.clone(),
        PathBuf::from(format!("{}-wal", target.display())),
        PathBuf::from(format!("{}-shm", target.display())),
        PathBuf::from(format!("{}-journal", target.display())),
    ] {
        if fs::symlink_metadata(p).is_ok_and(|m| m.file_type().is_symlink()) {
            bail!("replica symlink rejected");
        }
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
    let db = ledger::open(&layout.state)?;
    let r = reconcile::record(layout, host, path, true, "sqlite3_rsync")?;
    reconcile::publish_with_db(layout, &db, &r)?;
    view::roots(layout, host)
}
