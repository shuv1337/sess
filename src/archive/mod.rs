//! Hub archive ingestion. All paths crossing this boundary are validated here.
pub mod fetch;
pub mod guard;
pub mod import_recovery;
pub mod ledger;
pub mod receipt;
pub mod receive;
pub mod reconcile;
pub mod ssh_cmd;
pub mod view;

use anyhow::{Context, Result, bail};
use sha2::{Digest, Sha256};
use std::{
    fs::{self, File, OpenOptions},
    os::unix::{fs::OpenOptionsExt, io::AsRawFd},
    path::{Component, Path, PathBuf},
};

pub fn valid_host(host: &str) -> bool {
    let b = host.as_bytes();
    (1..=63).contains(&b.len())
        && (b[0].is_ascii_lowercase() || b[0].is_ascii_digit())
        && b.iter()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || *c == b'_' || *c == b'-')
}
pub fn valid_rel(s: &str) -> bool {
    if s.bytes().any(|c| c < 32 || c == 127 || c == b'\\') {
        return false;
    }
    let mut parts = s.split('/');
    let first = parts.next().unwrap_or("");
    let rest: Vec<_> = parts.collect();
    if rest.is_empty() || rest.iter().any(|p| p.is_empty() || *p == "." || *p == "..") {
        return false;
    }
    match first {
        "home" => true,
        "ext" => {
            rest.len() >= 2
                && !rest[0].is_empty()
                && rest[0]
                    .bytes()
                    .all(|c| c.is_ascii_alphanumeric() || c == b'_' || c == b'-')
        }
        _ => false,
    }
}
/// Prefix of the sibling temp files an import installs from.
pub const IMPORT_TMP_PREFIX: &str = ".sess-import-";
/// A sanitized Borg archive id, as used in `versions/recovered-<id>/`.
pub fn valid_archive_id(s: &str) -> bool {
    (1..=128).contains(&s.len())
        && !s.starts_with('.')
        && s.bytes()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'.' | b'_' | b'-'))
}
pub fn ensure_contained(root: &Path, path: &Path) -> Result<()> {
    if !path.starts_with(root) || path.components().any(|c| matches!(c, Component::ParentDir)) {
        bail!("path escapes archive root");
    }
    let root = root.canonicalize()?;
    let parent = path.parent().context("missing parent")?.canonicalize()?;
    if !parent.starts_with(&root) {
        bail!("symlink escapes archive root");
    }
    Ok(())
}
pub fn hash_file(root: &Path, path: &Path) -> Result<(String, u64)> {
    ensure_contained(root, path)?;
    let mut f = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(path)?;
    if !f.metadata()?.is_file() {
        bail!("not a regular file");
    }
    let mut h = Sha256::new();
    let n = std::io::copy(&mut f, &mut h)?;
    Ok((format!("{:x}", h.finalize()), n))
}
pub struct HostLock(File);
impl HostLock {
    pub fn take(state: &Path, host: &str) -> Result<Self> {
        if !valid_host(host) {
            bail!("invalid host");
        }
        let dir = state.join("locks");
        fs::create_dir_all(&dir)?;
        let f = OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(false)
            .mode(0o600)
            .open(dir.join(format!("{host}.lock")))?;
        if unsafe { libc::flock(f.as_raw_fd(), libc::LOCK_EX) } != 0 {
            return Err(std::io::Error::last_os_error().into());
        }
        Ok(Self(f))
    }
}
impl Drop for HostLock {
    fn drop(&mut self) {
        unsafe {
            libc::flock(self.0.as_raw_fd(), libc::LOCK_UN);
        }
    }
}

#[derive(Clone, Debug)]
pub struct Layout {
    pub nas_mount: PathBuf,
    pub nas_root: PathBuf,
    pub state: PathBuf,
}
impl Layout {
    pub fn raw(&self, host: &str) -> PathBuf {
        self.nas_root.join("raw").join(host)
    }
    pub fn replica(&self, host: &str) -> PathBuf {
        self.state.join("replica").join(host)
    }
    pub fn view(&self, host: &str) -> PathBuf {
        self.state.join("view").join(host)
    }
}
