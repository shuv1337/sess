//! One-shot imports into the hub archive: Track R's `recovery.jsonl` and
//! legacy session directories such as `shuvbot-legacy`'s `.clawdbot` tree.
//!
//! Both imports run in two passes. The first hashes every source and
//! classifies its destination without writing anything, so a tampered or
//! escaping source fails the whole batch closed. The second runs under the
//! host lock, re-hashes the bytes it copies, and installs each file without
//! ever replacing an existing archive file. A rerun is a no-op that only
//! restores a missing ledger row, receipt, or view link.

use super::{
    HostLock, IMPORT_TMP_PREFIX, Layout,
    guard::NasGuard,
    hash_file, ledger,
    receipt::{self, Receipt},
    receive, reconcile, valid_archive_id, valid_host, valid_rel, view,
};
use crate::connectors::source_home::{ExtraRoot, ROOTS_FILE, ROOTS_SCHEMA, RootsManifest};
use crate::model::Agent;
use anyhow::{Context, Result, bail};
use rusqlite::Connection;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::HashMap,
    fs::{self, File, OpenOptions},
    io::{BufRead, BufReader, Read, Write},
    os::unix::fs::OpenOptionsExt,
    path::{Path, PathBuf},
};

pub const RECOVERY_SOURCE: &str = "recovery";
pub const LEGACY_SOURCE: &str = "legacy_import";
const MAX_ERROR_DETAILS: usize = 200;

/// One line of Track R's `recovery.jsonl`.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RecoveryRecord {
    host: String,
    /// `borg:<archive>`.
    source: String,
    /// The file's original absolute path on the sender.
    path: String,
    /// Where the recovered copy was extracted; verified, never trusted.
    staged: String,
    size: u64,
    #[allow(dead_code)]
    mtime: String,
    sha256: String,
    #[serde(default)]
    #[allow(dead_code)]
    was_indexed: Option<bool>,
    #[serde(default)]
    #[allow(dead_code)]
    recovered_at: Option<String>,
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct Collision {
    pub logical_path: String,
    pub live_sha256: String,
    pub recovered_sha256: String,
    pub physical_rel: String,
}

#[derive(Debug, Default, Clone, Serialize, PartialEq, Eq)]
pub struct ImportSummary {
    pub host: String,
    pub dry_run: bool,
    pub nas_guard_ok: bool,
    /// Candidate files: manifest lines, or `*.jsonl` files in a legacy dir.
    pub total: usize,
    /// Dry run only: files that would be installed as live archive files.
    pub would_import: usize,
    /// Live archive files installed by this run.
    pub imported: usize,
    /// Files whose exact bytes are already archived (live or versioned).
    pub already_present: usize,
    /// Recovered files that differ from a live file and go to `versions/`.
    pub collisions: usize,
    /// Legacy dir entries ignored: non-`*.jsonl`, credentials, symlinks.
    pub skipped: usize,
    pub errors: usize,
    pub collision_details: Vec<Collision>,
    pub error_details: Vec<String>,
}

impl ImportSummary {
    fn error(&mut self, message: String) {
        self.errors += 1;
        if self.error_details.len() < MAX_ERROR_DETAILS {
            self.error_details.push(message);
        }
    }
}

pub struct RecoveryOptions<'a> {
    pub manifest: &'a Path,
    pub staging_root: &'a Path,
    pub host: &'a str,
    pub sender_home: &'a str,
    pub dry_run: bool,
}

pub struct LegacyOptions<'a> {
    pub host: &'a str,
    pub source_dir: &'a Path,
    /// Archive-relative directory, e.g. `home/.clawdbot/agents/main/sessions`.
    pub logical_prefix: &'a str,
    pub agent: &'a str,
    /// The sender's home, when known; rebases `sess view --source` lookups.
    pub sender_home: Option<&'a str>,
    pub dry_run: bool,
}

/// A verified source and where it belongs.
struct Item {
    label: String,
    source_root: PathBuf,
    source: PathBuf,
    logical: String,
    sha256: String,
    size: u64,
    /// `recovered-<archive>`; a differing live file routes the copy here.
    version: Option<String>,
}

enum Decision {
    Install {
        physical: String,
    },
    Version {
        physical: String,
        live_sha256: String,
    },
    Present {
        physical: String,
        versioned: bool,
    },
}

enum Probe {
    Absent,
    Same,
    Differs(String),
}

fn probe(raw: &Path, rel: &str, want: &str, planned: &HashMap<String, String>) -> Result<Probe> {
    let found = match planned.get(rel) {
        Some(sha) => sha.clone(),
        None => {
            let path = raw.join(rel);
            match fs::symlink_metadata(&path) {
                Ok(meta) if meta.is_file() => hash_file(raw, &path)?.0,
                Ok(_) => bail!("archive target {rel} is not a regular file"),
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Probe::Absent),
                Err(e) => return Err(e.into()),
            }
        }
    };
    Ok(if found == want {
        Probe::Same
    } else {
        Probe::Differs(found)
    })
}

fn decide(raw: &Path, item: &Item, planned: &HashMap<String, String>) -> Result<Decision> {
    let live = item.logical.clone();
    match probe(raw, &live, &item.sha256, planned)? {
        Probe::Absent => Ok(Decision::Install { physical: live }),
        Probe::Same => Ok(Decision::Present {
            physical: live,
            versioned: false,
        }),
        Probe::Differs(live_sha256) => {
            let Some(version) = &item.version else {
                bail!("live archive file {live} differs; refusing to overwrite it");
            };
            let physical = format!("versions/{version}/{live}");
            match probe(raw, &physical, &item.sha256, planned)? {
                Probe::Absent => Ok(Decision::Version {
                    physical,
                    live_sha256,
                }),
                Probe::Same => Ok(Decision::Present {
                    physical,
                    versioned: true,
                }),
                Probe::Differs(_) => {
                    bail!("archived recovered copy {physical} differs; refusing to overwrite it")
                }
            }
        }
    }
}

/// Pass one: classify verified items without writing anything.
fn plan(layout: &Layout, host: &str, items: &[Item], summary: &mut ImportSummary) {
    let raw = layout.raw(host);
    let mut planned = HashMap::new();
    for item in items {
        match decide(&raw, item, &planned) {
            Ok(Decision::Install { physical }) => {
                summary.would_import += 1;
                planned.insert(physical, item.sha256.clone());
            }
            Ok(Decision::Version {
                physical,
                live_sha256,
            }) => {
                summary.collisions += 1;
                summary.collision_details.push(Collision {
                    logical_path: item.logical.clone(),
                    live_sha256,
                    recovered_sha256: item.sha256.clone(),
                    physical_rel: physical.clone(),
                });
                planned.insert(physical, item.sha256.clone());
            }
            Ok(Decision::Present { .. }) => summary.already_present += 1,
            Err(e) => summary.error(format!("{}: {e:#}", item.label)),
        }
    }
}

fn now() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

fn receipt_for(host: &str, item: &Item, physical: &str, versioned: bool, source: &str) -> Receipt {
    Receipt {
        schema: "sess-receipt.v1".into(),
        host: host.into(),
        logical_path: item.logical.clone(),
        physical_rel: physical.into(),
        storage_class: if versioned {
            "raw_versioned"
        } else {
            "raw_live"
        }
        .into(),
        size_bytes: item.size,
        sha256: item.sha256.clone(),
        received_at: now(),
        source: source.into(),
    }
}

fn ensure_view(layout: &Layout, host: &str, logical: &str) -> Result<()> {
    let target = layout.raw(host).join(logical).canonicalize()?;
    if fs::read_link(layout.view(host).join(logical)).is_ok_and(|link| link == target) {
        return Ok(());
    }
    view::publish(layout, host, logical, false)
}

struct TmpFile(PathBuf);
impl Drop for TmpFile {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.0);
    }
}

fn open_source(root: &Path, path: &Path) -> Result<File> {
    super::ensure_contained(root, path)?;
    let file = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(path)?;
    if !file.metadata()?.is_file() {
        bail!("not a regular file");
    }
    Ok(file)
}

/// Copy a verified source to `raw/<host>/<physical>` without replacing
/// anything, keeping its mtime.
fn install(raw: &Path, item: &Item, physical: &str) -> Result<()> {
    let rel = Path::new(physical);
    receive::safe_parent(raw, rel.parent().context("missing parent")?)?;
    let dest = raw.join(rel);
    let parent = dest.parent().context("missing parent")?;
    let mut src = open_source(&item.source_root, &item.source)?;
    let mtime = src.metadata()?.modified()?;
    let tmp = TmpFile(parent.join(format!("{IMPORT_TMP_PREFIX}{}.tmp", uuid::Uuid::new_v4())));
    let mut out = OpenOptions::new()
        .write(true)
        .create_new(true)
        .custom_flags(libc::O_NOFOLLOW)
        .open(&tmp.0)?;
    let mut hasher = Sha256::new();
    let mut size = 0u64;
    let mut buf = vec![0u8; 1 << 16];
    loop {
        let n = src.read(&mut buf)?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
        out.write_all(&buf[..n])?;
        size += n as u64;
    }
    if format!("{:x}", hasher.finalize()) != item.sha256 || size != item.size {
        bail!("source changed since it was verified");
    }
    out.set_modified(mtime)?;
    out.sync_all()?;
    drop(out);
    match fs::hard_link(&tmp.0, &dest) {
        Ok(()) => {}
        Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
            bail!("archive target {physical} appeared during import; refusing to overwrite it")
        }
        Err(e) if matches!(e.raw_os_error(), Some(libc::EPERM | libc::EOPNOTSUPP)) => {
            rename_noreplace(&tmp.0, &dest)
                .with_context(|| format!("no-clobber install of {physical} failed"))?;
        }
        Err(e) => return Err(e.into()),
    }
    drop(tmp);
    File::open(parent)?.sync_all()?;
    Ok(())
}

/// An atomic rename that fails instead of replacing `to`. Without
/// `RENAME_NOREPLACE` the install fails closed.
#[cfg(target_os = "linux")]
fn rename_noreplace(from: &Path, to: &Path) -> Result<()> {
    use std::os::unix::ffi::OsStrExt;
    let from = std::ffi::CString::new(from.as_os_str().as_bytes())?;
    let to = std::ffi::CString::new(to.as_os_str().as_bytes())?;
    let rc = unsafe {
        libc::renameat2(
            libc::AT_FDCWD,
            from.as_ptr(),
            libc::AT_FDCWD,
            to.as_ptr(),
            libc::RENAME_NOREPLACE,
        )
    };
    if rc != 0 {
        return Err(std::io::Error::last_os_error().into());
    }
    Ok(())
}
#[cfg(not(target_os = "linux"))]
fn rename_noreplace(_from: &Path, _to: &Path) -> Result<()> {
    bail!("this filesystem supports neither hard links nor RENAME_NOREPLACE")
}

/// Pass two: install under the host lock and record ledger rows, receipts,
/// and view links.
fn apply(
    layout: &Layout,
    guard: &dyn NasGuard,
    host: &str,
    items: &[Item],
    source: &str,
    raw: &Path,
    summary: &mut ImportSummary,
) -> Result<Connection> {
    let raw = raw.to_path_buf();
    let db = ledger::open(&layout.state)?;
    let mut latest: HashMap<String, String> = receipt::read(&layout.state, host)?
        .into_iter()
        .map(|r| (r.physical_rel, r.sha256))
        .collect();
    summary.already_present = 0;
    summary.collisions = 0;
    summary.collision_details.clear();
    let none = HashMap::new();
    for item in items {
        guard.check()?;
        let decision =
            decide(&raw, item, &none).with_context(|| format!("{}: import stopped", item.label))?;
        match decision {
            Decision::Install { physical } => {
                install(&raw, item, &physical)
                    .with_context(|| format!("{}: install failed", item.label))?;
                let r = receipt_for(host, item, &physical, false, source);
                reconcile::publish_with_db(layout, &db, &r)?;
                latest.insert(physical, item.sha256.clone());
                summary.imported += 1;
            }
            Decision::Version {
                physical,
                live_sha256,
            } => {
                install(&raw, item, &physical)
                    .with_context(|| format!("{}: install failed", item.label))?;
                // Versioned copies go to the ledger only, never live receipts.
                let r = receipt_for(host, item, &physical, true, source);
                reconcile::publish_with_db(layout, &db, &r)?;
                summary.collisions += 1;
                summary.collision_details.push(Collision {
                    logical_path: item.logical.clone(),
                    live_sha256,
                    recovered_sha256: item.sha256.clone(),
                    physical_rel: physical,
                });
            }
            Decision::Present {
                physical,
                versioned,
            } => {
                let r = receipt_for(host, item, &physical, versioned, source);
                if !ledger::exists(&db, &r)? {
                    ledger::upsert(&db, &r)?;
                }
                if !versioned {
                    if latest.get(&physical) != Some(&item.sha256) {
                        receipt::append(&layout.state, &r)?;
                        latest.insert(physical, item.sha256.clone());
                    }
                    ensure_view(layout, host, &item.logical)?;
                }
                summary.already_present += 1;
            }
        }
    }
    Ok(db)
}

/// Take the host lock, then re-check the NAS before creating anything.
fn lock_and_recheck(
    layout: &Layout,
    guard: &dyn NasGuard,
    host: &str,
) -> Result<(HostLock, PathBuf)> {
    let lock = HostLock::take(&layout.state, host)?;
    guard.check()?;
    let raw = receive::raw_root(layout, host)?;
    Ok((lock, raw))
}

fn start(guard: &dyn NasGuard, host: &str, dry_run: bool) -> Result<ImportSummary> {
    if !valid_host(host) {
        bail!("invalid host");
    }
    let nas_guard_ok = match guard.check() {
        Ok(()) => true,
        // A dry run still reports, but against whatever the archive path holds.
        Err(_) if dry_run => false,
        Err(e) => return Err(e),
    };
    Ok(ImportSummary {
        host: host.into(),
        dry_run,
        nas_guard_ok,
        ..Default::default()
    })
}

fn is_sha256(s: &str) -> bool {
    s.len() == 64
        && s.bytes()
            .all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(&c))
}

fn archive_version(source: &str) -> Result<String> {
    let (scheme, id) = source
        .split_once(':')
        .context("source must be <scheme>:<archive>")?;
    if scheme.is_empty() || !scheme.bytes().all(|c| c.is_ascii_alphanumeric()) {
        bail!("invalid source scheme");
    }
    let id: String = id
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-') {
                c
            } else {
                '_'
            }
        })
        .collect();
    if !valid_archive_id(&id) {
        bail!("invalid archive id");
    }
    Ok(format!("recovered-{id}"))
}

fn logical_from_sender(path: &str, sender_home: &str) -> Result<String> {
    let rel = path
        .strip_prefix(sender_home)
        .and_then(|rest| rest.strip_prefix('/'))
        .context("path is outside the sender home")?;
    let logical = format!("home/{rel}");
    if !valid_rel(&logical) {
        bail!("invalid logical path");
    }
    Ok(logical)
}

fn absolute(path: &Path) -> Result<PathBuf> {
    std::path::absolute(path).with_context(|| format!("Could not resolve {}", path.display()))
}

struct HashingReader<R> {
    inner: R,
    hasher: Sha256,
}
impl<R: Read> Read for HashingReader<R> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        let n = self.inner.read(buf)?;
        self.hasher.update(&buf[..n]);
        Ok(n)
    }
}

fn verify_record(opts: &RecoveryOptions, staging: &Path, line: &[u8]) -> Result<Item> {
    let value: serde_json::Value = serde_json::from_slice(line).context("malformed record")?;
    if !value.is_object() {
        bail!("record is not a JSON object");
    }
    let record: RecoveryRecord = serde_json::from_value(value).context("malformed record")?;
    if record.host != opts.host {
        bail!("record is for host {:?}, not {:?}", record.host, opts.host);
    }
    if !is_sha256(&record.sha256) {
        bail!("invalid sha256");
    }
    let version = archive_version(&record.source)?;
    let logical = logical_from_sender(&record.path, opts.sender_home)?;
    let staged = PathBuf::from(&record.staged);
    if !staged.is_absolute() {
        bail!("staged path must be absolute");
    }
    let (sha256, size) = hash_file(staging, &staged)
        .context("staged file is not a regular file in the staging root")?;
    if size != record.size {
        bail!("staged size {size} does not match {}", record.size);
    }
    if sha256 != record.sha256 {
        bail!("staged sha256 does not match the manifest");
    }
    Ok(Item {
        label: String::new(),
        source_root: staging.to_path_buf(),
        source: staged,
        logical,
        sha256,
        size,
        version: Some(version),
    })
}

/// `sess-archive-receive import-recovery`.
pub fn import_recovery(
    layout: &Layout,
    guard: &dyn NasGuard,
    opts: &RecoveryOptions,
) -> Result<ImportSummary> {
    let mut summary = start(guard, opts.host, opts.dry_run)?;
    if !opts.sender_home.starts_with('/')
        || opts.sender_home.len() < 2
        || opts.sender_home.ends_with('/')
        || opts.sender_home.split('/').any(|p| p == "..")
    {
        bail!("invalid sender home");
    }
    let staging = absolute(opts.staging_root)?;
    if !fs::symlink_metadata(&staging)?.is_dir() {
        bail!("staging root is not a directory");
    }
    let file = File::open(opts.manifest)
        .with_context(|| format!("Could not open {}", opts.manifest.display()))?;
    let mut reader = BufReader::new(HashingReader {
        inner: file,
        hasher: Sha256::new(),
    });
    let mut items = Vec::new();
    let mut line = Vec::new();
    let mut number = 0;
    loop {
        line.clear();
        if reader.read_until(b'\n', &mut line)? == 0 {
            break;
        }
        number += 1;
        if line.iter().all(u8::is_ascii_whitespace) {
            continue;
        }
        summary.total += 1;
        match verify_record(opts, &staging, &line) {
            Ok(mut item) => {
                item.label = format!("line {number} ({})", item.logical);
                items.push(item);
            }
            Err(e) => summary.error(format!("line {number}: {e:#}")),
        }
    }
    let manifest_sha = format!("{:x}", reader.into_inner().hasher.finalize());
    plan(layout, opts.host, &items, &mut summary);
    if opts.dry_run || summary.errors > 0 {
        return Ok(summary);
    }
    let (_lock, raw) = lock_and_recheck(layout, guard, opts.host)?;
    summary.would_import = 0;
    apply(
        layout,
        guard,
        opts.host,
        &items,
        RECOVERY_SOURCE,
        &raw,
        &mut summary,
    )?;
    view::roots(layout, opts.host)?;
    save_manifest(&layout.state, opts.manifest, &manifest_sha)?;
    guard.check()?;
    Ok(summary)
}

fn write_atomic(dir: &Path, name: &str, write: impl FnOnce(&mut File) -> Result<()>) -> Result<()> {
    let tmp = TmpFile(dir.join(format!(
        "{IMPORT_TMP_PREFIX}{name}-{}.tmp",
        uuid::Uuid::new_v4()
    )));
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .custom_flags(libc::O_NOFOLLOW)
        .open(&tmp.0)?;
    write(&mut file)?;
    file.sync_all()?;
    drop(file);
    fs::rename(&tmp.0, dir.join(name))?;
    File::open(dir)?.sync_all()?;
    Ok(())
}

/// Keep the imported manifest beside the ledger, with its digest.
fn save_manifest(state: &Path, manifest: &Path, expected: &str) -> Result<()> {
    let dir = state.join("state");
    fs::create_dir_all(&dir)?;
    write_atomic(&dir, "recovery.jsonl", |out| {
        let mut reader = HashingReader {
            inner: File::open(manifest)?,
            hasher: Sha256::new(),
        };
        std::io::copy(&mut reader, out)?;
        if format!("{:x}", reader.hasher.finalize()) != expected {
            bail!("manifest changed during import");
        }
        Ok(())
    })?;
    write_atomic(&dir, "recovery.jsonl.sha256", |out| {
        out.write_all(format!("{expected}  recovery.jsonl\n").as_bytes())?;
        Ok(())
    })
}

/// Session transcripts only; credentials and other files never qualify.
fn is_session_file(name: &str) -> bool {
    let lower = name.to_ascii_lowercase();
    lower.ends_with(".jsonl")
        && !lower.starts_with('.')
        && !["telegram-", "oauth", "auth", "id_rsa", "id_ed25519"]
            .iter()
            .any(|prefix| lower.starts_with(prefix))
        && !["credential", "secret", "token", "_key"]
            .iter()
            .any(|word| lower.contains(word))
}

fn root_id(prefix: &str) -> String {
    let rest = prefix.strip_prefix("home/").unwrap_or(prefix);
    let id: String = rest
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || matches!(c, '-' | '_') {
                c
            } else {
                '-'
            }
        })
        .collect();
    let id = id.trim_matches('-');
    if id.is_empty() {
        "legacy".into()
    } else {
        id.into()
    }
}

/// `sess-archive-receive import-legacy-dir`.
pub fn import_legacy_dir(
    layout: &Layout,
    guard: &dyn NasGuard,
    opts: &LegacyOptions,
) -> Result<ImportSummary> {
    let mut summary = start(guard, opts.host, opts.dry_run)?;
    let prefix = opts.logical_prefix;
    if prefix.ends_with('/') || !valid_rel(&format!("{prefix}/x")) {
        bail!("invalid logical prefix");
    }
    let agent: Agent = opts.agent.parse()?;
    if agent == Agent::Hermes {
        bail!("Hermes is not archived");
    }
    let sender_path = match opts.sender_home {
        Some(home) => {
            if !home.starts_with('/') || home.ends_with('/') || home.split('/').any(|p| p == "..") {
                bail!("invalid sender home");
            }
            match prefix.strip_prefix("home/") {
                Some(rest) => format!("{home}/{rest}"),
                None => bail!("--sender-home needs a home/ logical prefix"),
            }
        }
        None => absolute(opts.source_dir)?
            .to_str()
            .context("source dir is not UTF-8")?
            .to_owned(),
    };
    let source_dir = absolute(opts.source_dir)?;
    if !fs::symlink_metadata(&source_dir)?.is_dir() {
        bail!("source dir is not a directory");
    }
    let mut entries: Vec<_> = fs::read_dir(&source_dir)?.collect::<Result<_, _>>()?;
    entries.sort_by_key(|entry| entry.file_name());
    let mut items = Vec::new();
    for entry in entries {
        let Some(name) = entry.file_name().to_str().map(str::to_owned) else {
            summary.skipped += 1;
            continue;
        };
        if !entry.file_type()?.is_file() || !is_session_file(&name) {
            summary.skipped += 1;
            continue;
        }
        summary.total += 1;
        let logical = format!("{prefix}/{name}");
        if !valid_rel(&logical) {
            summary.error(format!("{name}: invalid logical path"));
            continue;
        }
        let path = source_dir.join(&name);
        match hash_file(&source_dir, &path) {
            Ok((sha256, size)) => items.push(Item {
                label: name,
                source_root: source_dir.clone(),
                source: path,
                logical,
                sha256,
                size,
                version: None,
            }),
            Err(e) => summary.error(format!("{name}: {e:#}")),
        }
    }
    plan(layout, opts.host, &items, &mut summary);
    if opts.dry_run || summary.errors > 0 {
        return Ok(summary);
    }
    let (_lock, raw) = lock_and_recheck(layout, guard, opts.host)?;
    summary.would_import = 0;
    // Route the prefix before any receipt names a file under it, so a
    // receipt-driven index never passes them unrouted.
    register_root(
        &raw,
        opts.host,
        opts.sender_home,
        ExtraRoot {
            id: root_id(prefix),
            agent: agent.slug().into(),
            origin: Some(LEGACY_SOURCE.into()),
            sender_path,
            view_rel: prefix.into(),
        },
    )?;
    view::roots(layout, opts.host)?;
    apply(
        layout,
        guard,
        opts.host,
        &items,
        LEGACY_SOURCE,
        &raw,
        &mut summary,
    )?;
    guard.check()?;
    Ok(summary)
}

/// Add an explicit root to `raw/<host>/.sess-meta/roots.json`, keeping the
/// roots already registered there.
fn register_root(raw: &Path, host: &str, sender_home: Option<&str>, root: ExtraRoot) -> Result<()> {
    receive::safe_parent(raw, Path::new(".sess-meta"))?;
    let path = raw.join(ROOTS_FILE);
    let existing = match OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(&path)
    {
        Ok(file) => {
            if !file.metadata()?.is_file() {
                bail!("roots.json not regular");
            }
            let mut bytes = Vec::new();
            file.take(65537).read_to_end(&mut bytes)?;
            if bytes.len() > 65536 {
                bail!("roots.json too large");
            }
            let manifest: RootsManifest = serde_json::from_slice(&bytes)?;
            if manifest.schema != ROOTS_SCHEMA || manifest.host != host {
                bail!("invalid roots.json");
            }
            Some(manifest)
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
        Err(e) => return Err(e.into()),
    };
    let (existing_home, mut roots) = existing
        .map(|m| (m.sender_home, m.extra_roots))
        .unwrap_or_default();
    roots.retain(|r| r.id != root.id && r.view_rel != root.view_rel);
    roots.push(root);
    let value = serde_json::json!({
        "schema": ROOTS_SCHEMA,
        "host": host,
        "sender_home": existing_home.or(sender_home.map(str::to_owned)),
        "extra_roots": roots,
    });
    write_atomic(&raw.join(".sess-meta"), "roots.json", |out| {
        out.write_all(&serde_json::to_vec_pretty(&value)?)?;
        Ok(())
    })
}
