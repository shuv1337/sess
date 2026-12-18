//! Server-only raw rehydration. No recall command dispatches here.
use super::{Layout, ensure_contained, guard::NasGuard, valid_host, valid_rel};
use rusqlite::{Connection, OpenFlags, params};
use serde::Deserialize;
use sha2::{Digest, Sha256};
use std::{
    ffi::CString,
    fs::{File, OpenOptions},
    io::{Read, Seek, SeekFrom, Write},
    os::{
        fd::{AsRawFd, FromRawFd},
        unix::fs::{MetadataExt, OpenOptionsExt},
    },
    path::Path,
    time::Duration,
};

pub const MAX_REQUEST_BYTES: u64 = 4096;
pub const MAX_FETCH_BYTES: u64 = 256 * 1024 * 1024;

#[derive(Debug, PartialEq, Eq)]
pub enum FetchError {
    NotFound,
    DigestMismatch,
    Guard,
    BadRequest,
}
impl FetchError {
    pub fn code(&self) -> i32 {
        match self {
            Self::NotFound => 2,
            Self::DigestMismatch => 3,
            Self::Guard => 4,
            Self::BadRequest => 5,
        }
    }
    pub fn category(&self) -> &'static str {
        match self {
            Self::NotFound => "not found",
            Self::DigestMismatch => "digest mismatch",
            Self::Guard => "NAS guard failed",
            Self::BadRequest => "bad request",
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Request {
    schema: String,
    host: String,
    logical_path: String,
    expected_sha256: String,
}

fn valid_digest(s: &str) -> bool {
    s.len() == 64
        && s.bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

fn valid_physical(physical: &str, logical: &str) -> bool {
    if physical == logical {
        return true;
    }
    let Some(tail) = physical.strip_prefix("versions/") else {
        return false;
    };
    let Some((version, rest)) = tail.split_once('/') else {
        return false;
    };
    !version.is_empty()
        && version != "."
        && version != ".."
        && version
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
        && rest == logical
}

fn open_dir_at(parent: &File, name: &str) -> Option<File> {
    let name = CString::new(name).ok()?;
    let fd = unsafe {
        libc::openat(
            parent.as_raw_fd(),
            name.as_ptr(),
            libc::O_RDONLY | libc::O_DIRECTORY | libc::O_NOFOLLOW | libc::O_CLOEXEC,
        )
    };
    (fd >= 0).then(|| unsafe { File::from_raw_fd(fd) })
}

// A mismatch carries the observed digest only when a stable-length read completed.
fn candidate(
    root: &Path,
    host_dir: &File,
    physical: &str,
    expected: &str,
) -> Result<Option<(File, u64)>, Option<String>> {
    let path = root.join(physical);
    // Both checks precede the no-follow open. The same fd is used for both passes.
    if ensure_contained(root, &path).is_err() {
        return Ok(None);
    }
    // Anchor traversal at the open host directory. No component can be swapped
    // to a symlink between the canonical-parent check and the leaf open.
    let mut dir = host_dir.try_clone().map_err(|_| None)?;
    let parts: Vec<_> = physical.split('/').collect();
    for component in &parts[..parts.len() - 1] {
        dir = match open_dir_at(&dir, component) {
            Some(next) => next,
            None => return Ok(None),
        };
    }
    let name = CString::new(parts[parts.len() - 1]).map_err(|_| None)?;
    let fd = unsafe {
        libc::openat(
            dir.as_raw_fd(),
            name.as_ptr(),
            libc::O_RDONLY | libc::O_NOFOLLOW | libc::O_NONBLOCK | libc::O_CLOEXEC,
        )
    };
    if fd < 0 {
        return Ok(None);
    }
    let mut file = unsafe { File::from_raw_fd(fd) };
    let meta = file.metadata().map_err(|_| None)?;
    if !meta.is_file() || meta.len() > MAX_FETCH_BYTES {
        return Ok(None);
    }
    let mut hash = Sha256::new();
    let size = std::io::copy(
        &mut (&mut file).take(meta.len().saturating_add(1)),
        &mut hash,
    )
    .map_err(|_| None)?;
    if size != meta.len() {
        return Err(None);
    }
    let actual = format!("{:x}", hash.finalize());
    if actual != expected {
        return Err(Some(actual));
    }
    if file.metadata().map_err(|_| None)?.len() != size {
        return Err(None);
    }
    if size > MAX_FETCH_BYTES {
        return Err(None);
    }
    if file.seek(SeekFrom::Start(0)).is_err() {
        return Err(None);
    }
    Ok(Some((file, size)))
}

pub fn run(
    layout: &Layout,
    guard: &dyn NasGuard,
    input: &mut dyn Read,
    output: &mut dyn Write,
) -> Result<(), FetchError> {
    let mut bytes = Vec::new();
    input
        .take(MAX_REQUEST_BYTES + 1)
        .read_to_end(&mut bytes)
        .map_err(|_| FetchError::BadRequest)?;
    if bytes.len() as u64 > MAX_REQUEST_BYTES {
        return Err(FetchError::BadRequest);
    }
    let req: Request = serde_json::from_slice(&bytes).map_err(|_| FetchError::BadRequest)?;
    if req.schema != "sess-archive-fetch.v1"
        || !valid_host(&req.host)
        || !valid_rel(&req.logical_path)
        || !valid_digest(&req.expected_sha256)
    {
        return Err(FetchError::BadRequest);
    }
    guard.check().map_err(|_| FetchError::Guard)?;
    let root = layout.raw(&req.host);
    let nas_dir = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW | libc::O_CLOEXEC)
        .open(&layout.nas_root)
        .map_err(|_| FetchError::NotFound)?;
    let raw_dir = open_dir_at(&nas_dir, "raw").ok_or(FetchError::NotFound)?;
    let host_dir = open_dir_at(&raw_dir, &req.host).ok_or(FetchError::NotFound)?;
    let device = nas_dir.metadata().map_err(|_| FetchError::NotFound)?.dev();
    if raw_dir.metadata().map_err(|_| FetchError::NotFound)?.dev() != device
        || host_dir.metadata().map_err(|_| FetchError::NotFound)?.dev() != device
    {
        return Err(FetchError::NotFound);
    }
    let mut mismatch = false;
    let mut live_actual = None;
    let mut found = None;
    match candidate(&root, &host_dir, &req.logical_path, &req.expected_sha256) {
        Ok(v) => found = v,
        Err(actual) => {
            mismatch = true;
            live_actual = actual;
        }
    }
    let mut current_live = false;
    let mut expected_live = false;
    let mut version_corrupt = false;
    if found.is_none() {
        let db_path = layout.state.join("state/ledger.db");
        if let Ok(db) = Connection::open_with_flags(db_path, OpenFlags::SQLITE_OPEN_READ_ONLY) {
            // Ledger failures are confined here; a real live mismatch remains visible.
            let ledger_result = (|| -> rusqlite::Result<()> {
                db.busy_timeout(Duration::from_millis(5000))?;
                db.execute_batch("PRAGMA query_only = ON;")?;
                if let Some(actual) = &live_actual {
                    current_live = db.query_row("SELECT EXISTS(SELECT 1 FROM archive_entries WHERE host=?1 AND logical_path=?2 AND sha256=?3 AND physical_rel=?2 AND storage_class='raw_live')", params![req.host, req.logical_path, actual], |r| r.get(0))?;
                }
                expected_live = db.query_row("SELECT EXISTS(SELECT 1 FROM archive_entries WHERE host=?1 AND logical_path=?2 AND sha256=?3 AND physical_rel=?2 AND storage_class='raw_live')", params![req.host, req.logical_path, req.expected_sha256], |r| r.get(0))?;
                let mut stmt = db.prepare("SELECT physical_rel FROM archive_entries WHERE host=?1 AND logical_path=?2 AND sha256=?3 AND storage_class IN ('raw_live','raw_versioned')")?;
                let rows = stmt.query_map(
                    params![req.host, req.logical_path, req.expected_sha256],
                    |r| r.get::<_, String>(0),
                )?;
                for row in rows {
                    let physical = row?;
                    if !valid_physical(&physical, &req.logical_path) || physical == req.logical_path
                    {
                        continue;
                    }
                    match candidate(&root, &host_dir, &physical, &req.expected_sha256) {
                        Ok(Some(file)) => {
                            found = Some(file);
                            break;
                        }
                        Ok(None) => {}
                        Err(_) => version_corrupt = true,
                    }
                }
                Ok(())
            })();
            if ledger_result.is_err() {
                current_live = false;
                expected_live = false;
            }
        }
    }
    let (mut file, expected_len) = found.ok_or(
        if version_corrupt || expected_live || (mismatch && !current_live) {
            FetchError::DigestMismatch
        } else {
            FetchError::NotFound
        },
    )?;
    // Recount and hash the same inode as bytes are emitted. A concurrent in-place
    // writer can still alter pass 2; callers must verify the received digest.
    let mut hash = Sha256::new();
    let mut count = 0u64;
    if file
        .metadata()
        .map_err(|_| FetchError::DigestMismatch)?
        .len()
        != expected_len
    {
        return Err(FetchError::DigestMismatch);
    }
    let mut buf = [0u8; 64 * 1024];
    loop {
        let n = match file.read(&mut buf) {
            Ok(n) => n,
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(_) => return Err(FetchError::DigestMismatch),
        };
        if n == 0 {
            break;
        }
        count += n as u64;
        if count > expected_len {
            return Err(FetchError::DigestMismatch);
        }
        hash.update(&buf[..n]);
        output
            .write_all(&buf[..n])
            .map_err(|_| FetchError::DigestMismatch)?;
    }
    if count != expected_len || format!("{:x}", hash.finalize()) != req.expected_sha256 {
        return Err(FetchError::DigestMismatch);
    }
    output.flush().map_err(|_| FetchError::DigestMismatch)?;
    Ok(())
}
