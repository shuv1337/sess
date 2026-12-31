//! `sess-receipt.v1` receipt logs written by the archive receiver.
//!
//! Each line records one file that landed in a host's archive. `sess index
//! --host <host> --paths-from <log>` reads the lines after the host's
//! durable cursor and re-indexes just those files. Only complete lines are
//! read; a partially written last line waits for the next run.

use std::io::{Read, Seek, SeekFrom};
use std::path::Path;
use std::time::Duration;

use anyhow::{Context, Result, bail};
use serde::Deserialize;
use sha2::{Digest, Sha256};

pub const RECEIPT_SCHEMA: &str = "sess-receipt.v1";

/// Indexing reads the host, path, digest, and sequence; the remaining
/// receiver metadata is decoded so malformed receipts are rejected.
#[derive(Debug, Clone, Deserialize)]
#[allow(dead_code)]
pub struct ReceiptRecord {
    pub schema: String,
    pub host: String,
    /// Archive-relative path, `home/...` or `ext/<id>/...`.
    pub logical_path: String,
    #[serde(default)]
    pub physical_path: Option<String>,
    pub sha256: String,
    pub size_bytes: u64,
    #[serde(default)]
    pub received_at: Option<serde_json::Value>,
    #[serde(default)]
    pub seq: Option<i64>,
    #[serde(default)]
    pub source: Option<String>,
}

/// How far one host's receipt log has been indexed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReceiptCursor {
    pub receipts_path: String,
    pub file_inode: Option<i64>,
    pub file_offset: i64,
    pub last_seq: Option<i64>,
}

/// Complete receipt lines past a cursor.
#[derive(Debug, Clone)]
pub struct ReceiptBatch {
    pub receipts_path: String,
    pub file_inode: Option<i64>,
    /// Byte offset the batch starts at (0 when the log was replaced).
    pub start_offset: i64,
    /// Byte offset just past the last complete line.
    pub end_offset: i64,
    pub records: Vec<ReceiptRecord>,
    pub last_seq: Option<i64>,
}

impl ReceiptBatch {
    /// The cursor to store once this batch is durably indexed.
    pub fn cursor(&self) -> ReceiptCursor {
        ReceiptCursor {
            receipts_path: self.receipts_path.clone(),
            file_inode: self.file_inode,
            file_offset: self.end_offset,
            last_seq: self.last_seq,
        }
    }

    /// Append the lines read after this batch by [`read_appended`].
    pub fn extend(&mut self, appended: ReceiptBatch) {
        self.end_offset = appended.end_offset;
        self.last_seq = match (self.last_seq, appended.last_seq) {
            (Some(left), Some(right)) => Some(left.max(right)),
            (left, right) => left.or(right),
        };
        self.records.extend(appended.records);
    }

    /// Latest receipt per logical path, in log order of their last receipt.
    pub fn latest_by_path(&self) -> Vec<&ReceiptRecord> {
        let mut latest: Vec<&ReceiptRecord> = Vec::new();
        for record in &self.records {
            latest.retain(|kept| kept.logical_path != record.logical_path);
            latest.push(record);
        }
        latest
    }
}

/// Read the complete lines after `cursor` and validate each for `host`.
/// The cursor restarts at 0 when the log was replaced (another inode or
/// path) or truncated below it.
pub fn read_batch(path: &Path, host: &str, cursor: Option<&ReceiptCursor>) -> Result<ReceiptBatch> {
    let receipts_path = std::path::absolute(path)
        .with_context(|| format!("Could not resolve {}", path.display()))?
        .to_string_lossy()
        .into_owned();
    let mut file = std::fs::File::open(path)
        .with_context(|| format!("Could not open receipts {}", path.display()))?;
    let metadata = file.metadata()?;
    let inode = file_inode(&metadata);
    let len = i64::try_from(metadata.len()).context("Receipt log too large")?;

    let resume = cursor.filter(|cursor| {
        cursor.receipts_path == receipts_path
            && cursor.file_inode == inode
            && (0..=len).contains(&cursor.file_offset)
    });
    let start_offset = resume.map_or(0, |cursor| cursor.file_offset);
    let mut last_seq = resume.and_then(|cursor| cursor.last_seq);

    file.seek(SeekFrom::Start(start_offset as u64))?;
    let mut bytes = Vec::new();
    file.take((len - start_offset) as u64)
        .read_to_end(&mut bytes)?;
    let complete = bytes
        .iter()
        .rposition(|byte| *byte == b'\n')
        .map_or(0, |index| index + 1);
    let end_offset = start_offset + complete as i64;

    let mut records = Vec::new();
    let text = std::str::from_utf8(&bytes[..complete]).context("Receipt log is not UTF-8")?;
    let mut offset = start_offset;
    for line in text.split_inclusive('\n') {
        let line_offset = offset;
        offset += line.len() as i64;
        let line = line.trim();
        if line.is_empty() {
            continue;
        }
        let record: ReceiptRecord = serde_json::from_str(line).with_context(|| {
            format!(
                "Invalid receipt at byte {line_offset} of {}",
                path.display()
            )
        })?;
        if record.schema != RECEIPT_SCHEMA {
            bail!(
                "Receipt at byte {line_offset} has schema {:?}, expected {RECEIPT_SCHEMA}",
                record.schema
            );
        }
        if record.host != host {
            bail!(
                "Receipt at byte {line_offset} is for host {:?}, not {host:?}",
                record.host
            );
        }
        if record.sha256.len() != 64
            || !record
                .sha256
                .bytes()
                .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
        {
            bail!("Receipt at byte {line_offset} has an invalid sha256");
        }
        if let Some(seq) = record.seq {
            last_seq = Some(last_seq.map_or(seq, |last| last.max(seq)));
        }
        records.push(record);
    }

    Ok(ReceiptBatch {
        receipts_path,
        file_inode: inode,
        start_offset,
        end_offset,
        records,
        last_seq,
    })
}

/// How a receipt batch tolerates the archive receiver updating a file while
/// the batch is verified or parsed.
///
/// The receiver replaces a raw file (or writes a SQLite replica in place)
/// before it hashes the result and appends the receipt, so for a short while
/// a file's bytes can be newer than its latest receipt. A file that does not
/// match its receipt is re-checked only after the log gains a newer line;
/// it must then match its latest receipt, or the batch fails closed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReceiptSettle {
    /// Total time one batch may spend waiting for newer receipts, across
    /// all of its passes.
    pub wait: Duration,
    /// How often the log is checked while waiting.
    pub poll: Duration,
    /// Re-checks after a mismatch allowed in one batch, across all of its
    /// passes, before it fails closed.
    pub max_mismatches: u32,
    /// Index passes per batch. Another pass runs when a verified raw file
    /// was replaced before the conversations read from it were written.
    pub max_passes: u32,
}

impl Default for ReceiptSettle {
    fn default() -> Self {
        // The receiver hashes the whole file before appending its receipt
        // (~20 s for a 13 GB SQLite replica), so a minute covers one receive.
        Self {
            wait: Duration::from_secs(60),
            poll: Duration::from_millis(500),
            max_mismatches: 4,
            max_passes: 3,
        }
    }
}

/// Where a receipt verification pass calls its test hook.
#[doc(hidden)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum VerifyHookPoint {
    /// The log was read; no file has been hashed yet.
    BeforeHashing,
    /// Every file matched; parsing comes next.
    Verified,
}

/// Whether a file is still the one that was hashed: same inode, size,
/// modification and change times. Any write or replacement changes it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FileIdentity {
    dev: u64,
    ino: u64,
    len: u64,
    mtime_ns: i128,
    ctime_ns: i128,
}

impl FileIdentity {
    #[cfg(unix)]
    fn of(metadata: &std::fs::Metadata) -> Self {
        use std::os::unix::fs::MetadataExt;
        let ns = |secs: i64, nanos: i64| i128::from(secs) * 1_000_000_000 + i128::from(nanos);
        Self {
            dev: metadata.dev(),
            ino: metadata.ino(),
            len: metadata.len(),
            mtime_ns: ns(metadata.mtime(), metadata.mtime_nsec()),
            ctime_ns: ns(metadata.ctime(), metadata.ctime_nsec()),
        }
    }

    #[cfg(not(unix))]
    fn of(metadata: &std::fs::Metadata) -> Self {
        let mtime_ns = metadata
            .modified()
            .ok()
            .and_then(|time| time.duration_since(std::time::UNIX_EPOCH).ok())
            .map_or(0, |since| since.as_nanos() as i128);
        Self {
            dev: 0,
            ino: 0,
            len: metadata.len(),
            mtime_ns,
            ctime_ns: 0,
        }
    }

    /// The identity of the file `path` names now (following symlinks).
    pub fn of_path(path: &Path) -> Result<Self> {
        let metadata = std::fs::metadata(path)
            .with_context(|| format!("Could not stat {}", path.display()))?;
        Ok(Self::of(&metadata))
    }

    /// The subset of the identity stored in the persistent verified-digest
    /// cache: device, inode, size, and mtime split into signed seconds and
    /// non-negative nanoseconds.
    pub(crate) fn cache_fields(&self) -> (u64, u64, u64, i64, i64) {
        let secs = self.mtime_ns.div_euclid(1_000_000_000);
        let nanos = self.mtime_ns.rem_euclid(1_000_000_000);
        (
            self.dev,
            self.ino,
            self.len,
            i64::try_from(secs).unwrap_or(if secs.is_negative() {
                i64::MIN
            } else {
                i64::MAX
            }),
            i64::try_from(nanos).unwrap_or(0),
        )
    }

    /// Whether the cache columns describe this identity. Mirrors
    /// [`Self::cache_fields`], comparing the exact persisted values.
    pub(crate) fn matches_cache_fields(
        &self,
        dev: u64,
        ino: u64,
        len: u64,
        mtime_sec: i64,
        mtime_nsec: i64,
    ) -> bool {
        let (self_dev, self_ino, self_len, self_sec, self_nsec) = self.cache_fields();
        self_dev == dev
            && self_ino == ino
            && self_len == len
            && self_sec == mtime_sec
            && self_nsec == mtime_nsec
    }
}

/// SHA-256 of the file at `path`, with its identity when the file stayed the
/// same while it was read. `None` means it was written to mid-read, so the
/// digest may describe bytes that never existed together.
pub fn sha256_stable(path: &Path) -> Result<(String, Option<FileIdentity>)> {
    let mut file =
        std::fs::File::open(path).with_context(|| format!("Could not open {}", path.display()))?;
    let before = FileIdentity::of(&file.metadata()?);
    // Read at most one byte past the size it had, so a file that keeps
    // growing cannot keep the read going.
    let mut bounded = (&mut file).take(before.len.saturating_add(1));
    let mut hasher = Sha256::new();
    let mut buffer = vec![0; 1024 * 1024];
    let mut total = 0u64;
    loop {
        let read = bounded
            .read(&mut buffer)
            .with_context(|| format!("Could not read {}", path.display()))?;
        if read == 0 {
            break;
        }
        total += read as u64;
        hasher.update(&buffer[..read]);
    }
    let after = FileIdentity::of(&file.metadata()?);
    let stable = before == after && total == before.len;
    Ok((format!("{:x}", hasher.finalize()), stable.then_some(before)))
}

/// Complete lines appended to the log after `batch`. Fails when the log was
/// replaced or truncated since `batch` was read, so a batch is only ever
/// extended, never silently restarted.
pub fn read_appended(path: &Path, host: &str, batch: &ReceiptBatch) -> Result<ReceiptBatch> {
    let replaced = || {
        anyhow::anyhow!(
            "Receipt log {} was replaced or truncated while it was being indexed; receipt cursor not advanced",
            path.display()
        )
    };
    // Refuse a replaced log before reading any of it.
    let metadata = std::fs::metadata(path)
        .with_context(|| format!("Could not stat receipts {}", path.display()))?;
    let len = i64::try_from(metadata.len()).context("Receipt log too large")?;
    if file_inode(&metadata) != batch.file_inode || len < batch.end_offset {
        return Err(replaced());
    }
    let appended = read_batch(path, host, Some(&batch.cursor()))?;
    // It may have been replaced between the check and the read.
    if appended.file_inode != batch.file_inode || appended.start_offset != batch.end_offset {
        return Err(replaced());
    }
    Ok(appended)
}

/// One receipt batch's allowance for waiting on, and re-checking, files the
/// receiver is still updating. Shared by every pass of the batch, so the
/// explicit waiting in a batch never exceeds `settle.wait` in total.
#[derive(Debug)]
pub struct SettleBudget {
    settle: ReceiptSettle,
    waited: Duration,
    mismatches: u32,
}

impl SettleBudget {
    pub fn new(settle: ReceiptSettle) -> Self {
        Self {
            settle,
            waited: Duration::ZERO,
            mismatches: 0,
        }
    }

    pub fn settle(&self) -> &ReceiptSettle {
        &self.settle
    }

    /// Spend one re-check; `false` when none are left.
    pub fn take_mismatch(&mut self) -> bool {
        if self.mismatches >= self.settle.max_mismatches {
            return false;
        }
        self.mismatches += 1;
        true
    }

    /// Poll `ready` until it returns `true` or the wait budget is spent.
    pub fn wait_for(&mut self, mut ready: impl FnMut() -> Result<bool>) -> Result<bool> {
        loop {
            if ready()? {
                return Ok(true);
            }
            let left = self.settle.wait.saturating_sub(self.waited);
            if left.is_zero() {
                return Ok(false);
            }
            let nap = self.settle.poll.min(left);
            std::thread::sleep(nap);
            self.waited += nap;
        }
    }
}

#[cfg(unix)]
fn file_inode(metadata: &std::fs::Metadata) -> Option<i64> {
    use std::os::unix::fs::MetadataExt;
    // Inodes are compared for equality only; wrapping keeps one above
    // `i64::MAX` from silently disabling rotation detection.
    Some(metadata.ino() as i64)
}

#[cfg(not(unix))]
fn file_inode(_: &std::fs::Metadata) -> Option<i64> {
    None
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    fn line(path: &str, seq: i64) -> String {
        format!(
            r#"{{"schema":"sess-receipt.v1","host":"h","logical_path":"{path}","physical_path":"/raw/h/{path}","sha256":"{}","size_bytes":1,"received_at":"2026-12-17T00:00:00Z","seq":{seq}}}"#,
            "a".repeat(64)
        )
    }

    #[test]
    fn reads_complete_lines_and_resumes_after_the_cursor() {
        let dir = TempDir::new().unwrap();
        let log = dir.path().join("receipts.jsonl");
        let first = format!("{}\n{}\n", line("home/a", 1), line("home/b", 2));
        std::fs::write(&log, format!("{first}{{\"schema\":\"sess-rec")).unwrap();

        let batch = read_batch(&log, "h", None).unwrap();
        assert_eq!(batch.records.len(), 2);
        assert_eq!(batch.end_offset, first.len() as i64);
        assert_eq!(batch.last_seq, Some(2));

        // Finish the partial line; only it is read next time.
        std::fs::write(&log, format!("{first}{}\n", line("home/a", 3))).unwrap();
        let next = read_batch(&log, "h", Some(&batch.cursor())).unwrap();
        assert_eq!(next.start_offset, first.len() as i64);
        assert_eq!(next.records.len(), 1);
        assert_eq!(next.last_seq, Some(3));

        // A truncated (rotated) log restarts at zero.
        std::fs::write(&log, format!("{}\n", line("home/c", 1))).unwrap();
        let rotated = read_batch(&log, "h", Some(&next.cursor())).unwrap();
        assert_eq!(rotated.start_offset, 0);
        assert_eq!(rotated.records[0].logical_path, "home/c");
    }

    #[test]
    fn rejects_other_hosts_and_schemas() {
        let dir = TempDir::new().unwrap();
        let log = dir.path().join("receipts.jsonl");
        std::fs::write(&log, format!("{}\n", line("home/a", 1))).unwrap();
        assert!(read_batch(&log, "other", None).is_err());
        std::fs::write(
            &log,
            format!("{}\n", line("home/a", 1).replace("sess-receipt.v1", "v0")),
        )
        .unwrap();
        assert!(read_batch(&log, "h", None).is_err());
    }

    #[test]
    fn latest_receipt_per_path_wins() {
        let dir = TempDir::new().unwrap();
        let log = dir.path().join("receipts.jsonl");
        std::fs::write(
            &log,
            format!(
                "{}\n{}\n{}\n",
                line("home/a", 1),
                line("home/b", 2),
                line("home/a", 3)
            ),
        )
        .unwrap();
        let batch = read_batch(&log, "h", None).unwrap();
        let latest: Vec<_> = batch
            .latest_by_path()
            .into_iter()
            .map(|record| (record.logical_path.as_str(), record.seq))
            .collect();
        assert_eq!(latest, [("home/b", Some(2)), ("home/a", Some(3))]);
    }

    #[test]
    fn appended_lines_extend_a_batch_and_a_replaced_log_fails() {
        let dir = TempDir::new().unwrap();
        let log = dir.path().join("receipts.jsonl");
        let first = format!("{}\n", line("home/a", 1));
        std::fs::write(&log, format!("{first}{{\"partial")).unwrap();
        let mut batch = read_batch(&log, "h", None).unwrap();
        // A partial line is not a newer receipt.
        assert!(read_appended(&log, "h", &batch).unwrap().records.is_empty());

        std::fs::write(&log, format!("{first}{}\n", line("home/b", 2))).unwrap();
        let appended = read_appended(&log, "h", &batch).unwrap();
        batch.extend(appended);
        assert_eq!(batch.records.len(), 2);
        assert_eq!(batch.last_seq, Some(2));
        assert_eq!(
            batch.end_offset,
            std::fs::metadata(&log).unwrap().len() as i64
        );

        // Keep the batch's inode allocated so no replacement can reuse it.
        std::fs::hard_link(&log, dir.path().join("pinned.jsonl")).unwrap();
        // Truncated, or replaced by another file of any length.
        std::fs::write(&log, "").unwrap();
        assert!(read_appended(&log, "h", &batch).is_err());
        let other = dir.path().join("other.jsonl");
        let full = format!("{first}{}\n{}\n", line("home/b", 2), line("home/c", 3));
        std::fs::write(&other, full).unwrap();
        std::fs::rename(&other, &log).unwrap();
        assert!(read_appended(&log, "h", &batch).is_err());
        // Even when the new log would not parse.
        std::fs::write(&other, "not json\n".repeat(64)).unwrap();
        std::fs::rename(&other, &log).unwrap();
        let error = format!("{:#}", read_appended(&log, "h", &batch).unwrap_err());
        assert!(error.contains("replaced or truncated"), "{error}");
    }

    #[test]
    fn the_wait_budget_is_shared_and_bounded() {
        let mut budget = SettleBudget::new(ReceiptSettle {
            wait: std::time::Duration::from_millis(30),
            poll: std::time::Duration::from_millis(5),
            max_mismatches: 1,
            max_passes: 1,
        });
        assert!(budget.take_mismatch());
        assert!(!budget.take_mismatch());
        let mut polls = 0;
        assert!(
            !budget
                .wait_for(|| {
                    polls += 1;
                    Ok(false)
                })
                .unwrap()
        );
        assert!(polls >= 2);
        // Spent: the next wait checks once and gives up.
        polls = 0;
        assert!(
            !budget
                .wait_for(|| {
                    polls += 1;
                    Ok(false)
                })
                .unwrap()
        );
        assert_eq!(polls, 1);
        assert!(budget.wait_for(|| Ok(true)).unwrap());
    }

    #[test]
    fn a_stable_hash_carries_the_identity_that_later_writes_change() {
        let dir = TempDir::new().unwrap();
        let file = dir.path().join("a.jsonl");
        std::fs::write(&file, "one\n").unwrap();
        let (digest, identity) = sha256_stable(&file).unwrap();
        assert_eq!(digest, format!("{:x}", Sha256::digest(b"one\n")));
        assert_eq!(identity, Some(FileIdentity::of_path(&file).unwrap()));
        let staged = dir.path().join("a.staged");
        std::fs::write(&staged, "two\n").unwrap();
        std::fs::rename(&staged, &file).unwrap();
        assert_ne!(identity, Some(FileIdentity::of_path(&file).unwrap()));
    }
}
