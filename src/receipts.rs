//! `sess-receipt.v1` receipt logs written by the archive receiver.
//!
//! Each line records one file that landed in a host's archive. `sess index
//! --host <host> --paths-from <log>` reads the lines after the host's
//! durable cursor and re-indexes just those files. Only complete lines are
//! read; a partially written last line waits for the next run.

use std::io::{Read, Seek, SeekFrom};
use std::path::Path;

use anyhow::{Context, Result, bail};
use serde::Deserialize;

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
}
