use anyhow::Result;
use serde::{Deserialize, Serialize};
use std::{
    fs::{self, OpenOptions},
    io::{Read, Seek, SeekFrom, Write},
    os::unix::fs::OpenOptionsExt,
    path::Path,
};
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Receipt {
    pub schema: String,
    pub host: String,
    pub logical_path: String,
    pub physical_rel: String,
    pub storage_class: String,
    pub size_bytes: u64,
    pub sha256: String,
    pub received_at: i64,
    pub source: String,
}
pub fn append(state: &Path, r: &Receipt) -> Result<()> {
    let dir = state.join("receipts");
    fs::create_dir_all(&dir)?;
    let mut f = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .mode(0o600)
        .custom_flags(libc::O_NOFOLLOW)
        .open(dir.join(format!("{}.jsonl", r.host)))?;
    let len = f.metadata()?.len();
    if len > 0 {
        f.seek(SeekFrom::End(-1))?;
        let mut last = [0];
        f.read_exact(&mut last)?;
        if last[0] != b'\n' {
            f.seek(SeekFrom::Start(0))?;
            let mut bytes = Vec::new();
            f.read_to_end(&mut bytes)?;
            let keep = bytes
                .iter()
                .rposition(|b| *b == b'\n')
                .map(|i| i + 1)
                .unwrap_or(0);
            f.set_len(keep as u64)?;
            f.sync_data()?;
        }
    }
    f.seek(SeekFrom::End(0))?;
    let mut line = serde_json::to_vec(r)?;
    line.push(b'\n');
    f.write_all(&line)?;
    f.sync_data()?;
    Ok(())
}
pub fn read(state: &Path, host: &str) -> Result<Vec<Receipt>> {
    let path = state.join("receipts").join(format!("{host}.jsonl"));
    let bytes = match fs::read(path) {
        Ok(b) => b,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(e) => return Err(e.into()),
    };
    let complete = bytes
        .iter()
        .rposition(|b| *b == b'\n')
        .map(|i| i + 1)
        .unwrap_or(0);
    let mut out = Vec::new();
    for line in bytes[..complete]
        .split(|b| *b == b'\n')
        .filter(|line| !line.is_empty())
    {
        let r: Receipt = serde_json::from_slice(line)?;
        if r.schema != "sess-receipt.v1" || r.host != host {
            anyhow::bail!("invalid receipt");
        }
        out.push(r);
    }
    Ok(out)
}
