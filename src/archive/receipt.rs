use anyhow::Result;
use serde::{Deserialize, Serialize};
use std::{
    fs::{self, OpenOptions},
    io::Write,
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
        .create(true)
        .append(true)
        .mode(0o600)
        .open(dir.join(format!("{}.jsonl", r.host)))?;
    let mut line = serde_json::to_vec(r)?;
    line.push(b'\n');
    f.write_all(&line)?;
    f.sync_data()?;
    Ok(())
}
pub fn read(state: &Path, host: &str) -> Result<Vec<Receipt>> {
    let path = state.join("receipts").join(format!("{host}.jsonl"));
    if !path.exists() {
        return Ok(Vec::new());
    }
    let bytes = fs::read(path)?;
    let mut out = Vec::new();
    let complete = bytes
        .iter()
        .rposition(|b| *b == b'\n')
        .map(|i| i + 1)
        .unwrap_or(0);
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
