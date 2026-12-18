use super::{Layout, valid_rel};
use anyhow::Result;
use std::{
    fs,
    io::Read,
    os::unix::fs::{OpenOptionsExt, symlink},
};

pub fn publish(layout: &Layout, host: &str, logical: &str, replica: bool) -> Result<()> {
    if !valid_rel(logical) {
        anyhow::bail!("invalid view path");
    }
    let view = layout.view(host);
    let target = if replica {
        layout.replica(host)
    } else {
        layout.raw(host)
    }
    .join(logical);
    let leaf = view.join(logical);
    fs::create_dir_all(leaf.parent().unwrap())?;
    if leaf.symlink_metadata().is_ok() {
        fs::remove_file(&leaf)?;
    }
    symlink(target, leaf)?;
    Ok(())
}

pub fn roots(layout: &Layout, host: &str) -> Result<()> {
    let dir = layout.view(host).join(".sess-meta");
    fs::create_dir_all(&dir)?;
    let src = layout.raw(host).join(".sess-meta/roots.json");
    let value = if src.exists() {
        super::ensure_contained(&layout.raw(host), &src)?;
        let file = fs::OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW)
            .open(&src)?;
        if !file.metadata()?.is_file() {
            anyhow::bail!("roots.json not regular");
        }
        let mut bytes = Vec::new();
        file.take(65537).read_to_end(&mut bytes)?;
        if bytes.len() > 65536 {
            anyhow::bail!("roots.json too large");
        }
        let value: serde_json::Value = serde_json::from_slice(&bytes)?;
        if value.get("schema").and_then(|x| x.as_str()) != Some("sess-roots.v1")
            || value.get("host").and_then(|x| x.as_str()) != Some(host)
        {
            anyhow::bail!("invalid roots.json");
        }
        value
    } else {
        serde_json::json!({"schema":"sess-roots.v1","host":host,"sender_home":null,"extra_roots":[]})
    };
    let tmp = dir.join(format!(".roots-{}.tmp", uuid::Uuid::new_v4()));
    fs::write(&tmp, serde_json::to_vec_pretty(&value)?)?;
    fs::rename(tmp, dir.join("roots.json"))?;
    Ok(())
}
