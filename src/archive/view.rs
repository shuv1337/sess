use super::{Layout, valid_host, valid_rel};
use anyhow::{Result, bail};
use std::{
    fs,
    io::Read,
    os::unix::fs::{OpenOptionsExt, symlink},
    path::{Path, PathBuf},
};

fn safe_dir(root: &Path, rel: &Path) -> Result<PathBuf> {
    let parent = root
        .parent()
        .ok_or_else(|| anyhow::anyhow!("invalid view root"))?;
    fs::create_dir_all(parent)?;
    match fs::symlink_metadata(root) {
        Ok(m) if m.is_dir() => {}
        Ok(m) => {
            if m.is_symlink() || m.is_file() {
                fs::remove_file(root)?;
            } else {
                bail!("invalid view root");
            }
            fs::create_dir(root)?;
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => fs::create_dir(root)?,
        Err(e) => return Err(e.into()),
    }
    let mut current = root.to_path_buf();
    for part in rel.components() {
        if !matches!(part, std::path::Component::Normal(_)) {
            bail!("invalid view ancestor");
        }
        current.push(part);
        match fs::symlink_metadata(&current) {
            Ok(meta) if meta.is_dir() => {}
            Ok(meta) => {
                if meta.is_symlink() || meta.is_file() {
                    fs::remove_file(&current)?;
                } else {
                    bail!("invalid view ancestor type");
                }
                fs::create_dir(&current)?;
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => fs::create_dir(&current)?,
            Err(e) => return Err(e.into()),
        }
    }
    Ok(current)
}
pub fn publish(layout: &Layout, host: &str, logical: &str, replica: bool) -> Result<()> {
    if !valid_host(host) || !valid_rel(logical) {
        bail!("invalid view path");
    }
    let root = layout.view(host);
    let target = if replica {
        layout.replica(host)
    } else {
        layout.raw(host)
    }
    .join(logical)
    .canonicalize()?;
    let leaf = root.join(logical);
    let relative_parent = Path::new(logical).parent().unwrap();
    safe_dir(&root, relative_parent)?;
    let tmp = leaf
        .parent()
        .unwrap()
        .join(format!(".link-{}.tmp", uuid::Uuid::new_v4()));
    symlink(&target, &tmp)?;
    if fs::symlink_metadata(&leaf).is_ok_and(|meta| meta.is_dir()) {
        fs::remove_dir_all(&leaf)?;
    }
    fs::rename(&tmp, &leaf)?;
    Ok(())
}
pub fn roots(layout: &Layout, host: &str) -> Result<()> {
    if !valid_host(host) {
        bail!("invalid host");
    }
    let view = layout.view(host);
    let dir = safe_dir(&view, Path::new(".sess-meta"))?;
    let src = layout.raw(host).join(".sess-meta/roots.json");
    let value = match fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(&src)
    {
        Ok(file) => {
            super::ensure_contained(&layout.raw(host), &src)?;
            if !file.metadata()?.is_file() {
                bail!("roots.json not regular");
            }
            let mut bytes = Vec::new();
            file.take(65537).read_to_end(&mut bytes)?;
            if bytes.len() > 65536 {
                bail!("roots.json too large");
            }
            let value: serde_json::Value = serde_json::from_slice(&bytes)?;
            if value.get("schema").and_then(|x| x.as_str()) != Some("sess-roots.v1")
                || value.get("host").and_then(|x| x.as_str()) != Some(host)
            {
                bail!("invalid roots.json");
            }
            value
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            serde_json::json!({"schema":"sess-roots.v1","host":host,"sender_home":null,"extra_roots":[]})
        }
        Err(e) => return Err(e.into()),
    };
    let tmp = dir.join(format!(".roots-{}.tmp", uuid::Uuid::new_v4()));
    fs::write(&tmp, serde_json::to_vec_pretty(&value)?)?;
    fs::rename(tmp, dir.join("roots.json"))?;
    Ok(())
}
