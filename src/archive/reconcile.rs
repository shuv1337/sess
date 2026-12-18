use super::{
    HostLock, Layout,
    guard::NasGuard,
    hash_file, ledger,
    receipt::{self, Receipt},
    valid_host, valid_rel, view,
};
use anyhow::Result;
use rusqlite::Connection;
use std::collections::HashMap;
use walkdir::WalkDir;
fn now() -> i64 {
    chrono::Utc::now().timestamp_millis()
}
pub fn record(
    layout: &Layout,
    host: &str,
    physical: &str,
    replica: bool,
    source: &str,
) -> Result<Receipt> {
    let (root, logical, class) = if replica {
        if !physical.ends_with(".db") {
            anyhow::bail!("invalid replica sidecar");
        }
        (layout.replica(host), physical.to_owned(), "sqlite_replica")
    } else if let Some(rest) = physical.strip_prefix("versions/") {
        let (version, logical) = rest
            .split_once('/')
            .ok_or_else(|| anyhow::anyhow!("invalid version"))?;
        if let Some(archive) = version.strip_prefix("recovered-") {
            // Track R imports keep displaced recovered copies per Borg archive.
            if !super::valid_archive_id(archive) {
                anyhow::bail!("invalid version");
            }
        } else {
            // Receiver-generated names add a UUID after the UTC timestamp.
            let ts = if let Some((ts, id)) = version.split_once('-') {
                uuid::Uuid::parse_str(id)?;
                ts
            } else {
                version
            };
            super::ssh_cmd::check_backup(&format!("versions/{ts}"))?;
        }
        (layout.raw(host), logical.to_owned(), "raw_versioned")
    } else {
        (layout.raw(host), physical.to_owned(), "raw_live")
    };
    if !valid_rel(&logical) {
        anyhow::bail!("invalid logical path");
    }
    let (sha, size) = hash_file(&root, &root.join(physical))?;
    Ok(Receipt {
        schema: "sess-receipt.v1".into(),
        host: host.into(),
        logical_path: logical,
        physical_rel: physical.into(),
        storage_class: class.into(),
        size_bytes: size,
        sha256: sha,
        received_at: now(),
        source: source.into(),
    })
}
pub fn publish_with_db(layout: &Layout, db: &Connection, r: &Receipt) -> Result<()> {
    ledger::upsert(db, r)?;
    if r.storage_class != "raw_versioned" {
        receipt::append(&layout.state, r)?;
        view::publish(
            layout,
            &r.host,
            &r.logical_path,
            r.storage_class == "sqlite_replica",
        )?;
    }
    Ok(())
}
pub fn publish(layout: &Layout, r: &Receipt) -> Result<()> {
    let db = ledger::open(&layout.state)?;
    publish_with_db(layout, &db, r)?;
    view::roots(layout, &r.host)
}
pub fn run(layout: &Layout, guard: &dyn NasGuard, host: &str) -> Result<usize> {
    if !valid_host(host) {
        anyhow::bail!("invalid host");
    }
    guard.check()?;
    let _lock = HostLock::take(&layout.state, host)?;
    let db = ledger::open(&layout.state)?;
    let mut latest: HashMap<String, String> = HashMap::new();
    for r in receipt::read(&layout.state, host)? {
        latest.insert(r.physical_rel, r.sha256);
    }
    let mut count = 0;
    for (root, replica) in [(layout.raw(host), false), (layout.replica(host), true)] {
        if !root.exists() {
            continue;
        }
        let walker = WalkDir::new(&root)
            .follow_links(false)
            .into_iter()
            .filter_entry(|e| {
                let name = e.file_name().to_string_lossy();
                !name.starts_with(".sess-stage-") && !name.starts_with(super::IMPORT_TMP_PREFIX)
            });
        for entry in walker {
            let entry = entry?;
            if !entry.file_type().is_file() {
                continue;
            }
            let rel = entry
                .path()
                .strip_prefix(&root)?
                .to_str()
                .ok_or_else(|| anyhow::anyhow!("invalid UTF-8 path"))?;
            if rel == ".sess-meta/roots.json"
                || rel.starts_with(".sess-xfer-")
                || replica && !rel.ends_with(".db")
            {
                continue;
            }
            let r = record(layout, host, rel, replica, "reconcile")?;
            let in_ledger = ledger::exists(&db, &r)?;
            let in_receipts = latest.get(rel) == Some(&r.sha256);
            guard.check()?;
            if !in_ledger {
                ledger::upsert(&db, &r)?;
            }
            if r.storage_class != "raw_versioned" {
                if !in_receipts {
                    receipt::append(&layout.state, &r)?;
                    count += 1;
                    latest.insert(rel.into(), r.sha256.clone());
                }
                view::publish(layout, host, &r.logical_path, replica)?;
            }
        }
    }
    view::roots(layout, host)?;
    guard.check()?;
    Ok(count)
}
