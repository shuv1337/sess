use super::{
    HostLock, Layout,
    guard::NasGuard,
    hash_file, ledger,
    receipt::{self, Receipt},
    valid_host, valid_rel, view,
};
use anyhow::Result;
use std::collections::HashSet;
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
        (layout.replica(host), physical.to_owned(), "sqlite_replica")
    } else if let Some(rest) = physical.strip_prefix("versions/") {
        let (ts, logical) = rest
            .split_once('/')
            .ok_or_else(|| anyhow::anyhow!("invalid version"))?;
        super::ssh_cmd::check_backup(&format!("versions/{ts}"))?;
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
pub fn publish(layout: &Layout, r: &Receipt) -> Result<()> {
    let db = ledger::open(&layout.state)?;
    ledger::upsert(&db, r)?;
    receipt::append(&layout.state, r)?;
    if r.storage_class != "raw_versioned" {
        view::publish(
            layout,
            &r.host,
            &r.logical_path,
            r.storage_class == "sqlite_replica",
        )?;
    }
    view::roots(layout, &r.host)?;
    Ok(())
}
pub fn run(layout: &Layout, guard: &dyn NasGuard, host: &str) -> Result<usize> {
    if !valid_host(host) {
        anyhow::bail!("invalid host");
    }
    guard.check()?;
    let _lock = HostLock::take(&layout.state, host)?;
    let db = ledger::open(&layout.state)?;
    let previous: HashSet<_> = receipt::read(&layout.state, host)?
        .into_iter()
        .map(|r| (r.physical_rel, r.sha256))
        .collect();
    let mut count = 0;
    for (root, replica) in [(layout.raw(host), false), (layout.replica(host), true)] {
        if !root.exists() {
            continue;
        }
        for entry in WalkDir::new(&root).follow_links(false) {
            let entry = entry?;
            if !entry.file_type().is_file() {
                continue;
            }
            let rel = entry
                .path()
                .strip_prefix(&root)?
                .to_str()
                .ok_or_else(|| anyhow::anyhow!("invalid UTF-8 path"))?;
            if rel.starts_with(".sess-xfer-") {
                continue;
            }
            let r = match record(layout, host, rel, replica, "reconcile") {
                Ok(r) => r,
                Err(_) => continue,
            };
            let in_ledger = ledger::exists(&db, &r)?;
            let in_receipts = previous.contains(&(r.physical_rel.clone(), r.sha256.clone()));
            guard.check()?;
            if !in_ledger {
                ledger::upsert(&db, &r)?;
            }
            if !in_receipts {
                receipt::append(&layout.state, &r)?;
                count += 1;
            }
            if r.storage_class != "raw_versioned" {
                view::publish(layout, host, &r.logical_path, replica)?;
            }
        }
    }
    view::roots(layout, host)?;
    guard.check()?;
    Ok(count)
}
