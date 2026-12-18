use super::receipt::Receipt;
use anyhow::Result;
use rusqlite::{Connection, params};
use std::path::Path;

pub fn open(state: &Path) -> Result<Connection> {
    std::fs::create_dir_all(state.join("state"))?;
    let db = Connection::open(state.join("state/ledger.db"))?;
    db.execute_batch("PRAGMA journal_mode=WAL; PRAGMA busy_timeout=5000; PRAGMA synchronous=FULL;
        CREATE TABLE IF NOT EXISTS archive_entries (host TEXT NOT NULL, logical_path TEXT NOT NULL, sha256 TEXT NOT NULL, physical_rel TEXT NOT NULL, storage_class TEXT NOT NULL, size_bytes INTEGER NOT NULL, first_verified_at INTEGER NOT NULL, last_verified_at INTEGER NOT NULL, source TEXT NOT NULL, PRIMARY KEY(host,logical_path,sha256,physical_rel));
        CREATE INDEX IF NOT EXISTS idx_archive_verify ON archive_entries(host,logical_path,sha256);
        CREATE INDEX IF NOT EXISTS idx_archive_live ON archive_entries(host,logical_path,storage_class);")?;
    Ok(db)
}
pub fn upsert(db: &Connection, r: &Receipt) -> Result<()> {
    db.execute("INSERT INTO archive_entries VALUES (?1,?2,?3,?4,?5,?6,COALESCE((SELECT MIN(first_verified_at) FROM archive_entries WHERE host=?1 AND logical_path=?2 AND sha256=?3),?7),?7,?8) ON CONFLICT(host,logical_path,sha256,physical_rel) DO UPDATE SET first_verified_at=MIN(archive_entries.first_verified_at,excluded.first_verified_at),last_verified_at=excluded.last_verified_at,size_bytes=excluded.size_bytes", params![r.host,r.logical_path,r.sha256,r.physical_rel,r.storage_class,r.size_bytes,r.received_at,r.source])?;
    if r.storage_class == "raw_live" || r.storage_class == "sqlite_replica" {
        db.execute("DELETE FROM archive_entries WHERE host=?1 AND physical_rel=?2 AND storage_class=?3 AND sha256!=?4", params![r.host,r.physical_rel,r.storage_class,r.sha256])?;
    }
    Ok(())
}
pub fn exists(db: &Connection, r: &Receipt) -> Result<bool> {
    Ok(db.query_row("SELECT EXISTS(SELECT 1 FROM archive_entries WHERE host=?1 AND logical_path=?2 AND sha256=?3 AND physical_rel=?4)", params![r.host,r.logical_path,r.sha256,r.physical_rel], |row| row.get::<_, bool>(0))?)
}
