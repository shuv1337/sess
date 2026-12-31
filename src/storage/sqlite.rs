use std::collections::{HashMap, HashSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::thread;
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use rusqlite::{
    Connection, ErrorCode, OpenFlags, OptionalExtension, Transaction, TransactionBehavior,
    types::Type as SqliteType,
};

#[cfg(test)]
use rusqlite::types::Value as SqliteValue;

use crate::connectors::source_home::SourceHomeConfig;
use crate::model::{
    Agent, Conversation, ConversationLink, ConversationMetadata, DEFAULT_HOST, Message, Role,
    S2CODE_PROVIDER_LINK_KIND, SourceDigest, SourceFile, UsageGrain, UsageMetadata, UsageRecord,
    validate_host,
};
use crate::receipts::{FileIdentity, ReceiptCursor};
use crate::usage::{ConversationLabel, SourceCoverage, TokenCounts, UsageDataset, UsageEventRow};

/// A DB row whose backing source file is missing on disk.
#[derive(Debug, Clone)]
pub struct MissingSource {
    pub id: i64,
    pub agent: Agent,
    pub source_path: PathBuf,
}

/// Outcome of a stale-deletion sweep.
///
/// `deleted_*` are the rows that were actually removed from SQLite. `uncertain_paths`
/// are rows where the existence check returned an error (permission denied,
/// transient mount errors, etc.) — those rows are intentionally kept.
#[derive(Debug, Default, Clone)]
pub struct StaleDeletionSummary {
    pub deleted_ids: Vec<i64>,
    pub deleted_paths: Vec<PathBuf>,
    pub uncertain_paths: Vec<(i64, PathBuf, String)>,
}

pub type MissingSourceClassification = (Vec<MissingSource>, Vec<(i64, PathBuf, String)>);

const BUSY_TIMEOUT: Duration = Duration::from_secs(5);

/// Data-dir setting: `on` makes this an archive index. Rows are never
/// deleted because a source disappeared, and stale cleanup cannot be enabled.
pub const ARCHIVE_MODE_KEY: &str = "archive_mode";
/// Data-dir setting: host label stamped on locally scanned conversations.
pub const DEFAULT_HOST_KEY: &str = "default_host";
/// Doc format of the Tantivy documents; removing it forces a rebuild.
pub const TANTIVY_DOC_VERSION_KEY: &str = "tantivy_doc_version";

/// Existing-row lookup for a source on one host and agent.
const SOURCE_KEY_LOOKUP_SQL: &str = "SELECT id, source_path, logical_source_key FROM conversations
     WHERE host = ?1 AND agent = ?2 AND logical_source_key = ?3";
/// s2code's header thread ID identifies its row on one host.
const S2CODE_THREAD_LOOKUP_SQL: &str =
    "SELECT id, source_path, logical_source_key FROM conversations
     WHERE host = ?1 AND agent = 's2code' AND external_id = ?2
     ORDER BY id LIMIT 1";

/// Data-dir setting: JSON array of source homes (`SourceHomeConfig`). When
/// non-empty, indexing reads these hosts' archived homes instead of the
/// local home.
pub const SOURCE_HOMES_KEY: &str = "source_homes_json";

fn receipt_in_flight_key(host: &str) -> String {
    format!("receipt_in_flight:{host}")
}

/// Scan cursor of one `(host, agent)`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct HostScanState {
    pub parser_revision: Option<String>,
    pub redactor_fingerprint: Option<String>,
    pub root_fingerprint: Option<String>,
    pub last_scan_ts: Option<i64>,
    pub complete: bool,
}

/// A file digest verified against its receipt, keyed by `(host, logical_path)`.
///
/// Stored in the additive `verified_receipt_digests` table so a later receipt
/// batch can accept an unchanged file without re-reading it. The identity
/// fields must all match the file currently on disk and `sha256` must equal
/// the receipt's digest for the row to count as a cache hit.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VerifiedReceiptDigest {
    pub dev: u64,
    pub ino: u64,
    pub size: u64,
    pub mtime_sec: i64,
    pub mtime_nsec: i64,
    pub ctime_sec: i64,
    pub ctime_nsec: i64,
    pub sha256: String,
}

impl VerifiedReceiptDigest {
    pub fn from_identity(identity: &FileIdentity, sha256: String) -> Self {
        let (dev, ino, size, mtime_sec, mtime_nsec, ctime_sec, ctime_nsec) =
            identity.cache_fields();
        Self {
            dev,
            ino,
            size,
            mtime_sec,
            mtime_nsec,
            ctime_sec,
            ctime_nsec,
            sha256,
        }
    }

    pub fn matches_identity(&self, identity: &FileIdentity) -> bool {
        (
            self.dev,
            self.ino,
            self.size,
            self.mtime_sec,
            self.mtime_nsec,
            self.ctime_sec,
            self.ctime_nsec,
        ) == identity.cache_fields()
    }
}

/// Additive table for [`VerifiedReceiptDigest`]. It is created outside the
/// versioned migrations so rolling back to an older build that only knows
/// `schema_migrations` version 7 remains compatible.
const VERIFIED_RECEIPT_DIGESTS_SCHEMA: &str = "
    CREATE TABLE IF NOT EXISTS verified_receipt_digests (
        host         TEXT NOT NULL,
        logical_path TEXT NOT NULL,
        dev          INTEGER NOT NULL,
        ino          INTEGER NOT NULL,
        size         INTEGER NOT NULL,
        mtime_sec    INTEGER NOT NULL,
        mtime_nsec   INTEGER NOT NULL,
        ctime_sec    INTEGER NOT NULL,
        ctime_nsec   INTEGER NOT NULL,
        sha256       TEXT NOT NULL,
        PRIMARY KEY (host, logical_path)
    )";

/// Additive table tracking which OpenCode session IDs each host's physical
/// store held at the last successful scan, so targeted receipt rescans still
/// rebuild sessions removed from the targeted store but present in a sibling.
const OPENCODE_STORE_SESSIONS_SCHEMA: &str = "
    CREATE TABLE IF NOT EXISTS opencode_store_sessions (
        host       TEXT NOT NULL,
        store_path TEXT NOT NULL,
        session_id TEXT NOT NULL,
        PRIMARY KEY (host, store_path, session_id)
    )";

/// Additive table recording which OpenCode stores have a complete membership
/// baseline for a host. Partial sibling contributions never seed it.
const OPENCODE_STORE_BASELINES_SCHEMA: &str = "
    CREATE TABLE IF NOT EXISTS opencode_store_baselines (
        host       TEXT NOT NULL,
        store_path TEXT NOT NULL,
        PRIMARY KEY (host, store_path)
    )";

/// Settings `sess config` changes together.
#[derive(Debug, Default, Clone)]
pub struct ConfigUpdate<'a> {
    pub archive_mode: Option<bool>,
    pub stale_cleanup: Option<bool>,
    pub default_host: Option<&'a str>,
}

/// What `Storage::apply_config` changed.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct ConfigOutcome {
    /// Stale cleanup was on and archive mode turned it off.
    pub stale_cleanup_forced_off: bool,
    /// Default host before the update.
    pub previous_host: String,
    /// Conversations relabelled from the previous default host.
    pub relabelled: usize,
}

fn archive_mode_on(conn: &Connection) -> Result<bool> {
    Ok(conn
        .query_row(
            "SELECT value FROM meta WHERE key = ?",
            [ARCHIVE_MODE_KEY],
            |row| row.get::<_, String>(0),
        )
        .optional()?
        .as_deref()
        == Some("on"))
}

fn enable_wal(conn: &Connection) -> rusqlite::Result<()> {
    let deadline = Instant::now() + BUSY_TIMEOUT;
    loop {
        // Switching from rollback journaling to WAL upgrades a lock. SQLite
        // can return BUSY without calling its busy handler.
        match conn.pragma_update(None, "journal_mode", "WAL") {
            Err(error)
                if error.sqlite_error_code() == Some(ErrorCode::DatabaseBusy)
                    && Instant::now() < deadline =>
            {
                thread::sleep(Duration::from_millis(10));
            }
            result => return result,
        }
    }
}

fn invalid_persisted_enum(column: usize, kind: &str, value: &str) -> rusqlite::Error {
    rusqlite::Error::FromSqlConversionFailure(
        column,
        SqliteType::Text,
        Box::new(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!("Unknown persisted {kind}: {value}"),
        )),
    )
}

/// Build a SQL condition matching a workspace column against project-scope
/// roots. NULL/empty workspaces always match (unknown cwd stays visible).
/// Returns the condition and its positional parameters, in order.
fn scope_condition(column: &str, roots: &[String]) -> (String, Vec<String>) {
    let mut clauses = vec![format!("{column} IS NULL"), format!("{column} = ''")];
    let mut params = Vec::new();
    for root in roots {
        let root = root.trim_end_matches('/');
        if root.is_empty() {
            continue;
        }
        clauses.push(format!("{column} = ?"));
        params.push(root.to_string());
        clauses.push(format!("{column} LIKE ? ESCAPE '\\'"));
        params.push(format!("{}/%", escape_like(root)));
    }
    (format!("({})", clauses.join(" OR ")), params)
}

fn escape_like(s: &str) -> String {
    s.replace('\\', "\\\\")
        .replace('%', "\\%")
        .replace('_', "\\_")
}

fn agent_from_slug(slug: &str, column: usize) -> rusqlite::Result<Agent> {
    match slug {
        "antigravity" => Ok(Agent::Antigravity),
        "claude_code" => Ok(Agent::ClaudeCode),
        "codex" => Ok(Agent::Codex),
        "cursor" => Ok(Agent::Cursor),
        "factory" => Ok(Agent::Factory),
        "hermes" => Ok(Agent::Hermes),
        "oh_my_pi" => Ok(Agent::OhMyPi),
        "opencode" => Ok(Agent::OpenCode),
        "pi_agent" => Ok(Agent::PiAgent),
        "prime_agent" => Ok(Agent::PrimeAgent),
        "s2code" => Ok(Agent::S2Code),
        "shuvlr" => Ok(Agent::Shuvlr),
        _ => Err(invalid_persisted_enum(column, "agent", slug)),
    }
}

fn role_from_slug(slug: &str, column: usize) -> rusqlite::Result<Role> {
    match slug {
        "user" => Ok(Role::User),
        "assistant" => Ok(Role::Assistant),
        "tool" => Ok(Role::Tool),
        "system" => Ok(Role::System),
        _ => Err(invalid_persisted_enum(column, "message role", slug)),
    }
}

fn usage_grain_from_slug(slug: &str, column: usize) -> rusqlite::Result<UsageGrain> {
    match slug {
        "event" => Ok(UsageGrain::Event),
        "interval_aggregate" => Ok(UsageGrain::IntervalAggregate),
        "session_aggregate" => Ok(UsageGrain::SessionAggregate),
        _ => Err(invalid_persisted_enum(column, "usage grain", slug)),
    }
}

fn latest_supported_schema_version() -> u32 {
    MIGRATIONS.last().map_or(0, |migration| migration.version)
}

fn migration_table_exists(conn: &Connection) -> Result<bool> {
    Ok(conn.query_row(
        "SELECT EXISTS(
             SELECT 1 FROM sqlite_master
             WHERE type = 'table' AND name = 'schema_migrations'
         )",
        [],
        |row| row.get(0),
    )?)
}

fn ensure_supported_schema_version(conn: &Connection) -> Result<()> {
    ensure_supported_schema_version_max(conn, latest_supported_schema_version())
}

fn ensure_supported_schema_version_max(conn: &Connection, max_supported: u32) -> Result<()> {
    if !migration_table_exists(conn)? {
        return Ok(());
    }

    let version: Option<i64> =
        conn.query_row("SELECT MAX(version) FROM schema_migrations", [], |row| {
            row.get(0)
        })?;
    if let Some(version) = version {
        let supported = i64::from(max_supported);
        if version > supported {
            anyhow::bail!(
                "Database schema version {version} is newer than this sess build supports ({supported})"
            );
        }
        if version < 0 {
            anyhow::bail!("Database contains an invalid negative schema version: {version}");
        }
    }
    Ok(())
}

fn migrations_are_current(conn: &Connection) -> Result<bool> {
    if !migration_table_exists(conn)? {
        return Ok(false);
    }
    ensure_supported_schema_version(conn)?;
    for migration in MIGRATIONS {
        let applied = conn
            .query_row(
                "SELECT 1 FROM schema_migrations WHERE version = ?",
                [migration.version],
                |row| row.get::<_, i64>(0),
            )
            .optional()?
            .is_some();
        if !applied {
            return Ok(false);
        }
    }
    Ok(true)
}

fn migration_is_applied(conn: &Connection, version: u32) -> Result<bool> {
    Ok(conn
        .query_row(
            "SELECT 1 FROM schema_migrations WHERE version = ?",
            [version],
            |row| row.get::<_, i64>(0),
        )
        .optional()?
        .is_some())
}

fn table_has_column(conn: &Connection, table: &str, column: &str) -> Result<bool> {
    Ok(conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM pragma_table_info(?1) WHERE name = ?2)",
        [table, column],
        |row| row.get(0),
    )?)
}

/// Holds the connection-level pragmas a table rebuild needs for as long as
/// the migration transaction runs, and restores them on every exit path.
///
/// `foreign_keys` cannot change inside a transaction, so the guard must be
/// taken before `BEGIN`. `legacy_alter_table` keeps `RENAME` from rewriting
/// child foreign keys.
struct TableRebuildGuard<'conn> {
    conn: &'conn Connection,
}

impl<'conn> TableRebuildGuard<'conn> {
    fn acquire(conn: &'conn Connection) -> Result<Self> {
        if !conn.is_autocommit() {
            anyhow::bail!("Table-rebuild migrations must start outside a transaction");
        }
        let guard = Self { conn };
        conn.execute_batch("PRAGMA foreign_keys = OFF; PRAGMA legacy_alter_table = ON;")
            .context("Failed to prepare connection for table-rebuild migration")?;
        let foreign_keys: i64 = conn.pragma_query_value(None, "foreign_keys", |row| row.get(0))?;
        if foreign_keys != 0 {
            anyhow::bail!("SQLite refused to disable foreign keys for a table rebuild");
        }
        Ok(guard)
    }
}

impl Drop for TableRebuildGuard<'_> {
    fn drop(&mut self) {
        if let Err(error) = self
            .conn
            .execute_batch("PRAGMA legacy_alter_table = OFF; PRAGMA foreign_keys = ON;")
        {
            tracing::error!("Failed to restore pragmas after table-rebuild migration: {error}");
        }
    }
}

fn ensure_foreign_keys_consistent(conn: &Connection, migration: &Migration) -> Result<()> {
    let mut stmt = conn.prepare("PRAGMA foreign_key_check")?;
    let violations = stmt
        .query_map([], |row| {
            Ok(format!(
                "{} rowid {:?} -> {}",
                row.get::<_, String>(0)?,
                row.get::<_, Option<i64>>(1)?,
                row.get::<_, String>(2)?
            ))
        })?
        .take(5)
        .collect::<Result<Vec<_>, _>>()?;
    if !violations.is_empty() {
        anyhow::bail!(
            "Migration {} ({}) would leave foreign key violations: {}",
            migration.version,
            migration.name,
            violations.join("; ")
        );
    }
    Ok(())
}

/// Migration definition
pub struct Migration {
    pub version: u32,
    pub name: &'static str,
    pub sql: &'static str,
    /// Recreates a parent table, so it runs with foreign keys off and must
    /// leave `PRAGMA foreign_key_check` empty before it commits.
    pub requires_table_rebuild: bool,
}

pub const MIGRATIONS: &[Migration] = &[
    Migration {
        version: 1,
        name: "initial",
        sql: include_str!("migrations/001_initial.sql"),
        requires_table_rebuild: false,
    },
    Migration {
        version: 2,
        name: "add_embeddings",
        sql: include_str!("migrations/002_add_embeddings.sql"),
        requires_table_rebuild: false,
    },
    Migration {
        version: 3,
        name: "add_usage_events",
        sql: include_str!("migrations/003_add_usage_events.sql"),
        requires_table_rebuild: false,
    },
    Migration {
        version: 4,
        name: "usage_provenance",
        sql: include_str!("migrations/004_usage_provenance.sql"),
        requires_table_rebuild: false,
    },
    Migration {
        version: 5,
        name: "redaction_compatibility_fence",
        sql: include_str!("migrations/005_redaction_fence.sql"),
        requires_table_rebuild: false,
    },
    Migration {
        version: 6,
        name: "conversation_links",
        sql: include_str!("migrations/006_conversation_links.sql"),
        requires_table_rebuild: false,
    },
    Migration {
        version: 7,
        name: "multi_host_archive",
        sql: include_str!("migrations/007_multi_host_archive.sql"),
        requires_table_rebuild: true,
    },
];

/// Storage statistics
#[derive(Debug, Clone, Default)]
pub struct StorageStats {
    pub total_conversations: usize,
    pub total_messages: usize,
    pub by_agent: HashMap<Agent, AgentStats>,
    pub by_host: HashMap<String, AgentStats>,
    pub db_size_bytes: u64,
    pub last_indexed_at: Option<i64>,
}

#[derive(Debug, Clone, Default)]
pub struct AgentStats {
    pub conversations: usize,
    pub messages: usize,
}

/// Upsert outcome
#[derive(Debug, Clone)]
pub struct UpsertOutcome {
    pub conversation_id: i64,
    pub changed: bool,
    pub inserted: bool,
}

#[derive(Debug, Clone)]
pub struct StoredMessageText {
    pub id: i64,
    pub content: String,
}

#[derive(Debug, Clone)]
pub struct StoredConversationText {
    pub id: i64,
    pub title: Option<String>,
    pub messages: Vec<StoredMessageText>,
    pub usage: Vec<StoredUsageText>,
}

#[derive(Debug, Clone)]
pub struct StoredUsageText {
    pub id: i64,
    pub task: Option<String>,
    pub billing_base_url: Option<String>,
}

#[derive(Debug, Clone)]
pub struct StoredMessageTextUpdate {
    pub id: i64,
    pub content: String,
}

#[derive(Debug, Clone)]
pub struct StoredConversationTextUpdate {
    pub id: i64,
    pub title: Option<String>,
    pub title_changed: bool,
    pub messages: Vec<StoredMessageTextUpdate>,
    pub usage: Vec<StoredUsageTextUpdate>,
}

#[derive(Debug, Clone)]
pub struct StoredUsageTextUpdate {
    pub id: i64,
    pub task: Option<String>,
    pub billing_base_url: Option<String>,
}

pub struct LinkedSearchOwner {
    pub conversation_id: i64,
    pub host: String,
    pub thread_id: Option<String>,
    pub title: Option<String>,
    pub workspace: Option<String>,
    pub started_at: Option<i64>,
    pub provider_external_id: Option<String>,
    pub provider_links: Vec<ConversationLink>,
}

/// SQLite storage backend
pub struct Storage {
    conn: Connection,
    path: PathBuf,
    has_conversation_links: bool,
    /// False only for read-only opens of a pre-v7 database, whose rows all
    /// belong to the default local host.
    has_host_columns: bool,
}

impl Storage {
    pub(crate) fn recall_connection(&self) -> &Connection {
        &self.conn
    }

    pub fn set_recall_deadline(&self, deadline: Instant) {
        self.conn
            .progress_handler(1000, Some(move || Instant::now() >= deadline));
    }

    pub fn set_redaction_migration_markers(&self, state: Option<&str>) -> Result<()> {
        let tx = self.conn.unchecked_transaction()?;
        match state {
            Some(value) => {
                tx.execute(
                    "INSERT OR REPLACE INTO meta(key,value) VALUES ('redaction_migration_state',?)",
                    [value],
                )?;
                tx.execute(
                    "DELETE FROM meta WHERE key='redaction_migration_in_progress'",
                    [],
                )?;
            }
            None => {
                tx.execute("DELETE FROM meta WHERE key='redaction_migration_state'", [])?;
                tx.execute("INSERT OR REPLACE INTO meta(key,value) VALUES ('redaction_migration_in_progress','1')", [])?;
            }
        }
        tx.commit()?;
        Ok(())
    }
    /// Open or create the database
    pub fn new(path: &Path) -> Result<Self> {
        fs::create_dir_all(path.parent().unwrap_or(Path::new(".")))
            .context("Failed to create database directory")?;

        let conn = Connection::open(path)
            .with_context(|| format!("Failed to open database at {}", path.display()))?;

        // Bound the WAL transition with our own retries, then use SQLite's
        // busy handler for ordinary contention (including BEGIN IMMEDIATE).
        conn.busy_timeout(Duration::ZERO)
            .context("Failed to configure busy handling for SQLite WAL setup")?;
        enable_wal(&conn).context("Failed to enable SQLite WAL mode")?;
        conn.busy_timeout(BUSY_TIMEOUT)
            .context("Failed to set database busy timeout")?;
        conn.execute_batch(
            "PRAGMA synchronous = NORMAL;
             PRAGMA foreign_keys = ON;
             PRAGMA cache_size = -64000;  -- 64MB
            ",
        )
        .context("Failed to set database pragmas")?;

        let mut storage = Self {
            conn,
            path: path.to_path_buf(),
            has_conversation_links: true,
            has_host_columns: true,
        };

        storage.run_migrations()?;
        storage.ensure_additive_tables()?;

        Ok(storage)
    }

    /// Open an existing database without creating files, changing persistent
    /// journal state, or applying migrations. This is used by index previews
    /// whose contract is filesystem read-only, including against an older schema.
    pub fn open_read_only(path: &Path) -> Result<Option<Self>> {
        Self::open_read_only_with_timeout(path, 5000)
    }

    pub fn open_read_only_with_timeout(path: &Path, busy_timeout_ms: u64) -> Result<Option<Self>> {
        if !path
            .try_exists()
            .with_context(|| format!("Failed to inspect database path {}", path.display()))?
        {
            return Ok(None);
        }

        let conn = Connection::open_with_flags(
            path,
            OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
        )
        .with_context(|| format!("Failed to open database read-only at {}", path.display()))?;
        conn.busy_timeout(Duration::from_millis(busy_timeout_ms))?;
        conn.execute_batch("PRAGMA query_only = ON; PRAGMA foreign_keys = ON;")
            .context("Failed to configure read-only database connection")?;
        ensure_supported_schema_version(&conn)?;
        let has_conversation_links = conn.query_row(
            "SELECT EXISTS(
                SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'conversation_links'
             )",
            [],
            |row| row.get(0),
        )?;

        let has_host_columns = table_has_column(&conn, "conversations", "host")?;

        Ok(Some(Self {
            conn,
            path: path.to_path_buf(),
            has_conversation_links,
            has_host_columns,
        }))
    }

    /// Run database migrations
    fn run_migrations(&mut self) -> Result<()> {
        // Avoid taking a writer lock on every read-oriented CLI invocation once
        // the schema is current. The locked path below rechecks all markers, so
        // this optimistic check does not weaken concurrent first-open safety.
        if migrations_are_current(&self.conn)? {
            return Ok(());
        }

        // A rebuild may already have been applied by another process; the
        // guard is then harmless, and the locked recheck below skips it.
        let rebuild_pending = !migration_table_exists(&self.conn)?
            || MIGRATIONS.iter().try_fold(false, |pending, migration| {
                Ok::<_, anyhow::Error>(
                    pending
                        || (migration.requires_table_rebuild
                            && !migration_is_applied(&self.conn, migration.version)?),
                )
            })?;
        let rebuild_guard = rebuild_pending
            .then(|| TableRebuildGuard::acquire(&self.conn))
            .transpose()?;

        // Acquire the writer lock before inspecting migration markers. A second
        // process opening the same database waits, then observes the markers
        // committed by the first instead of racing the same ALTER statements.
        let tx = Transaction::new_unchecked(&self.conn, TransactionBehavior::Immediate)
            .context("Failed to acquire database migration write lock")?;
        tx.execute(
            "CREATE TABLE IF NOT EXISTS schema_migrations (
                version INTEGER PRIMARY KEY,
                applied_at INTEGER NOT NULL
            )",
            [],
        )?;
        ensure_supported_schema_version(&tx)?;

        for migration in MIGRATIONS {
            if migration_is_applied(&tx, migration.version)? {
                continue;
            }
            if migration.requires_table_rebuild && rebuild_guard.is_none() {
                anyhow::bail!(
                    "Migration {} ({}) requires a table rebuild but foreign keys are still enforced",
                    migration.version,
                    migration.name
                );
            }
            tracing::info!(
                "Applying migration {}: {}",
                migration.version,
                migration.name
            );
            // Schema changes and their markers share this transaction, so
            // interruption cannot leave a partially applied migration.
            tx.execute_batch(migration.sql)?;
            if migration.requires_table_rebuild {
                ensure_foreign_keys_consistent(&tx, migration)?;
            }
            tx.execute(
                "INSERT INTO schema_migrations (version, applied_at) VALUES (?, ?)",
                rusqlite::params![migration.version, chrono::Utc::now().timestamp_millis(),],
            )?;
        }

        tx.commit()?;
        Ok(())
    }

    /// Create additive tables on databases created before they existed,
    /// without adding a schema migration. Checking first keeps read-oriented
    /// opens from taking a writer lock when the tables are already current.
    fn ensure_additive_tables(&self) -> Result<()> {
        self.ensure_verified_receipt_digests_table()?;
        self.ensure_opencode_store_sessions_table()?;
        self.ensure_opencode_store_baselines_table()?;
        Ok(())
    }

    fn verified_receipt_digests_table_compatible(&self) -> Result<bool> {
        let exists: bool = self.conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_master
             WHERE type = 'table' AND name = 'verified_receipt_digests')",
            [],
            |row| row.get(0),
        )?;
        if !exists {
            return Ok(false);
        }
        let columns: i64 = self.conn.query_row(
            "SELECT COUNT(*) FROM pragma_table_info('verified_receipt_digests')
             WHERE name IN ('ctime_sec', 'ctime_nsec')",
            [],
            |row| row.get(0),
        )?;
        Ok(columns == 2)
    }

    fn ensure_verified_receipt_digests_table(&self) -> Result<()> {
        if self.verified_receipt_digests_table_compatible()? {
            return Ok(());
        }
        let tx = Transaction::new_unchecked(&self.conn, TransactionBehavior::Immediate)?;
        // Recheck under the write lock: another opener may have replaced the
        // older table already.
        let exists: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_master
             WHERE type = 'table' AND name = 'verified_receipt_digests')",
            [],
            |row| row.get(0),
        )?;
        if exists {
            let columns: i64 = tx.query_row(
                "SELECT COUNT(*) FROM pragma_table_info('verified_receipt_digests')
                 WHERE name IN ('ctime_sec', 'ctime_nsec')",
                [],
                |row| row.get(0),
            )?;
            if columns != 2 {
                tx.execute_batch("DROP TABLE verified_receipt_digests")?;
                tx.execute_batch(VERIFIED_RECEIPT_DIGESTS_SCHEMA)?;
            }
        } else {
            tx.execute_batch(VERIFIED_RECEIPT_DIGESTS_SCHEMA)?;
        }
        tx.commit()?;
        Ok(())
    }

    fn ensure_opencode_store_sessions_table(&self) -> Result<()> {
        let exists: bool = self.conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_master
             WHERE type = 'table' AND name = 'opencode_store_sessions')",
            [],
            |row| row.get(0),
        )?;
        if exists {
            return Ok(());
        }
        let tx = Transaction::new_unchecked(&self.conn, TransactionBehavior::Immediate)?;
        tx.execute_batch(OPENCODE_STORE_SESSIONS_SCHEMA)?;
        tx.commit()?;
        Ok(())
    }

    fn ensure_opencode_store_baselines_table(&self) -> Result<()> {
        let exists: bool = self.conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_master
             WHERE type = 'table' AND name = 'opencode_store_baselines')",
            [],
            |row| row.get(0),
        )?;
        if exists {
            return Ok(());
        }
        let tx = Transaction::new_unchecked(&self.conn, TransactionBehavior::Immediate)?;
        tx.execute_batch(OPENCODE_STORE_BASELINES_SCHEMA)?;
        tx.commit()?;
        Ok(())
    }

    fn verified_receipt_digest_from_row(
        row: &rusqlite::Row<'_>,
    ) -> rusqlite::Result<(String, VerifiedReceiptDigest)> {
        Ok((
            row.get::<_, String>(0)?,
            VerifiedReceiptDigest {
                dev: row.get::<_, i64>(1)? as u64,
                ino: row.get::<_, i64>(2)? as u64,
                size: row.get::<_, i64>(3)? as u64,
                mtime_sec: row.get::<_, i64>(4)?,
                mtime_nsec: row.get::<_, i64>(5)?,
                ctime_sec: row.get::<_, i64>(6)?,
                ctime_nsec: row.get::<_, i64>(7)?,
                sha256: row.get::<_, String>(8)?,
            },
        ))
    }

    /// Persisted verified receipt digests for `host` and the given logical
    /// paths, keyed by logical path. Loading only the batch's paths avoids
    /// reading the host's whole cache history on every receipt poll.
    pub fn verified_receipt_digests_for(
        &self,
        host: &str,
        logical_paths: &[String],
    ) -> Result<HashMap<String, VerifiedReceiptDigest>> {
        let mut digests = HashMap::new();
        for chunk in logical_paths.chunks(400) {
            let placeholders = std::iter::repeat_n("?", chunk.len())
                .collect::<Vec<_>>()
                .join(",");
            let sql = format!(
                "SELECT logical_path, dev, ino, size, mtime_sec, mtime_nsec,
                        ctime_sec, ctime_nsec, sha256
                 FROM verified_receipt_digests
                 WHERE host = ? AND logical_path IN ({placeholders})"
            );
            let mut statement = self.conn.prepare(&sql)?;
            let rows = statement.query_map(
                rusqlite::params_from_iter(
                    std::iter::once(host).chain(chunk.iter().map(String::as_str)),
                ),
                Self::verified_receipt_digest_from_row,
            )?;
            for row in rows {
                let (logical_path, digest) = row?;
                digests.insert(logical_path, digest);
            }
        }
        Ok(digests)
    }

    /// Insert or update the cached digest for one `(host, logical_path)`.
    pub fn upsert_verified_receipt_digest(
        &self,
        host: &str,
        logical_path: &str,
        identity: &FileIdentity,
        sha256: &str,
    ) -> Result<()> {
        let tx = self.conn.unchecked_transaction()?;
        self.write_verified_receipt_digest(&tx, host, logical_path, identity, sha256)?;
        tx.commit()?;
        Ok(())
    }

    /// Batch version of [`Self::upsert_verified_receipt_digest`] in one
    /// transaction, so verifying many files does not commit per file.
    pub fn upsert_verified_receipt_digests(
        &self,
        host: &str,
        entries: &[(String, FileIdentity, String)],
    ) -> Result<()> {
        if entries.is_empty() {
            return Ok(());
        }
        let tx = self.conn.unchecked_transaction()?;
        for (logical_path, identity, sha256) in entries {
            self.write_verified_receipt_digest(&tx, host, logical_path, identity, sha256)?;
        }
        tx.commit()?;
        Ok(())
    }

    fn write_verified_receipt_digest(
        &self,
        tx: &Transaction<'_>,
        host: &str,
        logical_path: &str,
        identity: &FileIdentity,
        sha256: &str,
    ) -> Result<()> {
        let (dev, ino, size, mtime_sec, mtime_nsec, ctime_sec, ctime_nsec) =
            identity.cache_fields();
        tx.execute(
            "INSERT INTO verified_receipt_digests
                 (host, logical_path, dev, ino, size, mtime_sec, mtime_nsec,
                  ctime_sec, ctime_nsec, sha256)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)
             ON CONFLICT (host, logical_path) DO UPDATE SET
                 dev = excluded.dev,
                 ino = excluded.ino,
                 size = excluded.size,
                 mtime_sec = excluded.mtime_sec,
                 mtime_nsec = excluded.mtime_nsec,
                 ctime_sec = excluded.ctime_sec,
                 ctime_nsec = excluded.ctime_nsec,
                 sha256 = excluded.sha256",
            rusqlite::params![
                host,
                logical_path,
                dev as i64,
                ino as i64,
                size as i64,
                mtime_sec,
                mtime_nsec,
                ctime_sec,
                ctime_nsec,
                sha256,
            ],
        )?;
        Ok(())
    }

    /// Whether `host` has an OpenCode store/session membership baseline.
    pub fn has_opencode_store_sessions(&self, host: &str) -> Result<bool> {
        Ok(self.conn.query_row(
            "SELECT EXISTS(
                 SELECT 1 FROM opencode_store_sessions WHERE host = ? LIMIT 1
             )",
            [host],
            |row| row.get(0),
        )?)
    }

    /// Whether `host` already has any indexed OpenCode conversation.
    pub fn has_opencode_conversations(&self, host: &str) -> Result<bool> {
        Ok(self.conn.query_row(
            "SELECT EXISTS(
                 SELECT 1 FROM conversations
                 WHERE host = ? AND agent = 'opencode' LIMIT 1
             )",
            [host],
            |row| row.get(0),
        )?)
    }

    /// Previous OpenCode store-to-session membership for `host`, keyed by
    /// archive-relative logical store path.
    pub fn opencode_store_sessions(&self, host: &str) -> Result<HashMap<String, HashSet<String>>> {
        let mut statement = self
            .conn
            .prepare("SELECT store_path, session_id FROM opencode_store_sessions WHERE host = ?")?;
        let rows = statement.query_map([host], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
        })?;
        let mut stores: HashMap<String, HashSet<String>> = HashMap::new();
        for row in rows {
            let (store_path, session_id) = row?;
            stores.entry(store_path).or_default().insert(session_id);
        }
        Ok(stores)
    }

    /// Logical OpenCode stores with a complete membership baseline for
    /// `host`. Partial sibling contributions do not appear here.
    pub fn opencode_store_baselines(&self, host: &str) -> Result<HashSet<String>> {
        let mut statement = self
            .conn
            .prepare("SELECT store_path FROM opencode_store_baselines WHERE host = ?")?;
        let rows = statement.query_map([host], |row| row.get::<_, String>(0))?;
        Ok(rows.collect::<std::result::Result<HashSet<_>, _>>()?)
    }

    fn insert_opencode_store_sessions(
        &self,
        tx: &Transaction<'_>,
        host: &str,
        stores: &HashMap<String, HashSet<String>>,
    ) -> Result<()> {
        let mut insert = tx.prepare(
            "INSERT OR IGNORE INTO opencode_store_sessions (host, store_path, session_id)
             VALUES (?1, ?2, ?3)",
        )?;
        for (store_path, session_ids) in stores {
            for session_id in session_ids {
                insert.execute(rusqlite::params![host, store_path, session_id])?;
            }
        }
        Ok(())
    }

    fn insert_opencode_store_baselines(
        &self,
        tx: &Transaction<'_>,
        host: &str,
        stores: &HashMap<String, HashSet<String>>,
    ) -> Result<()> {
        let mut insert = tx.prepare(
            "INSERT OR IGNORE INTO opencode_store_baselines (host, store_path)
             VALUES (?1, ?2)",
        )?;
        for store_path in stores.keys() {
            insert.execute(rusqlite::params![host, store_path])?;
        }
        Ok(())
    }

    /// Drop all OpenCode store membership and baselines for `host` so the next
    /// receipt scan rebuilds them with a full scan.
    pub fn clear_opencode_store_sessions(&self, host: &str) -> Result<()> {
        let tx = self.conn.unchecked_transaction()?;
        tx.execute("DELETE FROM opencode_store_sessions WHERE host = ?", [host])?;
        tx.execute(
            "DELETE FROM opencode_store_baselines WHERE host = ?",
            [host],
        )?;
        tx.commit()?;
        Ok(())
    }

    /// Replace all OpenCode store-to-session membership for `host` with a
    /// successful full scan's freshly inventoried logical stores.
    pub fn replace_opencode_store_sessions(
        &self,
        host: &str,
        stores: &HashMap<String, HashSet<String>>,
    ) -> Result<()> {
        let tx = self.conn.unchecked_transaction()?;
        tx.execute("DELETE FROM opencode_store_sessions WHERE host = ?", [host])?;
        tx.execute(
            "DELETE FROM opencode_store_baselines WHERE host = ?",
            [host],
        )?;
        self.insert_opencode_store_sessions(&tx, host, stores)?;
        self.insert_opencode_store_baselines(&tx, host, stores)?;
        tx.commit()?;
        Ok(())
    }

    /// Replace membership only for the given logical stores, leaving every
    /// untargeted store's recorded membership untouched.
    pub fn update_opencode_store_sessions(
        &self,
        host: &str,
        stores: &HashMap<String, HashSet<String>>,
    ) -> Result<()> {
        let tx = self.conn.unchecked_transaction()?;
        for store_path in stores.keys() {
            tx.execute(
                "DELETE FROM opencode_store_sessions WHERE host = ? AND store_path = ?",
                rusqlite::params![host, store_path],
            )?;
            tx.execute(
                "DELETE FROM opencode_store_baselines WHERE host = ? AND store_path = ?",
                rusqlite::params![host, store_path],
            )?;
        }
        self.insert_opencode_store_sessions(&tx, host, stores)?;
        self.insert_opencode_store_baselines(&tx, host, stores)?;
        tx.commit()?;
        Ok(())
    }

    /// Add positive membership rows for untargeted sibling stores without
    /// deleting any of their existing recorded membership. Partial
    /// contributions never establish a store baseline.
    pub fn add_opencode_store_sessions(
        &self,
        host: &str,
        stores: &HashMap<String, HashSet<String>>,
    ) -> Result<()> {
        if stores.values().all(HashSet::is_empty) {
            return Ok(());
        }
        let tx = self.conn.unchecked_transaction()?;
        self.insert_opencode_store_sessions(&tx, host, stores)?;
        tx.commit()?;
        Ok(())
    }

    /// True if a row with this source_path already exists on any host.
    #[allow(dead_code, reason = "Used by library consumers and integration tests")]
    pub fn has_source_path(&self, source_path: &Path) -> Result<bool> {
        let existing: Option<i64> = self
            .conn
            .query_row(
                "SELECT id FROM conversations WHERE source_path = ?",
                [source_path.to_string_lossy().as_ref()],
                |row| row.get(0),
            )
            .optional()?;
        Ok(existing.is_some())
    }

    /// All `(id, agent, source_path)` rows. Used by dry-run preview.
    pub fn list_all_source_rows(&self) -> Result<Vec<(i64, Agent, PathBuf)>> {
        let mut stmt = self
            .conn
            .prepare("SELECT id, agent, source_path FROM conversations")?;
        let rows = stmt
            .query_map([], |row| {
                let id: i64 = row.get(0)?;
                let agent_slug: String = row.get(1)?;
                let path: String = row.get(2)?;
                Ok((id, agent_from_slug(&agent_slug, 1)?, PathBuf::from(path)))
            })?
            .collect::<Result<Vec<_>, _>>()?;
        Ok(rows)
    }

    /// `host` column expression; pre-v7 read-only databases are all local.
    fn host_expr(&self, alias: &str) -> String {
        if self.has_host_columns {
            format!("{alias}host")
        } else {
            format!("'{DEFAULT_HOST}'")
        }
    }

    /// `logical_source_key` column expression; pre-v7 rows are keyed by path.
    fn source_key_expr(&self, alias: &str) -> String {
        if self.has_host_columns {
            format!("{alias}logical_source_key")
        } else {
            format!("{alias}source_path")
        }
    }

    /// True if this host already has a row for the agent's source key.
    pub fn has_source_key(&self, host: &str, agent: Agent, source_key: &str) -> Result<bool> {
        Ok(self.conn.query_row(
            &format!(
                "SELECT EXISTS(SELECT 1 FROM conversations
                 WHERE {} = ?1 AND agent = ?2 AND {} = ?3)",
                self.host_expr(""),
                self.source_key_expr("")
            ),
            [host, agent.slug(), source_key],
            |row| row.get(0),
        )?)
    }

    /// Check if a host's conversation needs reindexing.
    pub fn needs_reindex(
        &self,
        host: &str,
        agent: Agent,
        source_key: &str,
        fingerprint: &str,
    ) -> Result<bool> {
        let existing: Option<String> = self
            .conn
            .query_row(
                &format!(
                    "SELECT source_fingerprint FROM conversations
                     WHERE {} = ?1 AND agent = ?2 AND {} = ?3",
                    self.host_expr(""),
                    self.source_key_expr("")
                ),
                [host, agent.slug(), source_key],
                |row| row.get(0),
            )
            .optional()?;

        match existing {
            Some(existing_fp) => Ok(existing_fp != fingerprint),
            None => Ok(true),
        }
    }

    /// Snapshot the set of known sources before a connector starts inserting
    /// rows. Conversation IDs autoincrement and ingest does not delete rows.
    pub(crate) fn last_conversation_id(&self) -> Result<i64> {
        Ok(self.conn.query_row(
            "SELECT COALESCE(MAX(id), 0) FROM conversations",
            [],
            |row| row.get(0),
        )?)
    }

    pub(crate) fn has_source_key_at(
        &self,
        host: &str,
        agent: Agent,
        source_key: &str,
        last_id: i64,
    ) -> Result<bool> {
        Ok(self.conn.query_row(
            "SELECT EXISTS(
                SELECT 1 FROM conversations
                WHERE host = ?1 AND agent = ?2 AND logical_source_key = ?3 AND id <= ?4
             )",
            rusqlite::params![host, agent.slug(), source_key, last_id],
            |row| row.get(0),
        )?)
    }

    /// Upsert a conversation
    pub fn upsert_conversation(&mut self, conv: &Conversation) -> Result<UpsertOutcome> {
        validate_host(&conv.host)?;
        let source_key = conv.source_key();
        if source_key.is_empty() {
            anyhow::bail!(
                "Conversation from {} has an empty source key",
                conv.source_path.display()
            );
        }
        let tx = self.conn.transaction()?;
        let host = conv.host.as_str();
        let source_path_str = conv.source_path.to_string_lossy().to_string();
        let workspace_str = conv
            .workspace
            .as_ref()
            .map(|p| p.to_string_lossy().to_string());
        let indexed_at = chrono::Utc::now().timestamp_millis();
        let mtime_max = conv.source_mtime_max();
        let logical_session_id = conv.metadata.logical_session_id.as_deref().or_else(|| {
            conv.external_id
                .as_deref()
                .filter(|value| !value.is_empty())
        });
        let record_kind = conv
            .metadata
            .record_kind
            .as_deref()
            .filter(|value| !value.is_empty())
            .unwrap_or("top_level");
        let is_synthetic = conv.metadata.is_synthetic
            || conv.usage.iter().any(|record| {
                record
                    .provider
                    .as_deref()
                    .is_some_and(|value| value.eq_ignore_ascii_case("faux"))
                    || record
                        .model
                        .as_deref()
                        .is_some_and(|value| value.eq_ignore_ascii_case("faux"))
            });

        // Check if conversation exists under its (host, agent, source key)
        // identity. s2code's non-empty header thread ID is authoritative for
        // s2code rows on the same host, including duplicate-file conflicts.
        // Each lookup is a single index seek.
        let read_existing = |row: &rusqlite::Row<'_>| Ok((row.get(0)?, row.get(1)?, row.get(2)?));
        let s2code_thread = conv
            .external_id
            .as_deref()
            .filter(|id| conv.agent == Agent::S2Code && !id.is_empty());
        let mut existing: Option<(i64, String, String)> = match s2code_thread {
            Some(thread_id) => tx
                .query_row(S2CODE_THREAD_LOOKUP_SQL, [host, thread_id], read_existing)
                .optional()?,
            None => None,
        };
        if existing.is_none() {
            existing = tx
                .query_row(
                    SOURCE_KEY_LOOKUP_SQL,
                    [host, conv.agent.slug(), &source_key],
                    read_existing,
                )
                .optional()?;
        }

        let (conv_id, inserted, changed) =
            if let Some((id, existing_source_path, existing_source_key)) = existing {
                // Check fingerprint to see if we need to update
                let existing_fp: String = tx.query_row(
                    "SELECT source_fingerprint FROM conversations WHERE id = ?",
                    [id],
                    |row| row.get(0),
                )?;

                let target_key_occupied = existing_source_key != source_key
                    && tx.query_row(
                        "SELECT EXISTS(
                        SELECT 1 FROM conversations
                        WHERE host = ? AND agent = ? AND logical_source_key = ? AND id != ?
                     )",
                        rusqlite::params![host, conv.agent.slug(), &source_key, id],
                        |row| row.get(0),
                    )?;
                let refresh_source = !target_key_occupied
                    && (existing_source_key != source_key
                        || existing_source_path != source_path_str);

                if existing_fp != conv.source_fingerprint || refresh_source {
                    // Update the conversation
                    tx.execute(
                        "UPDATE conversations SET
                        agent = ?,
                        external_id = ?,
                        title = ?,
                        workspace = ?,
                        started_at = ?,
                        ended_at = ?,
                        indexed_at = ?,
                        source_mtime_max = ?,
                        source_fingerprint = ?,
                        logical_session_id = ?,
                        parent_external_id = ?,
                        record_kind = ?,
                        is_synthetic = ?,
                        source_path = ?,
                        logical_source_key = ?
                    WHERE id = ?",
                        rusqlite::params![
                            conv.agent.slug(),
                            conv.external_id.as_deref(),
                            conv.derive_title().as_str(),
                            workspace_str.as_deref(),
                            conv.started_at,
                            conv.ended_at,
                            indexed_at,
                            mtime_max,
                            &conv.source_fingerprint,
                            logical_session_id,
                            conv.metadata.parent_external_id.as_deref(),
                            record_kind,
                            is_synthetic,
                            if refresh_source {
                                &source_path_str
                            } else {
                                &existing_source_path
                            },
                            if refresh_source {
                                &source_key
                            } else {
                                &existing_source_key
                            },
                            id,
                        ],
                    )?;

                    // Delete old messages
                    tx.execute("DELETE FROM messages WHERE conversation_id = ?", [id])?;
                    tx.execute("DELETE FROM usage_events WHERE conversation_id = ?", [id])?;
                    tx.execute("DELETE FROM embeddings WHERE conversation_id = ?", [id])?;

                    // Insert new messages
                    insert_messages(&tx, id, &conv.messages)?;
                    insert_usage_events(&tx, id, &conv.usage)?;

                    (id, false, true)
                } else {
                    // No change needed
                    (id, false, false)
                }
            } else {
                // Insert new conversation
                tx.execute(
                    "INSERT INTO conversations
                    (host, agent, external_id, title, workspace, source_path, logical_source_key,
                     started_at, ended_at, indexed_at, source_mtime_max, source_fingerprint,
                     logical_session_id, parent_external_id, record_kind, is_synthetic)
                 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    rusqlite::params![
                        host,
                        conv.agent.slug(),
                        conv.external_id.as_deref(),
                        conv.derive_title().as_str(),
                        workspace_str.as_deref(),
                        &source_path_str,
                        &source_key,
                        conv.started_at,
                        conv.ended_at,
                        indexed_at,
                        mtime_max,
                        &conv.source_fingerprint,
                        logical_session_id,
                        conv.metadata.parent_external_id.as_deref(),
                        record_kind,
                        is_synthetic,
                    ],
                )?;

                let id = tx.last_insert_rowid();

                // Insert messages
                insert_messages(&tx, id, &conv.messages)?;
                insert_usage_events(&tx, id, &conv.usage)?;

                (id, true, true)
            };

        // Links follow the same fingerprint contract as messages and usage.
        if changed && !inserted {
            tx.execute(
                "DELETE FROM conversation_links WHERE conversation_id = ?",
                [conv_id],
            )?;
        }
        if changed && !conv.links.is_empty() {
            let mut stmt = tx.prepare_cached(
                "INSERT INTO conversation_links (conversation_id, link_kind, agent, external_id)
                 VALUES (?, ?, ?, ?)
                 ON CONFLICT (conversation_id, link_kind, agent, external_id) DO NOTHING",
            )?;
            for link in &conv.links {
                stmt.execute(rusqlite::params![
                    conv_id,
                    link.link_kind,
                    link.agent.slug(),
                    link.external_id,
                ])?;
            }
        }

        // Digests describe the bytes that were parsed. Supplied digests always
        // replace the stored set, so a row indexed before digests existed
        // gains them without a content change.
        if changed || !conv.source_digests.is_empty() {
            replace_source_digests(&tx, conv_id, host, &conv.source_digests)?;
        }

        tx.commit()?;

        Ok(UpsertOutcome {
            conversation_id: conv_id,
            changed,
            inserted,
        })
    }

    /// All outgoing links for the supplied IDs. Owners without links are omitted.
    pub fn conversation_links(
        &self,
        conversation_ids: &[i64],
    ) -> Result<HashMap<i64, Vec<ConversationLink>>> {
        let mut links = HashMap::<_, Vec<_>>::new();
        if conversation_ids.is_empty() || !self.has_conversation_links {
            return Ok(links);
        }
        // One JSON parameter keeps search windows below SQLite's bind-variable limit.
        let ids = serde_json::to_string(conversation_ids)?;
        let mut stmt = self.conn.prepare_cached(
            "SELECT conversation_id, link_kind, agent, external_id
             FROM conversation_links
             WHERE conversation_id IN (SELECT value FROM json_each(?))
             ORDER BY link_kind, agent, external_id",
        )?;
        for row in stmt.query_map([ids], |row| Ok((row.get(0)?, read_conversation_link(row)?)))? {
            let (id, link) = row?;
            links.entry(id).or_default().push(link);
        }
        Ok(links)
    }

    /// Every owner claiming each requested link, including ambiguous claims.
    #[cfg(test)]
    pub fn conversation_link_claimants(
        &self,
        links: &[ConversationLink],
    ) -> Result<HashMap<ConversationLink, Vec<i64>>> {
        let mut claimants = HashMap::<_, Vec<_>>::new();
        if links.is_empty() || !self.has_conversation_links {
            return Ok(claimants);
        }
        let keys: Vec<_> = links
            .iter()
            .map(|link| (&link.link_kind, link.agent.slug(), &link.external_id))
            .collect();
        let keys = serde_json::to_string(&keys)?;
        let mut stmt = self.conn.prepare_cached(
            "SELECT DISTINCT l.conversation_id, l.link_kind, l.agent, l.external_id
             FROM json_each(?) AS target
             JOIN conversation_links AS l
               ON l.link_kind = (target.value ->> 0)
              AND l.agent = (target.value ->> 1)
              AND l.external_id = (target.value ->> 2)
             ORDER BY l.conversation_id",
        )?;
        for row in stmt.query_map([keys], |row| {
            Ok((read_conversation_link(row)?, row.get(0)?))
        })? {
            let (link, id) = row?;
            claimants.entry(link).or_default().push(id);
        }
        Ok(claimants)
    }

    /// Every conversation matching each provider key, including duplicate sources.
    #[cfg(test)]
    pub fn provider_conversation_ids(
        &self,
        providers: &[(Agent, &str)],
    ) -> Result<HashMap<(Agent, String), Vec<i64>>> {
        let mut matches = HashMap::<_, Vec<_>>::new();
        if providers.is_empty() {
            return Ok(matches);
        }
        let keys: Vec<_> = providers
            .iter()
            .map(|(agent, id)| (agent.slug(), id))
            .collect();
        let keys = serde_json::to_string(&keys)?;
        let mut stmt = self.conn.prepare_cached(
            "SELECT DISTINCT c.id, c.agent, c.external_id
             FROM json_each(?) AS target
             JOIN conversations AS c
               ON c.agent = (target.value ->> 0)
              AND c.external_id = (target.value ->> 1)
             ORDER BY c.id",
        )?;
        for row in stmt.query_map([keys], |row| {
            let agent = agent_from_slug(&row.get::<_, String>(1)?, 1)?;
            Ok(((agent, row.get(2)?), row.get(0)?))
        })? {
            let (key, id) = row?;
            matches.entry(key).or_default().push(id);
        }
        Ok(matches)
    }

    /// Load direct s2code hits and resolve provider hits to unique owners, with
    /// only verified outgoing links. Check both sides of every link against the
    /// entire database in the same snapshot.
    pub fn linked_search_owners(&self, hit_ids: &[i64]) -> Result<HashMap<i64, LinkedSearchOwner>> {
        let mut owners = HashMap::new();
        if hit_ids.is_empty() || !self.has_conversation_links {
            return Ok(owners);
        }

        // Start from the small hit window. SQLite otherwise may start from
        // link_kind and scan every provider link before checking the hit IDs.
        // Every join stays on the hit's host: an s2code thread on one host
        // never claims a provider transcript indexed from another host.
        let mut stmt = self.conn.prepare_cached(&format!(
            "WITH hits AS MATERIALIZED (
                SELECT c.id, {c_host} AS host, c.agent, c.external_id
                FROM json_each(?1) AS hit
                CROSS JOIN conversations AS c ON c.id = hit.value
             ),
             candidates AS MATERIALIZED (
                SELECT hit.id, hit.host, hit.agent, hit.external_id AS provider_external_id,
                       owner.id AS owner_id
                FROM hits AS hit
                CROSS JOIN conversation_links AS claim
                  ON claim.link_kind = ?2
                 AND claim.agent = hit.agent
                 AND claim.external_id = hit.external_id
                CROSS JOIN conversations AS owner ON owner.id = claim.conversation_id
                WHERE hit.agent != 's2code' AND owner.agent = 's2code'
                  AND {owner_host} = hit.host
                UNION ALL
                SELECT id, host, agent, NULL, id FROM hits WHERE agent = 's2code'
             ),
             candidate_owners AS (
                SELECT DISTINCT owner_id, host AS owner_host FROM candidates
             ),
             verified_links AS MATERIALIZED (
                SELECT link.conversation_id, link.link_kind, link.agent, link.external_id
                FROM candidate_owners AS owner
                CROSS JOIN conversation_links AS link ON link.conversation_id = owner.owner_id
                                                    AND link.link_kind = ?2
                WHERE link.agent != 's2code'
                  AND (SELECT COUNT(*) FROM conversations AS provider
                       WHERE {provider_host} = owner.owner_host
                         AND provider.agent = link.agent
                         AND provider.external_id = link.external_id) = 1
                  AND NOT EXISTS (
                      SELECT 1 FROM conversation_links AS rival
                      JOIN conversations AS claimant ON claimant.id = rival.conversation_id
                      WHERE rival.link_kind = link.link_kind AND rival.agent = link.agent
                        AND rival.external_id = link.external_id AND claimant.agent = 's2code'
                        AND {claimant_host} = owner.owner_host
                        AND claimant.id != owner.owner_id
                  )
             )
             SELECT hit.id, link.link_kind, link.agent, link.external_id,
                    owner.id, owner.external_id, owner.title, owner.workspace, owner.started_at,
                    hit.provider_external_id, {owner_host}
             FROM candidates AS hit
             CROSS JOIN conversations AS owner ON owner.id = hit.owner_id
             LEFT JOIN verified_links AS link ON link.conversation_id = owner.id
             WHERE hit.agent = 's2code' OR EXISTS (
                 SELECT 1 FROM verified_links AS matched
                 WHERE matched.conversation_id = owner.id AND matched.agent = hit.agent
                   AND matched.external_id = hit.provider_external_id
             )
             ORDER BY link.agent, link.external_id",
            c_host = self.host_expr("c."),
            owner_host = self.host_expr("owner."),
            provider_host = self.host_expr("provider."),
            claimant_host = self.host_expr("claimant."),
        ))?;
        let ids = serde_json::to_string(hit_ids)?;
        let mut rows = stmt.query(rusqlite::params![ids, S2CODE_PROVIDER_LINK_KIND])?;
        while let Some(row) = rows.next()? {
            use std::collections::hash_map::Entry;
            let owner = match owners.entry(row.get(0)?) {
                Entry::Occupied(entry) => entry.into_mut(),
                Entry::Vacant(entry) => entry.insert(LinkedSearchOwner {
                    conversation_id: row.get(4)?,
                    thread_id: row.get(5)?,
                    title: row.get(6)?,
                    workspace: row.get(7)?,
                    started_at: row.get(8)?,
                    provider_external_id: row.get(9)?,
                    host: row.get(10)?,
                    provider_links: Vec::new(),
                }),
            };
            if row.get::<_, Option<String>>(1)?.is_some() {
                owner.provider_links.push(read_conversation_link(row)?);
            }
        }
        Ok(owners)
    }

    fn conversation_row_columns(&self) -> String {
        format!(
            "id, agent, external_id, title, workspace, source_path,
             started_at, ended_at, source_fingerprint, logical_session_id,
             parent_external_id, record_kind, is_synthetic, {}, {}",
            self.host_expr(""),
            self.source_key_expr("")
        )
    }

    /// Get all conversations (for rebuilding Tantivy index)
    pub fn get_all_conversations(&self) -> Result<Vec<ConversationRow>> {
        let mut stmt = self.conn.prepare(&format!(
            "SELECT {} FROM conversations ORDER BY id",
            self.conversation_row_columns()
        ))?;
        let rows = stmt.query_map([], read_conversation_row)?;
        Ok(rows.collect::<Result<Vec<_>, _>>()?)
    }

    /// Get a conversation with all messages
    pub fn get_conversation(&self, id: i64) -> Result<Option<Conversation>> {
        let row: Option<ConversationRow> = self
            .conn
            .query_row(
                &format!(
                    "SELECT {} FROM conversations WHERE id = ?",
                    self.conversation_row_columns()
                ),
                [id],
                read_conversation_row,
            )
            .optional()?;

        let row = match row {
            Some(r) => r,
            None => return Ok(None),
        };

        // Get messages
        let messages = self.get_messages(row.id)?;
        let usage = self.get_usage(row.id)?;
        let links = self
            .conversation_links(&[id])?
            .remove(&id)
            .unwrap_or_default();

        // Reconstruct source_files from the fingerprint (simplified)
        let source_file = SourceFile {
            path: PathBuf::from(&row.source_path),
            mtime: 0,
            size: 0,
        };

        let logical_source_key =
            (row.logical_source_key != row.source_path).then(|| row.logical_source_key.clone());
        let source_digests = self.source_digests(row.id)?;

        Ok(Some(Conversation {
            agent: row.agent,
            external_id: row.external_id,
            title: row.title,
            workspace: row.workspace.map(PathBuf::from),
            source_path: PathBuf::from(row.source_path),
            source_files: vec![source_file],
            source_fingerprint: row.source_fingerprint,
            started_at: row.started_at,
            ended_at: row.ended_at,
            messages,
            usage,
            metadata: ConversationMetadata {
                logical_session_id: row.logical_session_id,
                parent_external_id: row.parent_external_id,
                record_kind: Some(row.record_kind),
                is_synthetic: row.is_synthetic,
            },
            links,
            host: row.host,
            logical_source_key,
            source_digests,
        }))
    }

    /// Content digests recorded for a conversation's source files.
    pub fn source_digests(&self, conversation_id: i64) -> Result<Vec<SourceDigest>> {
        if !self.has_host_columns {
            return Ok(Vec::new());
        }
        let mut stmt = self.conn.prepare_cached(
            "SELECT logical_path, sha256 FROM conversation_source_digests
             WHERE conversation_id = ? ORDER BY logical_path",
        )?;
        let rows = stmt.query_map([conversation_id], |row| {
            Ok(SourceDigest {
                logical_path: row.get(0)?,
                sha256: row.get(1)?,
            })
        })?;
        Ok(rows.collect::<Result<Vec<_>, _>>()?)
    }

    /// Whether some conversation on `host` was indexed from exactly these
    /// bytes of `logical_path`.
    #[allow(dead_code, reason = "Consumed by the archive verify gate")]
    pub fn has_indexed_digest(&self, host: &str, logical_path: &str, sha256: &str) -> Result<bool> {
        if !self.has_host_columns {
            return Ok(false);
        }
        Ok(self.conn.query_row(
            "SELECT EXISTS(
                SELECT 1 FROM conversation_source_digests
                WHERE host = ?1 AND logical_path = ?2 AND sha256 = ?3
             )",
            [host, logical_path, sha256],
            |row| row.get(0),
        )?)
    }

    /// IDs of conversations whose source key or source path is one of the
    /// candidates, restricted to `host` when given. Source-key matches sort
    /// first, then by ID.
    pub fn conversation_ids_by_source(
        &self,
        host: Option<&str>,
        source_candidates: &[String],
    ) -> Result<Vec<(i64, String)>> {
        if source_candidates.is_empty() {
            return Ok(Vec::new());
        }
        let host_expr = self.host_expr("");
        let key_expr = self.source_key_expr("");
        let candidates = serde_json::to_string(source_candidates)?;
        let read = |row: &rusqlite::Row<'_>| Ok((row.get(0)?, row.get(1)?));
        let Some(host) = host else {
            let mut stmt = self.conn.prepare(&format!(
                "SELECT id, {host_expr} FROM conversations
                 WHERE {key_expr} IN (SELECT value FROM json_each(?1))
                    OR source_path IN (SELECT value FROM json_each(?1))
                 ORDER BY CASE WHEN {key_expr} IN (SELECT value FROM json_each(?1))
                          THEN 0 ELSE 1 END,
                          id"
            ))?;
            let rows = stmt.query_map([&candidates], read)?;
            return Ok(rows.collect::<Result<Vec<_>, _>>()?);
        };
        // One seek per branch: (host, logical_source_key) and
        // (host, source_path). A row found by both is kept once, by key.
        let mut stmt = self.conn.prepare(&format!(
            "SELECT id, {host_expr}, 0 AS rank FROM conversations
             WHERE {host_expr} = ?1 AND {key_expr} IN (SELECT value FROM json_each(?2))
             UNION ALL
             SELECT id, {host_expr}, 1 AS rank FROM conversations
             WHERE {host_expr} = ?1 AND source_path IN (SELECT value FROM json_each(?2))
             ORDER BY rank, id"
        ))?;
        let rows = stmt
            .query_map(rusqlite::params![host, candidates], read)?
            .collect::<Result<Vec<(i64, String)>, _>>()?;
        let mut seen = HashSet::new();
        Ok(rows
            .into_iter()
            .filter(|(id, _)| seen.insert(*id))
            .collect())
    }

    /// Resolve `sess view --host <host> --source <path>`.
    pub fn get_conversation_by_host_and_source(
        &self,
        host: &str,
        source_candidates: &[String],
    ) -> Result<Option<Conversation>> {
        match self
            .conversation_ids_by_source(Some(host), source_candidates)?
            .first()
        {
            Some((id, _)) => self.get_conversation(*id),
            None => Ok(None),
        }
    }

    /// Host stamped on conversations this data directory indexes locally.
    pub fn default_host(&self) -> Result<String> {
        Ok(self
            .get_meta(DEFAULT_HOST_KEY)?
            .filter(|host| !host.is_empty())
            .unwrap_or_else(crate::model::default_host))
    }

    /// Whether this data directory is an archive index that must never drop
    /// rows because a source disappeared.
    pub fn archive_mode_enabled(&self) -> Result<bool> {
        Ok(self.get_meta(ARCHIVE_MODE_KEY)?.as_deref() == Some("on"))
    }

    /// Source homes this data directory indexes instead of the local home.
    pub fn source_homes(&self) -> Result<Vec<SourceHomeConfig>> {
        match self.get_meta(SOURCE_HOMES_KEY)? {
            Some(value) if !value.trim().is_empty() => {
                serde_json::from_str(&value).context("Invalid persisted source_homes_json")
            }
            _ => Ok(Vec::new()),
        }
    }

    pub fn set_source_homes(&self, homes: &[SourceHomeConfig]) -> Result<()> {
        for home in homes {
            validate_host(&home.host)?;
        }
        self.set_meta(SOURCE_HOMES_KEY, &serde_json::to_string(homes)?)
    }

    /// Scan cursor for one host's agent.
    pub fn host_scan_state(&self, host: &str, agent: Agent) -> Result<Option<HostScanState>> {
        if !self.has_host_columns {
            return Ok(None);
        }
        Ok(self
            .conn
            .query_row(
                "SELECT parser_revision, redactor_fingerprint, root_fingerprint, last_scan_ts,
                        complete
                 FROM host_scan_state WHERE host = ?1 AND agent = ?2",
                [host, agent.slug()],
                |row| {
                    Ok(HostScanState {
                        parser_revision: row.get(0)?,
                        redactor_fingerprint: row.get(1)?,
                        root_fingerprint: row.get(2)?,
                        last_scan_ts: row.get(3)?,
                        complete: row.get(4)?,
                    })
                },
            )
            .optional()?)
    }

    /// Record a completed scan of one host's agent.
    pub fn record_host_scan(&self, host: &str, agent: Agent, state: &HostScanState) -> Result<()> {
        self.conn.execute(
            "INSERT INTO host_scan_state
                 (host, agent, parser_revision, redactor_fingerprint, root_fingerprint,
                  last_scan_ts, complete, updated_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)
             ON CONFLICT (host, agent) DO UPDATE SET
                 parser_revision = excluded.parser_revision,
                 redactor_fingerprint = excluded.redactor_fingerprint,
                 root_fingerprint = excluded.root_fingerprint,
                 last_scan_ts = excluded.last_scan_ts,
                 complete = excluded.complete,
                 updated_at = excluded.updated_at",
            rusqlite::params![
                host,
                agent.slug(),
                state.parser_revision,
                state.redactor_fingerprint,
                state.root_fingerprint,
                state.last_scan_ts,
                state.complete,
                chrono::Utc::now().timestamp_millis(),
            ],
        )?;
        Ok(())
    }

    /// Mark one host's agent for an unbounded rescan, keeping its cursor.
    pub fn mark_host_scan_incomplete(&self, host: &str, agent: Agent) -> Result<()> {
        self.conn.execute(
            "INSERT INTO host_scan_state (host, agent, complete, updated_at)
             VALUES (?1, ?2, 0, ?3)
             ON CONFLICT (host, agent) DO UPDATE SET
                 complete = 0, updated_at = excluded.updated_at",
            rusqlite::params![host, agent.slug(), chrono::Utc::now().timestamp_millis()],
        )?;
        Ok(())
    }

    /// How far `host`'s receipt log has been indexed.
    pub fn receipt_cursor(&self, host: &str) -> Result<Option<ReceiptCursor>> {
        Ok(self
            .conn
            .query_row(
                "SELECT receipts_path, file_inode, file_offset, last_seq
                 FROM receipt_cursors WHERE host = ?",
                [host],
                |row| {
                    Ok(ReceiptCursor {
                        receipts_path: row.get(0)?,
                        file_inode: row.get(1)?,
                        file_offset: row.get(2)?,
                        last_seq: row.get(3)?,
                    })
                },
            )
            .optional()?)
    }

    /// Whether a receipt batch for `host` began writing and never advanced
    /// its cursor. Its rows may be in SQLite without their Tantivy documents.
    pub fn receipt_batch_in_flight(&self, host: &str) -> Result<bool> {
        Ok(self.get_meta(&receipt_in_flight_key(host))?.is_some())
    }

    /// Record that a receipt batch for `host` is about to write rows.
    pub fn mark_receipt_batch_in_flight(&self, host: &str) -> Result<()> {
        self.set_meta(
            &receipt_in_flight_key(host),
            &chrono::Utc::now().timestamp_millis().to_string(),
        )
    }

    /// Advance `host`'s receipt cursor and clear its in-flight marker. Call
    /// only after the batch it covers is committed to SQLite and Tantivy.
    pub fn set_receipt_cursor(&self, host: &str, cursor: &ReceiptCursor) -> Result<()> {
        let tx = self.conn.unchecked_transaction()?;
        tx.execute(
            "DELETE FROM meta WHERE key = ?",
            [receipt_in_flight_key(host)],
        )?;
        tx.execute(
            "INSERT INTO receipt_cursors
                 (host, receipts_path, file_inode, file_offset, last_seq, updated_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6)
             ON CONFLICT (host) DO UPDATE SET
                 receipts_path = excluded.receipts_path,
                 file_inode = excluded.file_inode,
                 file_offset = excluded.file_offset,
                 last_seq = excluded.last_seq,
                 updated_at = excluded.updated_at",
            rusqlite::params![
                host,
                cursor.receipts_path,
                cursor.file_inode,
                cursor.file_offset,
                cursor.last_seq,
                chrono::Utc::now().timestamp_millis(),
            ],
        )?;
        tx.commit()?;
        Ok(())
    }

    /// Change the default host, relabelling the rows the previous default
    /// host owned so local rescans keep matching them. Returns how many
    /// conversations moved; Tantivy documents are invalidated when any did.
    #[allow(dead_code, reason = "Used by library consumers and tests")]
    pub fn set_default_host(&mut self, new_host: &str) -> Result<usize> {
        Ok(self
            .apply_config(&ConfigUpdate {
                default_host: Some(new_host),
                ..Default::default()
            })?
            .relabelled)
    }

    /// Apply `sess config` changes in one transaction: either every setting
    /// changes or none does.
    pub fn apply_config(&mut self, update: &ConfigUpdate<'_>) -> Result<ConfigOutcome> {
        use crate::indexer::STALE_CLEANUP_KEY;

        if let Some(host) = update.default_host {
            validate_host(host)?;
        }
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let get = |key: &str| -> Result<Option<String>> {
            Ok(tx
                .query_row("SELECT value FROM meta WHERE key = ?", [key], |row| {
                    row.get::<_, String>(0)
                })
                .optional()?)
        };
        let set = |key: &str, value: &str| -> Result<()> {
            tx.execute(
                "INSERT OR REPLACE INTO meta (key, value) VALUES (?, ?)",
                [key, value],
            )?;
            Ok(())
        };
        let on_off = |enabled: bool| if enabled { "on" } else { "off" };

        let archive_on = match update.archive_mode {
            Some(enabled) => enabled,
            None => get(ARCHIVE_MODE_KEY)?.as_deref() == Some("on"),
        };
        if archive_on && update.stale_cleanup == Some(true) {
            anyhow::bail!(
                "stale_cleanup cannot be turned on while archive_mode is on; an archive index never deletes sessions whose source disappeared"
            );
        }
        let mut outcome = ConfigOutcome {
            previous_host: get(DEFAULT_HOST_KEY)?
                .filter(|host| !host.is_empty())
                .unwrap_or_else(crate::model::default_host),
            ..Default::default()
        };
        if let Some(enabled) = update.archive_mode {
            set(ARCHIVE_MODE_KEY, on_off(enabled))?;
            if enabled && get(STALE_CLEANUP_KEY)?.as_deref() == Some("on") {
                set(STALE_CLEANUP_KEY, "off")?;
                outcome.stale_cleanup_forced_off = true;
            }
        }
        if let Some(enabled) = update.stale_cleanup {
            set(STALE_CLEANUP_KEY, on_off(enabled))?;
        }
        if let Some(new_host) = update.default_host
            && new_host != outcome.previous_host
        {
            let old_host = outcome.previous_host.as_str();
            outcome.relabelled = tx
                .execute(
                    "UPDATE conversations SET host = ?1 WHERE host = ?2",
                    [new_host, old_host],
                )
                .map_err(|error| {
                    if error.sqlite_error_code() == Some(ErrorCode::ConstraintViolation) {
                        anyhow::anyhow!(
                            "Cannot relabel host {old_host} as {new_host}: both hosts index the same source"
                        )
                    } else {
                        error.into()
                    }
                })?;
            tx.execute(
                "UPDATE conversation_source_digests SET host = ?1 WHERE host = ?2",
                [new_host, old_host],
            )?;
            tx.execute(
                "UPDATE OR REPLACE host_scan_state SET host = ?1 WHERE host = ?2",
                [new_host, old_host],
            )?;
            set(DEFAULT_HOST_KEY, new_host)?;
            if outcome.relabelled > 0 {
                // Search documents store each conversation's host.
                tx.execute("DELETE FROM meta WHERE key = ?", [TANTIVY_DOC_VERSION_KEY])?;
            }
        }
        tx.commit()?;
        Ok(outcome)
    }

    /// Get messages for a conversation
    pub fn get_messages(&self, conversation_id: i64) -> Result<Vec<Message>> {
        let mut stmt = self.conn.prepare(
            "SELECT idx, role, content, timestamp, model
             FROM messages
             WHERE conversation_id = ?
             ORDER BY idx",
        )?;

        let rows = stmt.query_map([conversation_id], |row| {
            let role_str: String = row.get(1)?;
            let role = role_from_slug(&role_str, 1)?;

            Ok(Message {
                idx: row.get(0)?,
                role,
                content: row.get(2)?,
                timestamp: row.get(3)?,
                model: row.get(4)?,
            })
        })?;

        let mut results = Vec::new();
        for row in rows {
            results.push(row?);
        }

        Ok(results)
    }

    /// Read one stable ID-ordered batch of stored free text for redaction.
    pub fn stored_text_batch_after(
        &self,
        after_id: i64,
        limit: usize,
    ) -> Result<Vec<StoredConversationText>> {
        let mut stmt = self
            .conn
            .prepare("SELECT id, title FROM conversations WHERE id > ? ORDER BY id LIMIT ?")?;
        let rows = stmt
            .query_map(rusqlite::params![after_id, limit as i64], |row| {
                Ok((row.get::<_, i64>(0)?, row.get::<_, Option<String>>(1)?))
            })?
            .collect::<std::result::Result<Vec<_>, _>>()?;
        drop(stmt);

        let mut conversations = Vec::with_capacity(rows.len());
        for (id, title) in rows {
            let mut messages_stmt = self.conn.prepare(
                "SELECT id, content FROM messages WHERE conversation_id = ? ORDER BY idx, id",
            )?;
            let messages = messages_stmt
                .query_map([id], |row| {
                    Ok(StoredMessageText {
                        id: row.get(0)?,
                        content: row.get(1)?,
                    })
                })?
                .collect::<std::result::Result<Vec<_>, _>>()?;
            let mut usage_stmt = self.conn.prepare(
                "SELECT id, task, billing_base_url FROM usage_events
                 WHERE conversation_id = ? ORDER BY idx, id",
            )?;
            let usage = usage_stmt
                .query_map([id], |row| {
                    Ok(StoredUsageText {
                        id: row.get(0)?,
                        task: row.get(1)?,
                        billing_base_url: row.get(2)?,
                    })
                })?
                .collect::<std::result::Result<Vec<_>, _>>()?;
            conversations.push(StoredConversationText {
                id,
                title,
                messages,
                usage,
            });
        }
        Ok(conversations)
    }

    /// Apply one redaction batch atomically and invalidate derived embeddings.
    pub fn apply_stored_text_updates(
        &mut self,
        updates: &[StoredConversationTextUpdate],
    ) -> Result<()> {
        if updates.is_empty() {
            return Ok(());
        }

        let tx = self.conn.transaction()?;
        for update in updates {
            if update.title_changed {
                tx.execute(
                    "UPDATE conversations SET title = ? WHERE id = ?",
                    rusqlite::params![update.title.as_deref(), update.id],
                )?;
            }
            for message in &update.messages {
                let content_hash = blake3::hash(message.content.as_bytes())
                    .to_hex()
                    .to_string();
                tx.execute(
                    "UPDATE messages SET content = ?, content_hash = ? WHERE id = ? AND conversation_id = ?",
                    rusqlite::params![message.content, content_hash, message.id, update.id],
                )?;
            }
            for usage in &update.usage {
                tx.execute(
                    "UPDATE usage_events SET task = ?, billing_base_url = ?
                     WHERE id = ? AND conversation_id = ?",
                    rusqlite::params![
                        usage.task.as_deref(),
                        usage.billing_base_url.as_deref(),
                        usage.id,
                        update.id,
                    ],
                )?;
            }
            tx.execute(
                "DELETE FROM embeddings WHERE conversation_id = ?",
                [update.id],
            )?;
        }
        tx.commit()?;
        Ok(())
    }

    pub fn delete_all_embeddings(&mut self) -> Result<usize> {
        Ok(self.conn.execute("DELETE FROM embeddings", [])?)
    }

    /// Get normalized provider usage for a conversation.
    pub fn get_usage(&self, conversation_id: i64) -> Result<Vec<UsageRecord>> {
        let mut stmt = self.conn.prepare(
            "SELECT timestamp, provider, model, source_event_id, api_calls, input_tokens, output_tokens,
                    cache_read_tokens, cache_write_tokens, reasoning_tokens,
                    total_tokens, actual_cost_usd, estimated_cost_usd,
                    interval_start, interval_end, usage_grain, provider_family,
                    provider_inference_source, provider_inference_confidence,
                    model_family, model_variant, task, billing_base_url, billing_mode,
                    request_attempts, reported_total_tokens, component_total_tokens,
                    token_semantics, cost_status, cost_source, cost_currency, pricing_version
             FROM usage_events
             WHERE conversation_id = ?
             ORDER BY idx",
        )?;
        let rows = stmt.query_map([conversation_id], |row| {
            Ok(UsageRecord {
                timestamp: row.get(0)?,
                provider: row.get(1)?,
                model: row.get(2)?,
                source_event_id: row.get(3)?,
                api_calls: row.get(4)?,
                input_tokens: row.get(5)?,
                output_tokens: row.get(6)?,
                cache_read_tokens: row.get(7)?,
                cache_write_tokens: row.get(8)?,
                reasoning_tokens: row.get(9)?,
                total_tokens: row.get(10)?,
                actual_cost_usd: row.get(11)?,
                estimated_cost_usd: row.get(12)?,
                metadata: UsageMetadata {
                    interval_start: row.get(13)?,
                    interval_end: row.get(14)?,
                    grain: usage_grain_from_slug(&row.get::<_, String>(15)?, 15)?,
                    provider_family: row.get(16)?,
                    provider_inference_source: row.get(17)?,
                    provider_inference_confidence: row.get(18)?,
                    model_family: row.get(19)?,
                    model_variant: row.get(20)?,
                    task: row.get(21)?,
                    billing_base_url: row.get(22)?,
                    billing_mode: row.get(23)?,
                    request_attempts: row.get::<_, i64>(24)?.max(0) as u64,
                    reported_total_tokens: row
                        .get::<_, Option<i64>>(25)?
                        .map(|value| value.max(0) as u64),
                    component_total_tokens: row
                        .get::<_, Option<i64>>(26)?
                        .map(|value| value.max(0) as u64),
                    token_semantics: row.get(27)?,
                    cost_status: row.get(28)?,
                    cost_source: row.get(29)?,
                    cost_currency: row.get(30)?,
                    pricing_version: row.get(31)?,
                },
            })
        })?;
        Ok(rows.collect::<std::result::Result<Vec<_>, _>>()?)
    }

    /// Load normalized usage events with the conversation dimensions needed by
    /// the analytics renderers.
    pub fn usage_dataset(&self) -> Result<UsageDataset> {
        self.usage_dataset_for_hosts(&[])
    }

    /// Usage dataset restricted to conversations from `hosts` (all hosts
    /// when empty). Coverage and indexed counts use the same restriction.
    pub fn usage_dataset_for_hosts(&self, hosts: &[String]) -> Result<UsageDataset> {
        let hosts = serde_json::to_string(hosts)?;
        let host = self.host_expr("c.");
        let host_cond =
            format!("(json_array_length(?1) = 0 OR {host} IN (SELECT value FROM json_each(?1)))");
        let mut stmt = self.conn.prepare(&format!(
            "SELECT u.conversation_id, c.agent, c.workspace, c.logical_session_id,
                    c.record_kind, c.is_synthetic, u.timestamp, u.interval_start,
                    u.interval_end, u.usage_grain, u.provider, u.provider_family,
                    u.provider_inference_source, u.provider_inference_confidence,
                    u.model, u.model_family, u.model_variant, u.task,
                    u.billing_base_url, u.billing_mode, u.source_event_id, u.api_calls,
                    u.request_attempts, u.input_tokens, u.output_tokens,
                    u.cache_read_tokens, u.cache_write_tokens, u.reasoning_tokens,
                    u.total_tokens, u.reported_total_tokens, u.component_total_tokens,
                    u.token_semantics, u.actual_cost_usd, u.estimated_cost_usd,
                    u.cost_status, u.cost_source, u.cost_currency, u.pricing_version,
                    u.idx, {host}
             FROM usage_events u
             JOIN conversations c ON c.id = u.conversation_id
             WHERE {host_cond}
             ORDER BY COALESCE(u.timestamp, u.interval_start), u.conversation_id, u.idx"
        ))?;
        let rows = stmt.query_map([&hosts], |row| {
            let agent: String = row.get(1)?;
            let nonnegative = |value: i64| value.max(0) as u64;
            Ok(UsageEventRow {
                conversation_id: row.get(0)?,
                agent: agent_from_slug(&agent, 1)?,
                workspace: row.get(2)?,
                logical_session_id: row.get(3)?,
                record_kind: row.get(4)?,
                is_synthetic: row.get(5)?,
                timestamp: row.get(6)?,
                interval_start: row.get(7)?,
                interval_end: row.get(8)?,
                usage_grain: usage_grain_from_slug(&row.get::<_, String>(9)?, 9)?,
                provider: row.get(10)?,
                provider_family: row.get(11)?,
                provider_inference_source: row.get(12)?,
                provider_inference_confidence: row.get(13)?,
                model: row.get(14)?,
                model_family: row.get(15)?,
                model_variant: row.get(16)?,
                task: row.get(17)?,
                billing_base_url: row.get(18)?,
                billing_mode: row.get(19)?,
                source_event_id: row.get(20)?,
                api_calls: nonnegative(row.get(21)?),
                request_attempts: nonnegative(row.get(22)?),
                tokens: TokenCounts {
                    input: nonnegative(row.get(23)?),
                    output: nonnegative(row.get(24)?),
                    cache_read: nonnegative(row.get(25)?),
                    cache_write: nonnegative(row.get(26)?),
                    reasoning: nonnegative(row.get(27)?),
                    total: nonnegative(row.get(28)?),
                },
                reported_total_tokens: row.get::<_, Option<i64>>(29)?.map(nonnegative),
                component_total_tokens: row.get::<_, Option<i64>>(30)?.map(nonnegative),
                token_semantics: row.get(31)?,
                actual_cost_usd: row.get(32)?,
                estimated_cost_usd: row.get(33)?,
                cost_status: row.get(34)?,
                cost_source: row.get(35)?,
                cost_currency: row.get(36)?,
                pricing_version: row.get(37)?,
                idx: row.get(38)?,
                host: row.get(39)?,
            })
        })?;
        let events = rows.collect::<std::result::Result<Vec<_>, _>>()?;
        drop(stmt);

        // Labels are loaded once per record rather than repeated on each of
        // its usage rows.
        let mut label_stmt = self.conn.prepare(&format!(
            "SELECT c.id, c.title, c.external_id FROM conversations c
             WHERE c.id IN (SELECT DISTINCT conversation_id FROM usage_events)
               AND {host_cond}"
        ))?;
        let conversation_labels = label_stmt
            .query_map([&hosts], |row| {
                Ok((
                    row.get::<_, i64>(0)?,
                    ConversationLabel {
                        title: row.get(1)?,
                        external_id: row.get(2)?,
                    },
                ))
            })?
            .collect::<std::result::Result<HashMap<_, _>, _>>()?;
        drop(label_stmt);

        let mut coverage_stmt = self.conn.prepare(&format!(
            "WITH message_counts AS (
                 SELECT conversation_id,
                        SUM(CASE WHEN role = 'assistant' THEN 1 ELSE 0 END) AS assistant_messages
                 FROM messages GROUP BY conversation_id
             ), usage_counts AS (
                 SELECT conversation_id, COUNT(*) AS usage_records,
                        SUM(api_calls) AS api_calls,
                        SUM(request_attempts) AS request_attempts,
                        SUM(total_tokens) AS total_tokens
                 FROM usage_events GROUP BY conversation_id
             )
             SELECT c.agent, COUNT(*),
                    COUNT(DISTINCT COALESCE(NULLIF(c.logical_session_id, ''), 'record:' || c.id)),
                    SUM(COALESCE(m.assistant_messages, 0)),
                    SUM(CASE WHEN COALESCE(m.assistant_messages, 0) > 0 THEN 1 ELSE 0 END),
                    SUM(COALESCE(u.usage_records, 0)),
                    SUM(CASE WHEN COALESCE(u.usage_records, 0) > 0 THEN 1 ELSE 0 END),
                    SUM(CASE WHEN COALESCE(m.assistant_messages, 0) > 0
                                  AND COALESCE(u.usage_records, 0) = 0 THEN 1 ELSE 0 END),
                    SUM(COALESCE(u.api_calls, 0)),
                    SUM(COALESCE(u.request_attempts, 0)),
                    SUM(COALESCE(u.total_tokens, 0))
             FROM conversations c
             LEFT JOIN message_counts m ON m.conversation_id = c.id
             LEFT JOIN usage_counts u ON u.conversation_id = c.id
             WHERE {host_cond}
             GROUP BY c.agent ORDER BY c.agent"
        ))?;
        let source_coverage = coverage_stmt
            .query_map([&hosts], |row| {
                Ok(SourceCoverage {
                    agent: row.get(0)?,
                    transcript_records: nonnegative_i64(row.get(1)?),
                    logical_sessions: nonnegative_i64(row.get(2)?),
                    assistant_messages: nonnegative_i64(row.get(3)?),
                    assistant_records: nonnegative_i64(row.get(4)?),
                    usage_records: nonnegative_i64(row.get(5)?),
                    usage_bearing_records: nonnegative_i64(row.get(6)?),
                    assistant_without_usage_records: nonnegative_i64(row.get(7)?),
                    api_calls: nonnegative_i64(row.get(8)?),
                    request_attempts: nonnegative_i64(row.get(9)?),
                    total_tokens: nonnegative_i64(row.get(10)?),
                })
            })?
            .collect::<std::result::Result<Vec<_>, _>>()?;
        let indexed_conversations: i64 = self.conn.query_row(
            &format!("SELECT COUNT(*) FROM conversations c WHERE {host_cond}"),
            [&hosts],
            |row| row.get(0),
        )?;
        let indexed_messages: i64 = self.conn.query_row(
            &format!(
                "SELECT COUNT(*) FROM messages m JOIN conversations c ON c.id = m.conversation_id
                 WHERE {host_cond}"
            ),
            [&hosts],
            |row| row.get(0),
        )?;
        Ok(UsageDataset {
            events,
            indexed_conversations: nonnegative_i64(indexed_conversations),
            indexed_messages: nonnegative_i64(indexed_messages),
            source_coverage,
            conversation_labels,
        })
    }

    /// Find DB rows whose backing source file no longer exists on disk.
    ///
    /// Only inspects rows for agents in `detected_agents`. Rows whose agent is
    /// not currently detected (env var/root temporarily disappeared) are skipped
    /// to avoid wiping the entire agent's history.
    ///
    /// Existence is checked via [`Path::try_exists`], which is tri-state:
    /// - `Ok(true)` -> keep
    /// - `Ok(false)` -> include in result (deletion candidate)
    /// - `Err(_)` -> caller's responsibility; this function only returns confirmed misses.
    ///   Use [`Self::delete_missing_sources`] to also collect uncertain rows.
    pub fn find_missing_sources(
        &self,
        detected_agents: &HashSet<Agent>,
    ) -> Result<Vec<MissingSource>> {
        let host = self.default_host()?;
        let (missing, _) = self
            .classify_missing_sources(&host, detected_agents, |_, path| Ok(path.try_exists()?))?;
        Ok(missing)
    }

    /// Classify stale rows using a connector-aware source existence check.
    /// Database connectors use this for virtual per-session source paths.
    /// Only `host`'s rows are inspected: a scan on this machine says nothing
    /// about sources that live on another host.
    pub fn classify_missing_sources<F>(
        &self,
        host: &str,
        detected_agents: &HashSet<Agent>,
        source_exists: F,
    ) -> Result<MissingSourceClassification>
    where
        F: Fn(Agent, &Path) -> Result<bool>,
    {
        let mut stmt = self.conn.prepare(&format!(
            "SELECT id, agent, source_path FROM conversations WHERE {} = ?",
            self.host_expr("")
        ))?;
        let rows: Vec<(i64, String, String)> = stmt
            .query_map([host], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))?
            .collect::<Result<Vec<_>, _>>()?;
        drop(stmt);

        let mut missing = Vec::new();
        let mut uncertain = Vec::new();
        for (id, agent_slug, path) in rows {
            let agent = agent_from_slug(&agent_slug, 1)?;
            if !detected_agents.contains(&agent) {
                continue;
            }
            let p = PathBuf::from(&path);
            match source_exists(agent, &p) {
                Ok(true) => {}
                Ok(false) => missing.push(MissingSource {
                    id,
                    agent,
                    source_path: p,
                }),
                Err(error) => uncertain.push((id, p, error.to_string())),
            }
        }
        Ok((missing, uncertain))
    }

    /// Delete DB rows whose backing source file is confirmed missing on disk.
    ///
    /// Fail-safe semantics:
    /// - Rows for agents not in `detected_agents` are always kept.
    /// - Rows whose existence check errors are kept and reported in
    ///   `uncertain_paths` with the OS error message.
    /// - Only rows whose `try_exists()` returns `Ok(false)` are deleted.
    ///
    /// Returns the IDs and paths deleted plus the uncertain rows. The caller
    /// is responsible for issuing the corresponding Tantivy deletions so the
    /// two stores stay consistent.
    pub fn delete_missing_sources(
        &mut self,
        detected_agents: &HashSet<Agent>,
    ) -> Result<StaleDeletionSummary> {
        let host = self.default_host()?;
        self.delete_missing_sources_with(&host, detected_agents, |_, path| Ok(path.try_exists()?))
    }

    /// Delete stale rows using a connector-aware source existence check.
    pub fn delete_missing_sources_with<F>(
        &mut self,
        host: &str,
        detected_agents: &HashSet<Agent>,
        source_exists: F,
    ) -> Result<StaleDeletionSummary>
    where
        F: Fn(Agent, &Path) -> Result<bool>,
    {
        let (to_delete, uncertain) =
            self.classify_missing_sources(host, detected_agents, source_exists)?;

        let mut summary = StaleDeletionSummary {
            uncertain_paths: uncertain,
            ..Default::default()
        };

        if to_delete.is_empty() {
            return Ok(summary);
        }

        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        // Archive mode may have been enabled since the rows were classified.
        if archive_mode_on(&tx)? {
            return Ok(summary);
        }
        for missing in &to_delete {
            tx.execute("DELETE FROM conversations WHERE id = ?", [missing.id])?;
            summary.deleted_ids.push(missing.id);
            summary.deleted_paths.push(missing.source_path.clone());
        }
        tx.commit()?;

        if !summary.uncertain_paths.is_empty() {
            for (id, p, err) in &summary.uncertain_paths {
                tracing::warn!(
                    "Could not verify existence of source for conversation {} ({}): {} — keeping row",
                    id,
                    p.display(),
                    err
                );
            }
        }

        Ok(summary)
    }

    /// Rows whose source is missing because the session moved: another row
    /// of the same agent has the same session ID and file name (ignoring a
    /// `.zst` suffix) and its source still exists. Used when stale cleanup is
    /// off, so Codex archiving/compression and similar moves do not leave
    /// duplicate rows while sessions pruned by their harness stay indexed.
    pub fn classify_moved_sources<F>(
        &self,
        host: &str,
        detected_agents: &HashSet<Agent>,
        source_exists: F,
    ) -> Result<MissingSourceClassification>
    where
        F: Fn(Agent, &Path) -> Result<bool>,
    {
        let (missing, uncertain) =
            self.classify_missing_sources(host, detected_agents, source_exists)?;
        if missing.is_empty() {
            return Ok((missing, uncertain));
        }

        fn move_key(
            agent: &str,
            external_id: &str,
            path: &Path,
        ) -> Option<(String, String, String)> {
            let name = path.file_name()?.to_string_lossy();
            let name = name.strip_suffix(".zst").unwrap_or(&name).to_string();
            Some((agent.to_string(), external_id.to_string(), name))
        }

        let missing_ids: HashSet<i64> = missing.iter().map(|row| row.id).collect();
        let uncertain_ids: HashSet<i64> = uncertain.iter().map(|row| row.0).collect();
        let mut stmt = self.conn.prepare(&format!(
            "SELECT id, agent, external_id, source_path FROM conversations
             WHERE external_id IS NOT NULL AND external_id != '' AND {} = ?",
            self.host_expr("")
        ))?;
        let rows: Vec<(i64, String, String, String)> = stmt
            .query_map([host], |row| {
                Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?))
            })?
            .collect::<Result<Vec<_>, _>>()?;
        drop(stmt);

        let mut live_keys = HashSet::new();
        let mut keys_by_id = std::collections::HashMap::new();
        for (id, agent, external_id, path) in &rows {
            let Some(key) = move_key(agent, external_id, Path::new(path)) else {
                continue;
            };
            if !missing_ids.contains(id) && !uncertain_ids.contains(id) {
                live_keys.insert(key.clone());
            }
            keys_by_id.insert(*id, key);
        }
        let moved = missing
            .into_iter()
            .filter(|row| {
                keys_by_id
                    .get(&row.id)
                    .is_some_and(|key| live_keys.contains(key))
            })
            .collect();
        Ok((moved, uncertain))
    }

    /// Delete the rows `classify_moved_sources` reports.
    pub fn delete_moved_sources_with<F>(
        &mut self,
        host: &str,
        detected_agents: &HashSet<Agent>,
        source_exists: F,
    ) -> Result<StaleDeletionSummary>
    where
        F: Fn(Agent, &Path) -> Result<bool>,
    {
        let (moved, uncertain) =
            self.classify_moved_sources(host, detected_agents, source_exists)?;
        let mut summary = StaleDeletionSummary {
            uncertain_paths: uncertain,
            ..Default::default()
        };
        if moved.is_empty() {
            return Ok(summary);
        }
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        if archive_mode_on(&tx)? {
            return Ok(summary);
        }
        for row in &moved {
            tx.execute("DELETE FROM conversations WHERE id = ?", [row.id])?;
            summary.deleted_ids.push(row.id);
            summary.deleted_paths.push(row.source_path.clone());
        }
        tx.commit()?;
        Ok(summary)
    }

    /// Conversation ids whose workspace is inside the given project scope
    /// (or unrecorded) and, when given, that belong to `host_filter`. Used
    /// to constrain result sets built outside SQL, e.g. semantic search hits.
    pub fn scoped_conversation_ids(
        &self,
        scope_roots: Option<&[String]>,
        host_filter: Option<&str>,
    ) -> Result<HashSet<i64>> {
        let (cond, params) = self.conversation_filter(scope_roots, host_filter);
        let mut stmt = self
            .conn
            .prepare(&format!("SELECT c.id FROM conversations c WHERE {cond}"))?;
        let rows = stmt.query_map(rusqlite::params_from_iter(params.iter()), |row| {
            row.get::<_, i64>(0)
        })?;
        Ok(rows.collect::<Result<HashSet<_>, _>>()?)
    }

    /// SQL condition over `conversations c` for project scope and host.
    fn conversation_filter(
        &self,
        scope_roots: Option<&[String]>,
        host_filter: Option<&str>,
    ) -> (String, Vec<String>) {
        let mut clauses = Vec::new();
        let mut params = Vec::new();
        if let Some(roots) = scope_roots {
            let (cond, scope_params) = scope_condition("c.workspace", roots);
            clauses.push(cond);
            params.extend(scope_params);
        }
        if let Some(host) = host_filter {
            clauses.push(format!("{} = ?", self.host_expr("c.")));
            params.push(host.to_string());
        }
        if clauses.is_empty() {
            ("1=1".to_string(), params)
        } else {
            (clauses.join(" AND "), params)
        }
    }

    /// Get storage statistics
    pub fn stats(&self) -> Result<StorageStats> {
        self.stats_scoped(None, None)
    }

    /// Get storage statistics, optionally scoped to project roots and a host.
    ///
    /// A scoped view counts conversations whose workspace equals a root, lives
    /// underneath one, or is unrecorded (NULL/empty) — sources that never
    /// record a cwd must not vanish from scoped views.
    pub fn stats_scoped(
        &self,
        scope_roots: Option<&[String]>,
        host_filter: Option<&str>,
    ) -> Result<StorageStats> {
        let (cond, params) = self.conversation_filter(scope_roots, host_filter);

        let total_conversations: i64 = self.conn.query_row(
            &format!("SELECT COUNT(*) FROM conversations c WHERE {cond}"),
            rusqlite::params_from_iter(params.iter()),
            |row| row.get(0),
        )?;

        let total_messages: i64 = self.conn.query_row(
            &format!(
                "SELECT COUNT(*) FROM messages m
                 JOIN conversations c ON m.conversation_id = c.id
                 WHERE {cond}"
            ),
            rusqlite::params_from_iter(params.iter()),
            |row| row.get(0),
        )?;

        // Conversation counts by agent
        let mut by_agent: HashMap<Agent, AgentStats> = HashMap::new();
        {
            let mut stmt = self.conn.prepare(&format!(
                "SELECT c.agent, COUNT(*) FROM conversations c WHERE {cond} GROUP BY c.agent"
            ))?;
            let rows = stmt.query_map(rusqlite::params_from_iter(params.iter()), |row| {
                let agent_slug: String = row.get(0)?;
                let agent = agent_from_slug(&agent_slug, 0)?;
                Ok((agent, row.get::<_, i64>(1)? as usize))
            })?;
            for row in rows {
                let (agent, conversations) = row?;
                by_agent.entry(agent).or_default().conversations = conversations;
            }
        }

        // Message counts by agent
        {
            let mut stmt = self.conn.prepare(&format!(
                "SELECT c.agent, COUNT(*) FROM messages m
                 JOIN conversations c ON m.conversation_id = c.id
                 WHERE {cond} GROUP BY c.agent"
            ))?;
            let rows = stmt.query_map(rusqlite::params_from_iter(params.iter()), |row| {
                let agent_slug: String = row.get(0)?;
                let agent = agent_from_slug(&agent_slug, 0)?;
                Ok((agent, row.get::<_, i64>(1)? as usize))
            })?;
            for row in rows {
                let (agent, messages) = row?;
                by_agent.entry(agent).or_default().messages = messages;
            }
        }

        // Conversation and message counts by host
        let mut by_host: HashMap<String, AgentStats> = HashMap::new();
        {
            let host = self.host_expr("c.");
            let mut stmt = self.conn.prepare(&format!(
                "SELECT {host}, COUNT(DISTINCT c.id), COUNT(m.id)
                 FROM conversations c
                 LEFT JOIN messages m ON m.conversation_id = c.id
                 WHERE {cond} GROUP BY {host}"
            ))?;
            let rows = stmt.query_map(rusqlite::params_from_iter(params.iter()), |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    AgentStats {
                        conversations: nonnegative_i64(row.get(1)?) as usize,
                        messages: nonnegative_i64(row.get(2)?) as usize,
                    },
                ))
            })?;
            for row in rows {
                let (host, stats) = row?;
                by_host.insert(host, stats);
            }
        }

        // Get database file size
        let db_size = fs::metadata(&self.path).map(|m| m.len()).unwrap_or(0);

        // Get last indexed timestamp
        let last_indexed: Option<i64> =
            self.conn
                .query_row("SELECT MAX(indexed_at) FROM conversations", [], |row| {
                    row.get::<_, Option<i64>>(0)
                })?;

        Ok(StorageStats {
            total_conversations: total_conversations as usize,
            total_messages: total_messages as usize,
            by_agent,
            by_host,
            db_size_bytes: db_size,
            last_indexed_at: last_indexed,
        })
    }

    /// Store an embedding
    pub fn store_embedding(&self, conv_id: i64, embedding: &[f32]) -> Result<()> {
        let bytes = embedding
            .iter()
            .flat_map(|f| f.to_le_bytes())
            .collect::<Vec<u8>>();

        self.conn.execute(
            "INSERT OR REPLACE INTO embeddings (conversation_id, embedding) VALUES (?, ?)",
            rusqlite::params![conv_id, bytes],
        )?;

        Ok(())
    }

    /// Get an embedding
    pub fn get_embedding(&self, conv_id: i64) -> Result<Option<Vec<f32>>> {
        let bytes: Option<Vec<u8>> = self
            .conn
            .query_row(
                "SELECT embedding FROM embeddings WHERE conversation_id = ?",
                [conv_id],
                |row| row.get(0),
            )
            .optional()?;

        match bytes {
            Some(b) => {
                let floats = b
                    .chunks_exact(4)
                    .map(|chunk| {
                        let bytes: [u8; 4] = chunk.try_into().unwrap();
                        f32::from_le_bytes(bytes)
                    })
                    .collect();
                Ok(Some(floats))
            }
            None => Ok(None),
        }
    }

    /// Get all embeddings
    pub fn get_all_embeddings(&self) -> Result<Vec<(i64, Vec<f32>)>> {
        let mut stmt = self
            .conn
            .prepare("SELECT conversation_id, embedding FROM embeddings")?;

        let rows = stmt.query_map([], |row| {
            let id: i64 = row.get(0)?;
            let bytes: Vec<u8> = row.get(1)?;
            let floats = bytes
                .chunks_exact(4)
                .map(|chunk| {
                    let bytes: [u8; 4] = chunk.try_into().unwrap();
                    f32::from_le_bytes(bytes)
                })
                .collect();
            Ok((id, floats))
        })?;

        let mut results = Vec::new();
        for row in rows {
            results.push(row?);
        }

        Ok(results)
    }

    /// Load fingerprint map for a specific agent (optimization for incremental indexing)
    pub fn load_fingerprint_map(&self, agent: Agent) -> Result<HashMap<PathBuf, String>> {
        let mut stmt = self.conn.prepare(
            "SELECT source_path, source_fingerprint
             FROM conversations
             WHERE agent = ?",
        )?;

        let rows = stmt.query_map([agent.slug()], |row| {
            let path: String = row.get(0)?;
            let fp: String = row.get(1)?;
            Ok((PathBuf::from(path), fp))
        })?;

        let mut map = HashMap::new();
        for row in rows {
            let (path, fp) = row?;
            map.insert(path, fp);
        }

        Ok(map)
    }

    /// Set a metadata value
    pub fn set_meta(&self, key: &str, value: &str) -> Result<()> {
        self.conn.execute(
            "INSERT OR REPLACE INTO meta (key, value) VALUES (?, ?)",
            [key, value],
        )?;
        Ok(())
    }

    pub fn delete_meta(&self, key: &str) -> Result<()> {
        self.conn.execute("DELETE FROM meta WHERE key = ?", [key])?;
        Ok(())
    }

    /// Get a metadata value
    pub fn get_meta(&self, key: &str) -> Result<Option<String>> {
        let value: Option<String> = self
            .conn
            .query_row("SELECT value FROM meta WHERE key = ?", [key], |row| {
                row.get(0)
            })
            .optional()?;
        Ok(value)
    }
}

/// Conversation row (simplified, without messages)
#[derive(Debug, Clone)]
pub struct ConversationRow {
    pub id: i64,
    pub agent: Agent,
    pub external_id: Option<String>,
    pub title: Option<String>,
    pub workspace: Option<String>,
    pub source_path: String,
    pub started_at: Option<i64>,
    pub ended_at: Option<i64>,
    pub source_fingerprint: String,
    pub logical_session_id: Option<String>,
    pub parent_external_id: Option<String>,
    pub record_kind: String,
    pub is_synthetic: bool,
    pub host: String,
    pub logical_source_key: String,
}

fn read_conversation_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<ConversationRow> {
    Ok(ConversationRow {
        id: row.get(0)?,
        agent: agent_from_slug(&row.get::<_, String>(1)?, 1)?,
        external_id: row.get(2)?,
        title: row.get(3)?,
        workspace: row.get(4)?,
        source_path: row.get(5)?,
        started_at: row.get(6)?,
        ended_at: row.get(7)?,
        source_fingerprint: row.get(8)?,
        logical_session_id: row.get(9)?,
        parent_external_id: row.get(10)?,
        record_kind: row.get(11)?,
        is_synthetic: row.get(12)?,
        host: row.get(13)?,
        logical_source_key: row.get(14)?,
    })
}

fn insert_messages(tx: &Transaction, conversation_id: i64, messages: &[Message]) -> Result<()> {
    let mut stmt = tx.prepare(
        "INSERT INTO messages
            (conversation_id, idx, role, content, timestamp, model, content_hash)
         VALUES (?, ?, ?, ?, ?, ?, ?)",
    )?;

    for msg in messages {
        // Compute content hash
        let hash = blake3::hash(msg.content.as_bytes()).to_hex().to_string();

        stmt.execute(rusqlite::params![
            conversation_id,
            msg.idx as i64,
            msg.role.as_str(),
            msg.content.as_str(),
            msg.timestamp,
            msg.model.as_deref(),
            hash,
        ])?;
    }

    Ok(())
}

fn replace_source_digests(
    tx: &Transaction,
    conversation_id: i64,
    host: &str,
    digests: &[SourceDigest],
) -> Result<()> {
    let mut by_path = HashMap::new();
    for digest in digests {
        if digest.logical_path.is_empty() {
            anyhow::bail!("Source digest has an empty logical path");
        }
        if digest.sha256.len() != 64
            || !digest
                .sha256
                .bytes()
                .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
        {
            anyhow::bail!(
                "Source digest for {} is not a lowercase hex SHA-256",
                digest.logical_path
            );
        }
        if let Some(previous) = by_path.insert(digest.logical_path.as_str(), &digest.sha256)
            && previous != &digest.sha256
        {
            anyhow::bail!("Conflicting source digests for {}", digest.logical_path);
        }
    }

    tx.execute(
        "DELETE FROM conversation_source_digests WHERE conversation_id = ?",
        [conversation_id],
    )?;
    let mut stmt = tx.prepare_cached(
        "INSERT INTO conversation_source_digests (conversation_id, host, logical_path, sha256)
         VALUES (?, ?, ?, ?)",
    )?;
    for (logical_path, sha256) in by_path {
        stmt.execute(rusqlite::params![
            conversation_id,
            host,
            logical_path,
            sha256
        ])?;
    }
    Ok(())
}

fn insert_usage_events(
    tx: &Transaction,
    conversation_id: i64,
    usage: &[UsageRecord],
) -> Result<()> {
    let mut stmt = tx.prepare(
        "INSERT INTO usage_events
            (conversation_id, idx, timestamp, provider, model, source_event_id, api_calls, input_tokens,
             output_tokens, cache_read_tokens, cache_write_tokens,
             reasoning_tokens, total_tokens, actual_cost_usd, estimated_cost_usd,
             interval_start, interval_end, usage_grain, provider_family,
             provider_inference_source, provider_inference_confidence,
             model_family, model_variant, task, billing_base_url, billing_mode,
             request_attempts, reported_total_tokens, component_total_tokens,
             token_semantics, cost_status, cost_source, cost_currency, pricing_version)
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
    )?;

    for (idx, record) in usage.iter().enumerate() {
        let mut record = record.clone();
        record.enrich_metadata();
        stmt.execute(rusqlite::params![
            conversation_id,
            idx as i64,
            record.timestamp,
            record.provider.as_deref(),
            record.model.as_deref(),
            record.source_event_id.as_deref(),
            sqlite_counter(record.api_calls),
            sqlite_counter(record.input_tokens),
            sqlite_counter(record.output_tokens),
            sqlite_counter(record.cache_read_tokens),
            sqlite_counter(record.cache_write_tokens),
            sqlite_counter(record.reasoning_tokens),
            sqlite_counter(record.total_tokens),
            record.actual_cost_usd,
            record.estimated_cost_usd,
            record.metadata.interval_start,
            record.metadata.interval_end,
            record.metadata.grain.as_str(),
            record.metadata.provider_family.as_deref(),
            record.metadata.provider_inference_source.as_deref(),
            record.metadata.provider_inference_confidence.as_deref(),
            record.metadata.model_family.as_deref(),
            record.metadata.model_variant.as_deref(),
            record.metadata.task.as_deref(),
            record.metadata.billing_base_url.as_deref(),
            record.metadata.billing_mode.as_deref(),
            sqlite_counter(record.metadata.request_attempts),
            record.metadata.reported_total_tokens.map(sqlite_counter),
            record.metadata.component_total_tokens.map(sqlite_counter),
            record.metadata.token_semantics.as_deref(),
            record.metadata.cost_status.as_deref(),
            record.metadata.cost_source.as_deref(),
            record.metadata.cost_currency.as_deref(),
            record.metadata.pricing_version.as_deref(),
        ])?;
    }

    Ok(())
}

fn sqlite_counter(value: u64) -> i64 {
    value.min(i64::MAX as u64) as i64
}

fn read_conversation_link(row: &rusqlite::Row<'_>) -> rusqlite::Result<ConversationLink> {
    Ok(ConversationLink {
        link_kind: row.get(1)?,
        agent: agent_from_slug(&row.get::<_, String>(2)?, 2)?,
        external_id: row.get(3)?,
    })
}

fn nonnegative_i64(value: i64) -> u64 {
    value.max(0) as u64
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::indexer::REDACTION_MIGRATION_STATE_KEY;
    use crate::model::S2CODE_PROVIDER_LINK_KIND;
    use tempfile::NamedTempFile;

    fn create_database_at_version(path: &Path, version: u32) -> Connection {
        let connection = Connection::open(path).unwrap();
        connection
            .execute_batch(
                "CREATE TABLE schema_migrations (
                    version INTEGER PRIMARY KEY,
                    applied_at INTEGER NOT NULL
                );",
            )
            .unwrap();
        for migration in MIGRATIONS
            .iter()
            .filter(|migration| migration.version <= version)
        {
            connection.execute_batch(migration.sql).unwrap();
            connection
                .execute(
                    "INSERT INTO schema_migrations (version, applied_at) VALUES (?, 0)",
                    [migration.version],
                )
                .unwrap();
        }
        connection
    }

    fn create_test_conversation() -> Conversation {
        Conversation {
            agent: Agent::ClaudeCode,
            external_id: Some("test-123".to_string()),
            title: Some("Test Conversation".to_string()),
            workspace: Some(PathBuf::from("/test/workspace")),
            source_path: PathBuf::from("/test/session.jsonl"),
            source_files: vec![SourceFile {
                path: PathBuf::from("/test/session.jsonl"),
                mtime: 1000,
                size: 500,
            }],
            source_fingerprint: "abc123".to_string(),
            started_at: Some(1000),
            ended_at: Some(2000),
            messages: vec![
                Message {
                    idx: 0,
                    role: Role::User,
                    content: "Hello".to_string(),
                    timestamp: Some(1000),
                    model: None,
                },
                Message {
                    idx: 1,
                    role: Role::Assistant,
                    content: "Hi there!".to_string(),
                    timestamp: Some(2000),
                    model: Some("claude-3".to_string()),
                },
            ],
            usage: vec![],
            metadata: Default::default(),
            links: vec![],
            host: crate::model::default_host(),
            logical_source_key: None,
            source_digests: Vec::new(),
        }
    }

    #[test]
    fn test_storage_basic() {
        let temp_file = NamedTempFile::new().unwrap();
        let mut storage = Storage::new(temp_file.path()).unwrap();

        let conv = create_test_conversation();
        let outcome = storage.upsert_conversation(&conv).unwrap();

        assert!(outcome.inserted);
        assert!(outcome.changed);
        assert!(outcome.conversation_id > 0);

        // Second insert should not change
        let outcome2 = storage.upsert_conversation(&conv).unwrap();
        assert!(!outcome2.inserted);
        assert!(!outcome2.changed);

        // Get conversation
        let retrieved = storage.get_conversation(outcome.conversation_id).unwrap();
        assert!(retrieved.is_some());

        let retrieved = retrieved.unwrap();
        assert_eq!(retrieved.messages.len(), 2);

        // Stats
        let stats = storage.stats().unwrap();
        assert_eq!(stats.total_conversations, 1);
        assert_eq!(stats.total_messages, 2);
    }

    #[test]
    fn s2code_external_id_fallback_never_hijacks_another_agent() {
        let temp_file = NamedTempFile::new().unwrap();
        let mut storage = Storage::new(temp_file.path()).unwrap();
        let mut provider = create_test_conversation();
        provider.agent = Agent::Codex;
        provider.external_id = Some("shared-native-id".into());
        provider.source_path = PathBuf::from("/test/provider.jsonl");
        provider.source_files[0].path = provider.source_path.clone();
        let provider_id = storage
            .upsert_conversation(&provider)
            .unwrap()
            .conversation_id;

        let mut s2code = create_test_conversation();
        s2code.agent = Agent::S2Code;
        s2code.external_id = Some("shared-native-id".into());
        s2code.source_path = PathBuf::from("/test/s2code.jsonl.zst");
        s2code.source_files[0].path = s2code.source_path.clone();
        s2code.source_fingerprint = "s2code-fingerprint".into();
        let s2code_id = storage
            .upsert_conversation(&s2code)
            .unwrap()
            .conversation_id;

        assert_ne!(provider_id, s2code_id);
        assert_eq!(storage.stats().unwrap().total_conversations, 2);
        assert_eq!(
            storage
                .get_conversation(provider_id)
                .unwrap()
                .unwrap()
                .agent,
            Agent::Codex
        );
        assert_eq!(
            storage.get_conversation(s2code_id).unwrap().unwrap().agent,
            Agent::S2Code
        );
    }

    #[test]
    fn s2code_external_id_fallback_refreshes_path_with_same_fingerprint() {
        let temp_file = NamedTempFile::new().unwrap();
        let mut storage = Storage::new(temp_file.path()).unwrap();
        let mut conv = create_test_conversation();
        conv.agent = Agent::S2Code;
        conv.external_id = Some("moved-thread".into());
        conv.source_path = PathBuf::from("/definitely/missing/old.jsonl.zst");
        conv.source_files[0].path = conv.source_path.clone();
        conv.source_fingerprint = "s2code:same-fingerprint".into();
        let first = storage.upsert_conversation(&conv).unwrap();

        conv.source_path = PathBuf::from("/definitely/missing/new.jsonl.zst");
        conv.source_files[0].path = conv.source_path.clone();
        let moved = storage.upsert_conversation(&conv).unwrap();

        assert_eq!(moved.conversation_id, first.conversation_id);
        assert!(moved.changed);
        assert!(!moved.inserted);
        let stored = storage
            .get_conversation(first.conversation_id)
            .unwrap()
            .unwrap();
        assert_eq!(stored.source_path, conv.source_path);
    }

    fn provider_link(external_id: &str) -> ConversationLink {
        ConversationLink {
            link_kind: S2CODE_PROVIDER_LINK_KIND.into(),
            agent: Agent::OpenCode,
            external_id: external_id.into(),
        }
    }

    #[test]
    fn upsert_replaces_links_atomically_and_deduplicates() {
        let temp_file = NamedTempFile::new().unwrap();
        let mut storage = Storage::new(temp_file.path()).unwrap();
        let mut conv = create_test_conversation();
        let old = provider_link("ses_old");
        let new = provider_link("ses_new");
        conv.links = vec![old.clone(), old.clone()];
        let id = storage.upsert_conversation(&conv).unwrap().conversation_id;
        assert_eq!(
            storage.get_conversation(id).unwrap().unwrap().links,
            std::slice::from_ref(&old)
        );

        storage
            .conn
            .execute_batch(
                "CREATE TEMP TRIGGER reject_test_link BEFORE INSERT ON conversation_links
             WHEN NEW.external_id = 'ses_reject'
             BEGIN SELECT RAISE(ABORT, 'test link rejected'); END;",
            )
            .unwrap();
        conv.links = vec![new.clone(), provider_link("ses_reject")];
        conv.source_fingerprint = "changed".into();
        conv.messages[0].content = "Updated message".into();
        assert!(storage.upsert_conversation(&conv).is_err());
        let stored = storage.get_conversation(id).unwrap().unwrap();
        assert_eq!(stored.links, [old]);
        assert_eq!(stored.messages[0].content, "Hello");
        assert_eq!(stored.source_fingerprint, "abc123");

        conv.links = vec![new.clone()];
        let outcome = storage.upsert_conversation(&conv).unwrap();
        assert!(outcome.changed && !outcome.inserted);
        assert_eq!(outcome.conversation_id, id);
        assert_eq!(storage.get_conversation(id).unwrap().unwrap().links, [new]);

        conv.links.clear();
        conv.source_fingerprint = "links-cleared".into();
        storage.upsert_conversation(&conv).unwrap();
        assert!(storage.conversation_links(&[id]).unwrap().is_empty());
    }

    #[test]
    fn link_lookups_return_all_claimants_and_provider_matches() {
        let temp_file = NamedTempFile::new().unwrap();
        let mut storage = Storage::new(temp_file.path()).unwrap();
        let mut conv = create_test_conversation();
        let shared = provider_link("ses_shared");
        let other = provider_link("ses_other");
        conv.links = vec![shared.clone(), other.clone()];
        let first = storage.upsert_conversation(&conv).unwrap().conversation_id;
        conv.links = vec![shared.clone()];
        conv.source_path = "/test/second.jsonl".into();
        let second = storage.upsert_conversation(&conv).unwrap().conversation_id;

        conv.links.clear();
        conv.agent = Agent::OpenCode;
        conv.external_id = Some(shared.external_id.clone());
        conv.source_path = "/test/provider.jsonl".into();
        let provider = storage.upsert_conversation(&conv).unwrap().conversation_id;
        conv.source_path = "/test/provider-copy.jsonl".into();
        let copy = storage.upsert_conversation(&conv).unwrap().conversation_id;

        let reader = Storage::open_read_only(temp_file.path()).unwrap().unwrap();
        let links = reader
            .conversation_links(&[second, first, second, provider])
            .unwrap();
        assert_eq!(
            links,
            HashMap::from([
                (first, vec![other.clone(), shared.clone()]),
                (second, vec![shared.clone()]),
            ])
        );
        let another_kind = ConversationLink {
            link_kind: "other_kind".into(),
            ..shared.clone()
        };
        let claims = reader
            .conversation_link_claimants(&[
                shared.clone(),
                other.clone(),
                shared.clone(),
                another_kind,
            ])
            .unwrap();
        assert_eq!(
            claims,
            HashMap::from([(shared.clone(), vec![first, second]), (other, vec![first])])
        );

        let key = (Agent::OpenCode, shared.external_id.as_str());
        let providers = reader
            .provider_conversation_ids(&[key, key, (Agent::Codex, key.1)])
            .unwrap();
        assert_eq!(
            providers,
            HashMap::from([((Agent::OpenCode, shared.external_id), vec![provider, copy])])
        );
    }

    #[test]
    fn deleting_a_conversation_cascades_to_links() {
        let temp_file = NamedTempFile::new().unwrap();
        let mut storage = Storage::new(temp_file.path()).unwrap();
        let mut conv = create_test_conversation();
        let link = provider_link("ses_linked");
        conv.links = vec![link.clone()];
        let id = storage.upsert_conversation(&conv).unwrap().conversation_id;
        let summary = storage
            .delete_missing_sources_with(DEFAULT_HOST, &HashSet::from([conv.agent]), |_, _| {
                Ok(false)
            })
            .unwrap();
        assert_eq!(summary.deleted_ids, [id]);
        assert!(
            storage
                .conversation_link_claimants(&[link])
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn migration_006_preserves_v5_data_and_redaction_state() {
        let temp_file = NamedTempFile::new().unwrap();
        let connection = create_database_at_version(temp_file.path(), 5);
        let state = r#"{"version":1,"fingerprint":"redacted","completed_at":123}"#;
        connection.execute_batch(
            "INSERT INTO conversations
                 (agent, external_id, title, source_path, indexed_at, source_mtime_max, source_fingerprint)
             VALUES ('opencode', 'ses_legacy', 'Legacy', '/legacy/session', 0, 0, 'redacted-fp');
             INSERT INTO messages (conversation_id, idx, role, content, content_hash)
             VALUES (1, 0, 'user', 'Password: [REDACTED]', 'hash');",
        ).unwrap();
        connection
            .execute(
                "INSERT INTO meta (key, value) VALUES (?, ?)",
                [REDACTION_MIGRATION_STATE_KEY, state],
            )
            .unwrap();
        drop(connection);

        let legacy = Storage::open_read_only(temp_file.path()).unwrap().unwrap();
        assert!(
            legacy
                .get_conversation(1)
                .unwrap()
                .unwrap()
                .links
                .is_empty()
        );
        drop(legacy);

        let storage = Storage::new(temp_file.path()).unwrap();
        let legacy = storage.get_conversation(1).unwrap().unwrap();
        assert_eq!(legacy.title.as_deref(), Some("Legacy"));
        assert_eq!(legacy.source_fingerprint, "redacted-fp");
        assert_eq!(legacy.messages[0].content, "Password: [REDACTED]");
        assert_eq!(
            storage
                .get_meta(REDACTION_MIGRATION_STATE_KEY)
                .unwrap()
                .as_deref(),
            Some(state)
        );
        assert!(legacy.links.is_empty());
        let v5_error = ensure_supported_schema_version_max(&storage.conn, 5).unwrap_err();
        assert!(format!("{v5_error:#}").contains(&format!(
            "schema version {} is newer",
            latest_supported_schema_version()
        )));
    }

    #[test]
    fn usage_round_trips_and_is_replaced_atomically_on_update() {
        let temp_file = NamedTempFile::new().unwrap();
        let mut storage = Storage::new(temp_file.path()).unwrap();
        let mut conv = create_test_conversation();
        conv.metadata = ConversationMetadata {
            logical_session_id: Some("logical-session".to_string()),
            parent_external_id: Some("parent-session".to_string()),
            record_kind: Some("child_agent".to_string()),
            is_synthetic: true,
        };
        conv.usage = vec![UsageRecord {
            timestamp: Some(2_000),
            provider: Some("anthropic".to_string()),
            model: Some("claude-3".to_string()),
            source_event_id: Some("message:test".to_string()),
            api_calls: 2,
            input_tokens: 100,
            output_tokens: 50,
            cache_read_tokens: 25,
            cache_write_tokens: 5,
            reasoning_tokens: 10,
            total_tokens: 180,
            actual_cost_usd: None,
            estimated_cost_usd: Some(0.25),
            metadata: UsageMetadata {
                interval_start: Some(1_000),
                interval_end: Some(2_000),
                grain: UsageGrain::IntervalAggregate,
                provider_family: Some("anthropic".to_string()),
                provider_inference_source: Some("raw_provider".to_string()),
                provider_inference_confidence: Some("high".to_string()),
                model_family: Some("claude".to_string()),
                model_variant: Some("high".to_string()),
                task: Some("review".to_string()),
                billing_base_url: Some("https://api.anthropic.com".to_string()),
                billing_mode: Some("api".to_string()),
                request_attempts: 3,
                reported_total_tokens: Some(180),
                component_total_tokens: Some(180),
                token_semantics: Some("test-v1".to_string()),
                cost_status: Some("source_estimated".to_string()),
                cost_source: Some("fixture".to_string()),
                cost_currency: Some("USD".to_string()),
                pricing_version: Some("fixture-v1".to_string()),
            },
        }];
        conv.usage[0].enrich_metadata();

        let outcome = storage.upsert_conversation(&conv).unwrap();
        let stored = storage
            .get_conversation(outcome.conversation_id)
            .unwrap()
            .unwrap();
        assert_eq!(stored.metadata, conv.metadata);
        assert_eq!(stored.usage, conv.usage);

        let dataset = storage.usage_dataset().unwrap();
        assert_eq!(dataset.events.len(), 1);
        assert_eq!(dataset.events[0].agent, Agent::ClaudeCode);
        assert_eq!(dataset.events[0].api_calls, 2);
        assert_eq!(dataset.events[0].request_attempts, 3);
        assert_eq!(dataset.events[0].tokens.total, 180);
        assert_eq!(
            dataset.events[0].provider_family.as_deref(),
            Some("anthropic")
        );
        assert_eq!(dataset.events[0].model_family.as_deref(), Some("claude"));
        assert_eq!(dataset.events[0].model_variant.as_deref(), Some("high"));
        assert_eq!(dataset.events[0].task.as_deref(), Some("review"));
        assert_eq!(
            dataset.events[0].token_semantics.as_deref(),
            Some("test-v1")
        );
        assert_eq!(
            dataset.events[0].pricing_version.as_deref(),
            Some("fixture-v1")
        );
        assert_eq!(dataset.indexed_conversations, 1);
        assert_eq!(dataset.indexed_messages, 2);
        assert_eq!(dataset.events[0].idx, 0);
        let label = &dataset.conversation_labels[&outcome.conversation_id];
        assert_eq!(label.title, conv.title);
        assert_eq!(label.external_id, conv.external_id);

        conv.source_fingerprint = "replacement".to_string();
        conv.usage[0].total_tokens = 200;
        storage.upsert_conversation(&conv).unwrap();
        let replaced = storage.get_usage(outcome.conversation_id).unwrap();
        assert_eq!(replaced.len(), 1);
        assert_eq!(replaced[0].total_tokens, 200);
    }

    #[test]
    fn migration_004_preserves_raw_dimensions_and_backfills_only_known_provenance() {
        let temp_file = NamedTempFile::new().unwrap();
        let connection = create_database_at_version(temp_file.path(), 3);
        connection
            .execute(
                "INSERT INTO conversations
                    (agent, external_id, title, workspace, source_path, started_at, ended_at,
                     indexed_at, source_mtime_max, source_fingerprint)
                 VALUES ('opencode', 'legacy-session', 'Legacy', '/workspace', '/legacy/session',
                         0, 0, 3000, 4000, 'legacy-fingerprint')",
                [],
            )
            .unwrap();
        connection
            .execute_batch(
                "UPDATE conversations SET workspace = '' WHERE id = 1;
                 INSERT INTO conversations
                    (agent, external_id, title, workspace, source_path, started_at, ended_at,
                     indexed_at, source_mtime_max, source_fingerprint)
                 VALUES ('opencode', '', 'No external ID', '', '/legacy/no-id',
                         0, 0, 3000, 4000, 'legacy-no-id');
                 INSERT INTO messages
                    (conversation_id, idx, role, content, timestamp, model, content_hash)
                 VALUES (1, 0, 'assistant', 'Legacy message', 0, '', 'hash');
                 INSERT INTO usage_events
                    (conversation_id, idx, provider, model, api_calls, input_tokens,
                     output_tokens, cache_read_tokens, cache_write_tokens, total_tokens,
                     actual_cost_usd, estimated_cost_usd)
                 VALUES
                    (1, 0, 'vertex', 'gpt-5.6-sol', 2, 10, 20, 3, 4, 37, 0, 0),
                    (1, 1, 'anthropic', 'claude-4', 1, 1, 2, 0, 0, 3, 1.25, 2.5),
                    (1, 2, 'openai', 'gpt-5', 1, 2, 3, 0, 0, 5, NULL, 0.75),
                    (1, 3, 'openai', 'gpt-5', 1, 2, 3, 0, 0, 5, 1e999, NULL),
                    (1, 4, 'openai', 'gpt-5', 1, 9223372036854775807, 1, 0, 0,
                     9223372036854775807, NULL, NULL);",
            )
            .unwrap();
        drop(connection);

        let storage = Storage::new(temp_file.path()).unwrap();
        let conversation = storage.get_conversation(1).unwrap().unwrap();
        assert_eq!(
            conversation.metadata.logical_session_id.as_deref(),
            Some("legacy-session")
        );
        assert_eq!(conversation.metadata.parent_external_id, None);
        assert_eq!(
            conversation.metadata.record_kind.as_deref(),
            Some("top_level")
        );
        assert!(!conversation.metadata.is_synthetic);
        assert_eq!(conversation.workspace, None);
        assert_eq!(conversation.started_at, None);
        assert_eq!(conversation.ended_at, None);
        assert_eq!(conversation.messages[0].timestamp, None);
        assert_eq!(conversation.messages[0].model, None);

        let no_external_id = storage.get_conversation(2).unwrap().unwrap();
        assert_eq!(no_external_id.external_id, None);
        assert_eq!(no_external_id.workspace, None);
        assert_eq!(no_external_id.metadata.logical_session_id, None);

        let usage = conversation.usage;
        assert_eq!(usage.len(), 5);
        assert_eq!(usage[0].provider.as_deref(), Some("vertex"));
        assert_eq!(usage[0].model.as_deref(), Some("gpt-5.6-sol"));
        assert_eq!(usage[0].metadata.provider_family, None);
        assert_eq!(usage[0].metadata.provider_inference_source, None);
        assert_eq!(usage[0].metadata.provider_inference_confidence, None);
        assert_eq!(usage[0].metadata.model_family, None);
        assert_eq!(usage[0].metadata.request_attempts, 2);
        assert_eq!(usage[0].metadata.reported_total_tokens, None);
        assert_eq!(usage[0].metadata.component_total_tokens, Some(37));
        assert_eq!(usage[0].metadata.token_semantics, None);
        assert_eq!(usage[0].metadata.cost_status.as_deref(), Some("unknown"));
        assert_eq!(usage[0].metadata.cost_currency, None);

        assert_eq!(
            usage[1].metadata.cost_status.as_deref(),
            Some("reported_actual")
        );
        assert_eq!(usage[1].metadata.cost_currency.as_deref(), Some("USD"));
        assert_eq!(
            usage[2].metadata.cost_status.as_deref(),
            Some("source_estimated")
        );
        assert_eq!(usage[2].metadata.cost_currency.as_deref(), Some("USD"));
        assert_eq!(usage[3].metadata.cost_status.as_deref(), Some("unknown"));
        assert_eq!(usage[3].metadata.cost_currency, None);
        assert_eq!(
            usage[4].metadata.component_total_tokens,
            Some(i64::MAX as u64)
        );

        let latest: u32 = storage
            .conn
            .query_row("SELECT MAX(version) FROM schema_migrations", [], |row| {
                row.get(0)
            })
            .unwrap();
        assert_eq!(latest, latest_supported_schema_version());
    }

    #[test]
    fn optional_conversation_and_message_fields_round_trip_as_null() {
        let temp_file = NamedTempFile::new().unwrap();
        let mut storage = Storage::new(temp_file.path()).unwrap();
        let mut conversation = create_test_conversation();
        conversation.external_id = None;
        conversation.workspace = None;
        conversation.started_at = None;
        conversation.ended_at = None;
        for message in &mut conversation.messages {
            message.timestamp = None;
            message.model = None;
        }

        let outcome = storage.upsert_conversation(&conversation).unwrap();
        let stored = storage
            .get_conversation(outcome.conversation_id)
            .unwrap()
            .unwrap();
        assert_eq!(stored.external_id, None);
        assert_eq!(stored.workspace, None);
        assert_eq!(stored.started_at, None);
        assert_eq!(stored.ended_at, None);
        assert!(
            stored
                .messages
                .iter()
                .all(|message| message.timestamp.is_none())
        );
        assert!(
            stored
                .messages
                .iter()
                .all(|message| message.model.is_none())
        );

        conversation.external_id = Some("temporary-id".to_string());
        conversation.workspace = Some(PathBuf::from("/temporary"));
        conversation.started_at = Some(10);
        conversation.ended_at = Some(20);
        conversation.messages[0].timestamp = Some(10);
        conversation.messages[0].model = Some("temporary-model".to_string());
        conversation.source_fingerprint = "temporary-values".to_string();
        storage.upsert_conversation(&conversation).unwrap();

        conversation.external_id = None;
        conversation.workspace = None;
        conversation.started_at = None;
        conversation.ended_at = None;
        conversation.messages[0].timestamp = None;
        conversation.messages[0].model = None;
        conversation.source_fingerprint = "cleared-values".to_string();
        storage.upsert_conversation(&conversation).unwrap();
        let cleared = storage
            .get_conversation(outcome.conversation_id)
            .unwrap()
            .unwrap();
        assert_eq!(cleared.external_id, None);
        assert_eq!(cleared.workspace, None);
        assert_eq!(cleared.started_at, None);
        assert_eq!(cleared.ended_at, None);
        assert_eq!(cleared.messages[0].timestamp, None);
        assert_eq!(cleared.messages[0].model, None);
    }

    #[test]
    fn future_schema_versions_are_rejected_without_applying_missing_migrations() {
        let temp_file = NamedTempFile::new().unwrap();
        let connection = create_database_at_version(temp_file.path(), 3);
        let future_version = latest_supported_schema_version() + 1;
        connection
            .execute(
                "INSERT INTO schema_migrations (version, applied_at) VALUES (?, 0)",
                [future_version],
            )
            .unwrap();
        drop(connection);

        let error = match Storage::new(temp_file.path()) {
            Ok(_) => panic!("future schema must be rejected"),
            Err(error) => error,
        };
        let expected = format!("schema version {future_version} is newer");
        assert!(format!("{error:#}").contains(&expected));
        let read_only_error = match Storage::open_read_only(temp_file.path()) {
            Ok(_) => panic!("future schema must be rejected read-only"),
            Err(error) => error,
        };
        assert!(format!("{read_only_error:#}").contains(&expected));

        let connection = Connection::open_with_flags(
            temp_file.path(),
            OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
        )
        .unwrap();
        let v4_columns: i64 = connection
            .query_row(
                "SELECT COUNT(*) FROM pragma_table_info('conversations')
                 WHERE name = 'logical_session_id'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(v4_columns, 0);
    }

    #[test]
    fn v4_reader_rejects_database_with_redaction_fence() {
        let temp_file = NamedTempFile::new().unwrap();
        let connection = create_database_at_version(temp_file.path(), 5);
        let error = ensure_supported_schema_version_max(&connection, 4).unwrap_err();
        assert!(format!("{error:#}").contains("schema version 5 is newer"));
    }

    #[test]
    fn unknown_persisted_enum_values_return_errors() {
        let temp_file = NamedTempFile::new().unwrap();
        let mut storage = Storage::new(temp_file.path()).unwrap();
        let mut conversation = create_test_conversation();
        conversation.usage = vec![UsageRecord {
            api_calls: 1,
            total_tokens: 1,
            ..UsageRecord::default()
        }];
        let outcome = storage.upsert_conversation(&conversation).unwrap();

        storage
            .conn
            .execute(
                "UPDATE conversations SET agent = 'future_agent' WHERE id = ?",
                [outcome.conversation_id],
            )
            .unwrap();
        let agent_error = storage
            .get_conversation(outcome.conversation_id)
            .unwrap_err();
        assert!(format!("{agent_error:#}").contains("Unknown persisted agent"));
        storage
            .conn
            .execute(
                "UPDATE conversations SET agent = 'claude_code' WHERE id = ?",
                [outcome.conversation_id],
            )
            .unwrap();

        storage
            .conn
            .execute(
                "UPDATE messages SET role = 'future_role' WHERE conversation_id = ?",
                [outcome.conversation_id],
            )
            .unwrap();
        let role_error = storage.get_messages(outcome.conversation_id).unwrap_err();
        assert!(format!("{role_error:#}").contains("Unknown persisted message role"));
        storage
            .conn
            .execute(
                "UPDATE messages SET role = 'user' WHERE conversation_id = ?",
                [outcome.conversation_id],
            )
            .unwrap();

        storage
            .conn
            .execute(
                "UPDATE usage_events SET usage_grain = 'future_grain'
                 WHERE conversation_id = ?",
                [outcome.conversation_id],
            )
            .unwrap();
        let grain_error = storage.get_usage(outcome.conversation_id).unwrap_err();
        assert!(format!("{grain_error:#}").contains("Unknown persisted usage grain"));
        let dataset_error = storage.usage_dataset().unwrap_err();
        assert!(format!("{dataset_error:#}").contains("Unknown persisted usage grain"));
    }

    #[test]
    fn concurrent_openers_serialize_and_recheck_migrations() {
        let temp_file = NamedTempFile::new().unwrap();
        drop(create_database_at_version(temp_file.path(), 3));
        let path = temp_file.path().to_path_buf();
        let barrier = std::sync::Arc::new(std::sync::Barrier::new(2));
        let handles = (0..2)
            .map(|_| {
                let path = path.clone();
                let barrier = std::sync::Arc::clone(&barrier);
                std::thread::spawn(move || {
                    barrier.wait();
                    let storage = Storage::new(&path).unwrap();
                    let journal_mode: String = storage
                        .conn
                        .pragma_query_value(None, "journal_mode", |row| row.get(0))
                        .unwrap();
                    assert_eq!(journal_mode, "wal");
                    assert!(migrations_are_current(&storage.conn).unwrap());
                })
            })
            .collect::<Vec<_>>();
        for handle in handles {
            handle.join().unwrap();
        }

        let storage = Storage::new(&path).unwrap();
        let current_markers: i64 = storage
            .conn
            .query_row(
                "SELECT COUNT(*) FROM schema_migrations WHERE version = ?",
                [latest_supported_schema_version()],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(current_markers, 1);
    }

    #[test]
    fn oversized_usage_counters_saturate_at_sqlite_integer_limit() {
        let temp_file = NamedTempFile::new().unwrap();
        let mut storage = Storage::new(temp_file.path()).unwrap();
        let mut conv = create_test_conversation();
        conv.usage = vec![UsageRecord {
            api_calls: u64::MAX,
            input_tokens: u64::MAX,
            total_tokens: u64::MAX,
            ..UsageRecord::default()
        }];

        let outcome = storage.upsert_conversation(&conv).unwrap();
        let stored = storage.get_usage(outcome.conversation_id).unwrap();

        assert_eq!(stored[0].api_calls, i64::MAX as u64);
        assert_eq!(stored[0].input_tokens, i64::MAX as u64);
        assert_eq!(stored[0].total_tokens, i64::MAX as u64);
    }

    #[test]
    fn test_embedding_storage() {
        let temp_file = NamedTempFile::new().unwrap();
        let mut storage = Storage::new(temp_file.path()).unwrap();

        // Must insert a conversation first to satisfy FK constraint
        let conv = create_test_conversation();
        let outcome = storage.upsert_conversation(&conv).unwrap();

        let embedding: Vec<f32> = vec![0.1, 0.2, 0.3, 0.4, 0.5];
        storage
            .store_embedding(outcome.conversation_id, &embedding)
            .unwrap();

        let retrieved = storage.get_embedding(outcome.conversation_id).unwrap();
        assert!(retrieved.is_some());
        assert_eq!(retrieved.unwrap(), embedding);
    }

    #[test]
    fn changed_fingerprint_invalidates_embedding() {
        let temp_file = NamedTempFile::new().unwrap();
        let mut storage = Storage::new(temp_file.path()).unwrap();
        let mut conversation = create_test_conversation();
        let outcome = storage.upsert_conversation(&conversation).unwrap();
        storage
            .store_embedding(outcome.conversation_id, &[0.1, 0.2])
            .unwrap();

        conversation.source_fingerprint = "changed".to_string();
        storage.upsert_conversation(&conversation).unwrap();
        assert!(
            storage
                .get_embedding(outcome.conversation_id)
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn test_embedding_not_found() {
        let temp_file = NamedTempFile::new().unwrap();
        let storage = Storage::new(temp_file.path()).unwrap();

        let result = storage.get_embedding(999).unwrap();
        assert!(result.is_none());
    }

    #[test]
    fn test_embedding_overwrite() {
        let temp_file = NamedTempFile::new().unwrap();
        let mut storage = Storage::new(temp_file.path()).unwrap();

        let conv = create_test_conversation();
        let outcome = storage.upsert_conversation(&conv).unwrap();

        let emb1: Vec<f32> = vec![1.0, 2.0, 3.0];
        storage
            .store_embedding(outcome.conversation_id, &emb1)
            .unwrap();

        let emb2: Vec<f32> = vec![4.0, 5.0, 6.0];
        storage
            .store_embedding(outcome.conversation_id, &emb2)
            .unwrap();

        let retrieved = storage
            .get_embedding(outcome.conversation_id)
            .unwrap()
            .unwrap();
        assert_eq!(retrieved, emb2);
    }

    #[test]
    fn test_get_all_embeddings() {
        let temp_file = NamedTempFile::new().unwrap();
        let mut storage = Storage::new(temp_file.path()).unwrap();

        // Insert 2 conversations
        let mut conv1 = create_test_conversation();
        let o1 = storage.upsert_conversation(&conv1).unwrap();

        let mut conv2 = create_test_conversation();
        conv2.source_path = PathBuf::from("/test/session2.jsonl");
        conv2.source_fingerprint = "def456".to_string();
        let o2 = storage.upsert_conversation(&conv2).unwrap();

        storage
            .store_embedding(o1.conversation_id, &[1.0, 2.0])
            .unwrap();
        storage
            .store_embedding(o2.conversation_id, &[3.0, 4.0])
            .unwrap();

        let all = storage.get_all_embeddings().unwrap();
        assert_eq!(all.len(), 2);
    }

    #[test]
    fn test_needs_reindex_new_path() {
        let temp_file = NamedTempFile::new().unwrap();
        let storage = Storage::new(temp_file.path()).unwrap();

        // Non-existent path always needs reindex
        let needs = storage
            .needs_reindex(DEFAULT_HOST, Agent::ClaudeCode, "/new/path", "fp123")
            .unwrap();
        assert!(needs);
    }

    #[test]
    fn test_needs_reindex_same_fingerprint() {
        let temp_file = NamedTempFile::new().unwrap();
        let mut storage = Storage::new(temp_file.path()).unwrap();

        let conv = create_test_conversation();
        storage.upsert_conversation(&conv).unwrap();

        let needs = storage
            .needs_reindex(
                DEFAULT_HOST,
                conv.agent,
                &conv.source_key(),
                &conv.source_fingerprint,
            )
            .unwrap();
        assert!(!needs);
    }

    #[test]
    fn test_needs_reindex_changed_fingerprint() {
        let temp_file = NamedTempFile::new().unwrap();
        let mut storage = Storage::new(temp_file.path()).unwrap();

        let conv = create_test_conversation();
        storage.upsert_conversation(&conv).unwrap();

        let needs = storage
            .needs_reindex(
                DEFAULT_HOST,
                conv.agent,
                &conv.source_key(),
                "different_fingerprint",
            )
            .unwrap();
        assert!(needs);
    }

    #[test]
    fn test_upsert_changed_fingerprint() {
        let temp_file = NamedTempFile::new().unwrap();
        let mut storage = Storage::new(temp_file.path()).unwrap();

        let mut conv = create_test_conversation();
        let o1 = storage.upsert_conversation(&conv).unwrap();
        assert!(o1.inserted);
        assert!(o1.changed);

        // Change the fingerprint → should update
        conv.source_fingerprint = "new_fingerprint".to_string();
        conv.messages.push(Message {
            idx: 2,
            role: Role::User,
            content: "New message".into(),
            timestamp: Some(3000),
            model: None,
        });
        let o2 = storage.upsert_conversation(&conv).unwrap();
        assert!(!o2.inserted);
        assert!(o2.changed);
        assert_eq!(o1.conversation_id, o2.conversation_id); // Same row

        // Verify messages were replaced
        let retrieved = storage
            .get_conversation(o2.conversation_id)
            .unwrap()
            .unwrap();
        assert_eq!(retrieved.messages.len(), 3);
    }

    #[test]
    fn test_get_conversation_not_found() {
        let temp_file = NamedTempFile::new().unwrap();
        let storage = Storage::new(temp_file.path()).unwrap();

        let result = storage.get_conversation(999).unwrap();
        assert!(result.is_none());
    }

    #[test]
    fn test_get_conversation_fields() {
        let temp_file = NamedTempFile::new().unwrap();
        let mut storage = Storage::new(temp_file.path()).unwrap();

        let conv = create_test_conversation();
        let outcome = storage.upsert_conversation(&conv).unwrap();

        let retrieved = storage
            .get_conversation(outcome.conversation_id)
            .unwrap()
            .unwrap();
        assert_eq!(retrieved.agent, Agent::ClaudeCode);
        assert_eq!(retrieved.external_id, Some("test-123".to_string()));
        assert_eq!(retrieved.title, Some("Test Conversation".to_string()));
        assert_eq!(retrieved.workspace, Some(PathBuf::from("/test/workspace")));
        assert_eq!(retrieved.messages.len(), 2);
        assert_eq!(retrieved.messages[0].role, Role::User);
        assert_eq!(retrieved.messages[0].content, "Hello");
        assert_eq!(retrieved.messages[1].role, Role::Assistant);
        assert_eq!(retrieved.messages[1].content, "Hi there!");
        assert_eq!(retrieved.messages[1].model, Some("claude-3".to_string()));
    }

    #[test]
    fn test_get_all_conversations() {
        let temp_file = NamedTempFile::new().unwrap();
        let mut storage = Storage::new(temp_file.path()).unwrap();

        let mut conv1 = create_test_conversation();
        storage.upsert_conversation(&conv1).unwrap();

        let mut conv2 = create_test_conversation();
        conv2.source_path = PathBuf::from("/test/session2.jsonl");
        conv2.source_fingerprint = "def456".to_string();
        conv2.agent = Agent::Codex;
        storage.upsert_conversation(&conv2).unwrap();

        let rows = storage.get_all_conversations().unwrap();
        assert_eq!(rows.len(), 2);
    }

    #[test]
    fn delete_missing_sources_keeps_existing_files() {
        use std::fs;
        let tmp = tempfile::TempDir::new().unwrap();
        let db_file = NamedTempFile::new().unwrap();
        let mut storage = Storage::new(db_file.path()).unwrap();

        // Create 3 real files on disk
        let p1 = tmp.path().join("s1.jsonl");
        let p2 = tmp.path().join("s2.jsonl");
        let p3 = tmp.path().join("s3.jsonl");
        for p in [&p1, &p2, &p3] {
            fs::write(p, "x").unwrap();
        }

        for (i, p) in [&p1, &p2, &p3].iter().enumerate() {
            let mut conv = create_test_conversation();
            conv.source_path = (*p).clone();
            conv.source_fingerprint = format!("fp{}", i);
            conv.agent = Agent::PiAgent;
            storage.upsert_conversation(&conv).unwrap();
        }

        // Delete file #2 from disk
        fs::remove_file(&p2).unwrap();

        let mut detected = HashSet::new();
        detected.insert(Agent::PiAgent);

        let summary = storage.delete_missing_sources(&detected).unwrap();
        assert_eq!(summary.deleted_ids.len(), 1);
        assert_eq!(summary.deleted_paths, vec![p2]);
        assert!(summary.uncertain_paths.is_empty());

        let stats = storage.stats().unwrap();
        assert_eq!(stats.total_conversations, 2);
    }

    #[test]
    fn delete_missing_sources_ignores_undetected_agents() {
        let db_file = NamedTempFile::new().unwrap();
        let mut storage = Storage::new(db_file.path()).unwrap();

        // Two rows for two different agents, both pointing at paths that do not exist.
        let mut a = create_test_conversation();
        a.agent = Agent::PiAgent;
        a.source_path = PathBuf::from("/definitely/missing/pi.jsonl");
        a.source_fingerprint = "fp-pi".to_string();
        storage.upsert_conversation(&a).unwrap();

        let mut b = create_test_conversation();
        b.agent = Agent::OpenCode;
        b.source_path = PathBuf::from("/definitely/missing/oc.jsonl");
        b.source_fingerprint = "fp-oc".to_string();
        storage.upsert_conversation(&b).unwrap();

        // Only PiAgent is currently detected -> OpenCode row must survive.
        let mut detected = HashSet::new();
        detected.insert(Agent::PiAgent);

        let summary = storage.delete_missing_sources(&detected).unwrap();
        assert_eq!(summary.deleted_ids.len(), 1);

        let stats = storage.stats().unwrap();
        assert_eq!(stats.total_conversations, 1);
    }

    #[cfg(unix)]
    #[test]
    fn delete_missing_sources_keeps_rows_on_metadata_error() {
        use std::fs;
        use std::os::unix::fs::PermissionsExt;

        // Skip when running as root — root bypasses directory permissions.
        if std::env::var("USER").as_deref() == Ok("root") {
            return;
        }

        let tmp = tempfile::TempDir::new().unwrap();
        let locked_dir = tmp.path().join("locked");
        fs::create_dir(&locked_dir).unwrap();
        let hidden = locked_dir.join("s.jsonl");
        fs::write(&hidden, "x").unwrap();

        let db_file = NamedTempFile::new().unwrap();
        let mut storage = Storage::new(db_file.path()).unwrap();

        let mut conv = create_test_conversation();
        conv.source_path = hidden.clone();
        conv.agent = Agent::PiAgent;
        storage.upsert_conversation(&conv).unwrap();

        // Remove all permissions on the parent so try_exists() returns Err.
        fs::set_permissions(&locked_dir, fs::Permissions::from_mode(0o000)).unwrap();

        let mut detected = HashSet::new();
        detected.insert(Agent::PiAgent);

        let result = storage.delete_missing_sources(&detected);

        // Restore perms before any assertion so TempDir can clean up.
        let _ = fs::set_permissions(&locked_dir, fs::Permissions::from_mode(0o755));

        let summary = result.unwrap();
        assert!(
            summary.deleted_ids.is_empty(),
            "row must be preserved on metadata error"
        );
        assert_eq!(summary.uncertain_paths.len(), 1);
        assert_eq!(summary.uncertain_paths[0].0, 1);

        let stats = storage.stats().unwrap();
        assert_eq!(stats.total_conversations, 1);
    }

    #[test]
    fn test_stats_by_agent() {
        let temp_file = NamedTempFile::new().unwrap();
        let mut storage = Storage::new(temp_file.path()).unwrap();

        let mut conv1 = create_test_conversation();
        conv1.agent = Agent::ClaudeCode;
        storage.upsert_conversation(&conv1).unwrap();

        let mut conv2 = create_test_conversation();
        conv2.agent = Agent::Codex;
        conv2.source_path = PathBuf::from("/test/codex.jsonl");
        conv2.source_fingerprint = "codex_fp".to_string();
        storage.upsert_conversation(&conv2).unwrap();

        let stats = storage.stats().unwrap();
        assert_eq!(stats.total_conversations, 2);
        assert_eq!(stats.by_agent[&Agent::ClaudeCode].conversations, 1);
        assert_eq!(stats.by_agent[&Agent::Codex].conversations, 1);
    }

    #[test]
    fn test_meta_set_get() {
        let temp_file = NamedTempFile::new().unwrap();
        let storage = Storage::new(temp_file.path()).unwrap();

        storage.set_meta("last_scan_ts", "1234567890").unwrap();
        let val = storage.get_meta("last_scan_ts").unwrap();
        assert_eq!(val, Some("1234567890".to_string()));
    }

    #[test]
    fn test_meta_overwrite() {
        let temp_file = NamedTempFile::new().unwrap();
        let storage = Storage::new(temp_file.path()).unwrap();

        storage.set_meta("key", "value1").unwrap();
        storage.set_meta("key", "value2").unwrap();

        let val = storage.get_meta("key").unwrap();
        assert_eq!(val, Some("value2".to_string()));
    }

    #[test]
    fn test_meta_not_found() {
        let temp_file = NamedTempFile::new().unwrap();
        let storage = Storage::new(temp_file.path()).unwrap();

        let val = storage.get_meta("nonexistent").unwrap();
        assert!(val.is_none());
    }

    #[test]
    fn test_load_fingerprint_map() {
        let temp_file = NamedTempFile::new().unwrap();
        let mut storage = Storage::new(temp_file.path()).unwrap();

        let mut conv1 = create_test_conversation();
        conv1.agent = Agent::ClaudeCode;
        storage.upsert_conversation(&conv1).unwrap();

        let mut conv2 = create_test_conversation();
        conv2.agent = Agent::Codex;
        conv2.source_path = PathBuf::from("/test/codex.jsonl");
        conv2.source_fingerprint = "codex_fp".to_string();
        storage.upsert_conversation(&conv2).unwrap();

        // Only get ClaudeCode fingerprints
        let map = storage.load_fingerprint_map(Agent::ClaudeCode).unwrap();
        assert_eq!(map.len(), 1);
        assert!(map.contains_key(&PathBuf::from("/test/session.jsonl")));

        let codex_map = storage.load_fingerprint_map(Agent::Codex).unwrap();
        assert_eq!(codex_map.len(), 1);

        let empty_map = storage.load_fingerprint_map(Agent::PiAgent).unwrap();
        assert!(empty_map.is_empty());
    }

    #[test]
    fn test_multiple_conversations() {
        let temp_file = NamedTempFile::new().unwrap();
        let mut storage = Storage::new(temp_file.path()).unwrap();

        for i in 0..10 {
            let mut conv = create_test_conversation();
            conv.source_path = PathBuf::from(format!("/test/session_{}.jsonl", i));
            conv.source_fingerprint = format!("fp_{}", i);
            storage.upsert_conversation(&conv).unwrap();
        }

        let stats = storage.stats().unwrap();
        assert_eq!(stats.total_conversations, 10);
        assert_eq!(stats.total_messages, 20); // 2 messages each
    }

    #[test]
    fn test_migration_idempotent() {
        let temp_file = NamedTempFile::new().unwrap();

        // Open twice - migrations should be idempotent
        {
            let _storage = Storage::new(temp_file.path()).unwrap();
        }
        {
            let storage = Storage::new(temp_file.path()).unwrap();
            let stats = storage.stats().unwrap();
            assert_eq!(stats.total_conversations, 0);
        }
    }

    fn seed_v6_database(path: &Path) {
        let connection = create_database_at_version(path, 6);
        connection
            .execute_batch(
                "INSERT INTO conversations
                    (id, agent, external_id, title, workspace, source_path, started_at,
                     indexed_at, source_mtime_max, source_fingerprint, logical_session_id)
                 VALUES
                    (1, 's2code', 'thread-1', 'Owner', '/repo', '/s2/thread-1.jsonl', 10,
                     1, 1, 'fp-owner', 'thread-1'),
                    (2, 'opencode', 'ses_1', 'Provider', '/repo', '/oc/ses_1', 20,
                     1, 1, 'fp-provider', 'ses_1'),
                    (3, 'codex', 'gone', 'Gone', NULL, '/codex/gone.jsonl', 30,
                     1, 1, 'fp-gone', 'gone'),
                    (5, 'codex', 'kept', 'Kept', NULL, '/codex/kept.jsonl', 40,
                     1, 1, 'fp-kept', 'kept'),
                    (6, 'codex', 'deleted', 'Deleted', NULL, '/codex/deleted.jsonl', 50,
                     1, 1, 'fp-deleted', 'deleted');
                 DELETE FROM conversations WHERE id IN (3, 6);
                 INSERT INTO messages (conversation_id, idx, role, content, content_hash)
                 VALUES (1, 0, 'user', 'Password: [REDACTED]', 'h1'),
                        (2, 0, 'assistant', 'provider body', 'h2'),
                        (5, 0, 'user', 'kept body', 'h5');
                 INSERT INTO usage_events (conversation_id, idx, provider, model, total_tokens)
                 VALUES (2, 0, 'openai', 'gpt-5', 42);
                 INSERT INTO embeddings (conversation_id, embedding) VALUES (5, x'0000803f');
                 INSERT INTO conversation_links (conversation_id, link_kind, agent, external_id)
                 VALUES (1, 's2code_provider', 'opencode', 'ses_1');
                 INSERT INTO meta (key, value) VALUES
                    ('redaction_migration_state', '{\"version\":1}'),
                    ('last_scan_ts', '1234'),
                    ('connector_parser_revision_codex', 'codex-r3'),
                    ('connector_redactor_fingerprint_codex', 'redactor-a'),
                    ('connector_root_fingerprint_codex', 'v1:roots'),
                    ('connector_root_fingerprint_pi_agent', '__incomplete__'),
                    ('stale_cleanup', 'off');",
            )
            .unwrap();
    }

    fn count(conn: &Connection, sql: &str) -> i64 {
        conn.query_row(sql, [], |row| row.get(0)).unwrap()
    }

    #[test]
    fn migration_007_rebuilds_conversations_and_keeps_every_child_row() {
        let temp_file = NamedTempFile::new().unwrap();
        seed_v6_database(temp_file.path());

        // A pre-v7 read-only open treats every row as the local host.
        let legacy = Storage::open_read_only(temp_file.path()).unwrap().unwrap();
        assert!(!legacy.has_host_columns);
        assert_eq!(legacy.get_conversation(2).unwrap().unwrap().host, "local");
        assert!(
            !legacy
                .needs_reindex("local", Agent::OpenCode, "/oc/ses_1", "fp-provider")
                .unwrap()
        );
        assert!(
            legacy
                .has_source_key("local", Agent::OpenCode, "/oc/ses_1")
                .unwrap()
        );
        assert!(
            !legacy
                .has_source_key("shuvbot", Agent::OpenCode, "/oc/ses_1")
                .unwrap()
        );
        assert!(legacy.source_digests(2).unwrap().is_empty());
        let owners = legacy.linked_search_owners(&[2]).unwrap();
        assert_eq!(
            (owners[&2].conversation_id, owners[&2].host.as_str()),
            (1, "local")
        );
        let usage = legacy.usage_dataset_for_hosts(&["local".into()]).unwrap();
        assert_eq!(
            (usage.events.len(), usage.events[0].host.as_str()),
            (1, "local")
        );
        assert!(
            legacy
                .usage_dataset_for_hosts(&["shuvbot".into()])
                .unwrap()
                .events
                .is_empty()
        );
        assert_eq!(
            legacy
                .conversation_ids_by_source(Some("local"), &["/oc/ses_1".into()])
                .unwrap(),
            [(2, "local".to_string())]
        );
        drop(legacy);

        let storage = Storage::new(temp_file.path()).unwrap();
        let conn = &storage.conn;
        assert!(migrations_are_current(conn).unwrap());
        assert!(table_has_column(conn, "conversations", "host").unwrap());

        let rows = storage.get_all_conversations().unwrap();
        assert_eq!(
            rows.iter()
                .map(|row| (
                    row.id,
                    row.host.as_str(),
                    row.source_path.as_str(),
                    row.logical_source_key.as_str()
                ))
                .collect::<Vec<_>>(),
            [
                (1, "local", "/s2/thread-1.jsonl", "/s2/thread-1.jsonl"),
                (2, "local", "/oc/ses_1", "/oc/ses_1"),
                (5, "local", "/codex/kept.jsonl", "/codex/kept.jsonl"),
            ]
        );
        let owner = storage.get_conversation(1).unwrap().unwrap();
        assert_eq!(owner.messages[0].content, "Password: [REDACTED]");
        assert_eq!(owner.links, [provider_link("ses_1")]);
        assert_eq!(owner.logical_source_key, None);
        assert_eq!(storage.get_usage(2).unwrap()[0].total_tokens, 42);
        assert_eq!(storage.get_embedding(5).unwrap(), Some(vec![1.0]));
        assert_eq!(count(conn, "SELECT COUNT(*) FROM messages"), 3);
        assert_eq!(
            storage
                .get_meta(REDACTION_MIGRATION_STATE_KEY)
                .unwrap()
                .as_deref(),
            Some("{\"version\":1}")
        );

        // The AUTOINCREMENT high-water mark survives the rebuild.
        assert_eq!(
            count(
                conn,
                "SELECT seq FROM sqlite_sequence WHERE name = 'conversations'"
            ),
            6
        );
        assert_eq!(
            count(
                conn,
                "SELECT COUNT(*) FROM sqlite_sequence WHERE name LIKE 'conversations%'"
            ),
            1
        );

        // Child foreign keys still name `conversations`, and are enforced again.
        assert_eq!(
            count(conn, "SELECT COUNT(*) FROM pragma_foreign_key_check"),
            0
        );
        assert_eq!(count(conn, "PRAGMA foreign_keys"), 1);
        assert_eq!(count(conn, "PRAGMA legacy_alter_table"), 0);
        for child in [
            "messages",
            "usage_events",
            "embeddings",
            "conversation_links",
            "conversation_source_digests",
        ] {
            let parent: String = conn
                .query_row(
                    "SELECT \"table\" FROM pragma_foreign_key_list(?)",
                    [child],
                    |row| row.get(0),
                )
                .unwrap();
            assert_eq!(parent, "conversations", "{child}");
        }
        for index in [
            "idx_conv_agent",
            "idx_conv_agent_external_id",
            "idx_conv_logical_session",
            "idx_conv_host",
            "idx_conv_host_agent",
            "idx_conv_host_source_path",
            "idx_conv_host_agent_external_id",
            "idx_conv_host_logical_session",
            "idx_conv_digests_lookup",
        ] {
            let exists: bool = conn
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type = 'index' AND name = ?)",
                    [index],
                    |row| row.get(0),
                )
                .unwrap();
            assert!(exists, "{index}");
        }

        type ScanStateRow = (
            String,
            String,
            Option<String>,
            Option<String>,
            Option<i64>,
            bool,
        );
        let scan_state: Vec<ScanStateRow> = conn
            .prepare(
                "SELECT host, agent, parser_revision, root_fingerprint, last_scan_ts, complete
                 FROM host_scan_state ORDER BY agent",
            )
            .unwrap()
            .query_map([], |row| {
                Ok((
                    row.get(0)?,
                    row.get(1)?,
                    row.get(2)?,
                    row.get(3)?,
                    row.get(4)?,
                    row.get(5)?,
                ))
            })
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        assert_eq!(
            scan_state,
            [
                (
                    "local".to_string(),
                    "codex".to_string(),
                    Some("codex-r3".to_string()),
                    Some("v1:roots".to_string()),
                    Some(1234),
                    true
                ),
                (
                    "local".to_string(),
                    "pi_agent".to_string(),
                    None,
                    Some("__incomplete__".to_string()),
                    Some(1234),
                    false
                ),
            ]
        );
        assert_eq!(count(conn, "SELECT COUNT(*) FROM receipt_cursors"), 0);
        assert_eq!(storage.default_host().unwrap(), "local");
        assert!(!storage.archive_mode_enabled().unwrap());

        // Cascades still reach every child of a rebuilt row.
        drop(storage);
        let mut storage = Storage::new(temp_file.path()).unwrap();
        storage
            .delete_missing_sources_with(DEFAULT_HOST, &HashSet::from([Agent::OpenCode]), |_, _| {
                Ok(false)
            })
            .unwrap();
        assert_eq!(count(&storage.conn, "SELECT COUNT(*) FROM usage_events"), 0);
        assert_eq!(count(&storage.conn, "SELECT COUNT(*) FROM messages"), 2);

        let mut next = create_test_conversation();
        next.source_path = "/test/after-migration.jsonl".into();
        assert_eq!(
            storage.upsert_conversation(&next).unwrap().conversation_id,
            7
        );
    }

    #[test]
    fn migration_007_rolls_back_when_foreign_key_check_fails() {
        let temp_file = NamedTempFile::new().unwrap();
        seed_v6_database(temp_file.path());
        let connection = Connection::open(temp_file.path()).unwrap();
        connection
            .execute_batch(
                "PRAGMA foreign_keys = OFF;
                 INSERT INTO messages (conversation_id, idx, role, content, content_hash)
                 VALUES (99, 0, 'user', 'orphan', 'h');",
            )
            .unwrap();
        drop(connection);

        let error = match Storage::new(temp_file.path()) {
            Ok(_) => panic!("an orphaned child row must block the rebuild"),
            Err(error) => format!("{error:#}"),
        };
        assert!(error.contains("foreign key violations"), "{error}");
        assert!(error.contains("messages"), "{error}");

        let connection = Connection::open(temp_file.path()).unwrap();
        assert_eq!(
            count(&connection, "SELECT MAX(version) FROM schema_migrations"),
            6
        );
        assert!(!table_has_column(&connection, "conversations", "host").unwrap());
        assert_eq!(count(&connection, "SELECT COUNT(*) FROM conversations"), 3);
        let leftovers: i64 = count(
            &connection,
            "SELECT COUNT(*) FROM sqlite_master
             WHERE name IN ('conversations_v7', 'host_scan_state', 'receipt_cursors')",
        );
        assert_eq!(leftovers, 0);
    }

    #[test]
    fn table_rebuild_guard_restores_pragmas_on_error() {
        let temp_file = NamedTempFile::new().unwrap();
        let storage = Storage::new(temp_file.path()).unwrap();
        let result = (|| -> Result<()> {
            let _guard = TableRebuildGuard::acquire(&storage.conn)?;
            assert_eq!(count(&storage.conn, "PRAGMA foreign_keys"), 0);
            assert_eq!(count(&storage.conn, "PRAGMA legacy_alter_table"), 1);
            anyhow::bail!("interrupted")
        })();
        assert!(result.is_err());
        assert_eq!(count(&storage.conn, "PRAGMA foreign_keys"), 1);
        assert_eq!(count(&storage.conn, "PRAGMA legacy_alter_table"), 0);
    }

    #[test]
    fn concurrent_v6_openers_rebuild_once_and_keep_ids() {
        let temp_file = NamedTempFile::new().unwrap();
        seed_v6_database(temp_file.path());
        let path = temp_file.path().to_path_buf();
        let barrier = std::sync::Arc::new(std::sync::Barrier::new(3));
        let handles = (0..3)
            .map(|_| {
                let path = path.clone();
                let barrier = std::sync::Arc::clone(&barrier);
                std::thread::spawn(move || {
                    barrier.wait();
                    let storage = Storage::new(&path).unwrap();
                    assert!(migrations_are_current(&storage.conn).unwrap());
                    assert_eq!(count(&storage.conn, "PRAGMA foreign_keys"), 1);
                    assert_eq!(count(&storage.conn, "PRAGMA legacy_alter_table"), 0);
                    storage
                        .get_all_conversations()
                        .unwrap()
                        .into_iter()
                        .map(|row| row.id)
                        .collect::<Vec<_>>()
                })
            })
            .collect::<Vec<_>>();
        for handle in handles {
            assert_eq!(handle.join().unwrap(), [1, 2, 5]);
        }
        let storage = Storage::new(&path).unwrap();
        assert_eq!(
            count(
                &storage.conn,
                "SELECT COUNT(*) FROM schema_migrations WHERE version = 7"
            ),
            1
        );
        assert_eq!(
            count(
                &storage.conn,
                "SELECT COUNT(*) FROM pragma_foreign_key_check"
            ),
            0
        );
    }

    fn hosted(host: &str, path: &str) -> Conversation {
        let mut conv = create_test_conversation();
        conv.host = host.to_string();
        conv.source_path = PathBuf::from(path);
        conv.source_files[0].path = conv.source_path.clone();
        conv
    }

    #[test]
    fn the_same_source_key_on_two_hosts_is_two_conversations() {
        let temp_file = NamedTempFile::new().unwrap();
        let mut storage = Storage::new(temp_file.path()).unwrap();
        let path = "/home/shuv/.claude/projects/-repo/s1.jsonl";
        let dev = storage
            .upsert_conversation(&hosted("shuvdev", path))
            .unwrap();
        let bot = storage
            .upsert_conversation(&hosted("shuvbot", path))
            .unwrap();
        assert!(dev.inserted && bot.inserted);
        assert_ne!(dev.conversation_id, bot.conversation_id);
        assert!(
            !storage
                .upsert_conversation(&hosted("shuvbot", path))
                .unwrap()
                .changed
        );

        assert!(
            !storage
                .needs_reindex("shuvdev", Agent::ClaudeCode, path, "abc123")
                .unwrap()
        );
        assert!(
            storage
                .needs_reindex("shuvmbp", Agent::ClaudeCode, path, "abc123")
                .unwrap()
        );
        assert!(
            storage
                .has_source_key_at("shuvbot", Agent::ClaudeCode, path, bot.conversation_id)
                .unwrap()
        );
        assert!(
            !storage
                .has_source_key_at("shuvbot", Agent::ClaudeCode, path, dev.conversation_id)
                .unwrap()
        );

        let mut changed = hosted("shuvbot", path);
        changed.source_fingerprint = "bot-v2".into();
        changed.messages[0].content = "bot only".into();
        let outcome = storage.upsert_conversation(&changed).unwrap();
        assert_eq!(outcome.conversation_id, bot.conversation_id);
        assert_eq!(
            storage
                .get_conversation(dev.conversation_id)
                .unwrap()
                .unwrap()
                .messages[0]
                .content,
            "Hello"
        );

        let found = storage
            .get_conversation_by_host_and_source("shuvbot", &[path.to_string()])
            .unwrap()
            .unwrap();
        assert_eq!(
            (found.host.as_str(), found.messages[0].content.as_str()),
            ("shuvbot", "bot only")
        );
        assert!(
            storage
                .get_conversation_by_host_and_source("shuvmbp", &[path.to_string()])
                .unwrap()
                .is_none()
        );
        let everywhere = storage
            .conversation_ids_by_source(None, &[path.to_string()])
            .unwrap();
        assert_eq!(
            everywhere,
            [
                (dev.conversation_id, "shuvdev".to_string()),
                (bot.conversation_id, "shuvbot".to_string())
            ]
        );

        let stats = storage.stats_scoped(None, Some("shuvbot")).unwrap();
        assert_eq!((stats.total_conversations, stats.total_messages), (1, 2));
        let all = storage.stats().unwrap();
        assert_eq!(all.by_host["shuvdev"].conversations, 1);
        assert_eq!(all.by_host["shuvbot"].messages, 2);
        assert_eq!(
            storage
                .scoped_conversation_ids(None, Some("shuvdev"))
                .unwrap(),
            HashSet::from([dev.conversation_id])
        );
    }

    #[test]
    fn logical_source_key_identifies_a_row_across_source_paths() {
        let temp_file = NamedTempFile::new().unwrap();
        let mut storage = Storage::new(temp_file.path()).unwrap();
        let mut conv = hosted("shuvbot", "/archive/view/shuvbot/a/s1.jsonl");
        conv.logical_source_key = Some("home/.claude/projects/-repo/s1.jsonl".into());
        let first = storage.upsert_conversation(&conv).unwrap();

        conv.source_path = "/archive/view-v2/shuvbot/a/s1.jsonl".into();
        let moved = storage.upsert_conversation(&conv).unwrap();
        assert_eq!(moved.conversation_id, first.conversation_id);
        assert!(moved.changed && !moved.inserted);
        let stored = storage
            .get_conversation(first.conversation_id)
            .unwrap()
            .unwrap();
        assert_eq!(stored.source_path, conv.source_path);
        assert_eq!(stored.logical_source_key, conv.logical_source_key);
        for source in [
            "home/.claude/projects/-repo/s1.jsonl",
            "/archive/view-v2/shuvbot/a/s1.jsonl",
        ] {
            assert_eq!(
                storage
                    .get_conversation_by_host_and_source("shuvbot", &[source.to_string()])
                    .unwrap()
                    .map(|conv| conv.host),
                Some("shuvbot".to_string()),
                "{source}"
            );
        }
    }

    #[test]
    fn invalid_hosts_are_rejected_before_writing() {
        let temp_file = NamedTempFile::new().unwrap();
        let mut storage = Storage::new(temp_file.path()).unwrap();
        for host in ["", "two words", "../etc", "-flag", &"x".repeat(65)] {
            assert!(
                storage
                    .upsert_conversation(&hosted(host, "/x.jsonl"))
                    .is_err(),
                "{host:?}"
            );
            assert!(storage.set_default_host(host).is_err(), "{host:?}");
        }
        assert_eq!(storage.stats().unwrap().total_conversations, 0);
        assert_eq!(storage.default_host().unwrap(), "local");
    }

    fn digest(path: &str, byte: char) -> SourceDigest {
        SourceDigest {
            logical_path: path.to_string(),
            sha256: byte.to_string().repeat(64),
        }
    }

    #[test]
    fn source_digests_replace_atomically_and_cascade() {
        let temp_file = NamedTempFile::new().unwrap();
        let mut storage = Storage::new(temp_file.path()).unwrap();
        let mut conv = hosted("shuvdev", "/view/shuvdev/s1.jsonl");
        conv.source_digests = vec![digest("s1.jsonl", 'a'), digest("s1/sub.jsonl", 'b')];
        let id = storage.upsert_conversation(&conv).unwrap().conversation_id;
        assert!(
            storage
                .has_indexed_digest("shuvdev", "s1.jsonl", &"a".repeat(64))
                .unwrap()
        );
        assert!(
            !storage
                .has_indexed_digest("shuvbot", "s1.jsonl", &"a".repeat(64))
                .unwrap()
        );
        assert_eq!(
            storage
                .get_conversation(id)
                .unwrap()
                .unwrap()
                .source_digests,
            [digest("s1.jsonl", 'a'), digest("s1/sub.jsonl", 'b')]
        );

        // Same fingerprint, new digests: the stored set is replaced, not merged.
        conv.source_digests = vec![digest("s1.jsonl", 'c')];
        assert!(!storage.upsert_conversation(&conv).unwrap().changed);
        assert_eq!(
            storage.source_digests(id).unwrap(),
            [digest("s1.jsonl", 'c')]
        );
        assert!(
            !storage
                .has_indexed_digest("shuvdev", "s1.jsonl", &"a".repeat(64))
                .unwrap()
        );

        // A rejected batch leaves the previous digests and content in place.
        for bad in [
            vec![digest("s1.jsonl", 'd'), digest("s1.jsonl", 'e')],
            vec![digest("s1.jsonl", 'G')],
            vec![SourceDigest {
                logical_path: String::new(),
                sha256: "f".repeat(64),
            }],
        ] {
            conv.source_digests = bad;
            conv.source_fingerprint = "rejected".into();
            assert!(storage.upsert_conversation(&conv).is_err());
            assert_eq!(
                storage.source_digests(id).unwrap(),
                [digest("s1.jsonl", 'c')]
            );
            assert_eq!(
                storage
                    .get_conversation(id)
                    .unwrap()
                    .unwrap()
                    .source_fingerprint,
                "abc123"
            );
        }

        // A re-parse without digests no longer vouches for the old bytes.
        conv.source_digests.clear();
        conv.source_fingerprint = "reparsed".into();
        assert!(storage.upsert_conversation(&conv).unwrap().changed);
        assert!(storage.source_digests(id).unwrap().is_empty());

        conv.source_digests = vec![digest("s1.jsonl", 'a')];
        storage.upsert_conversation(&conv).unwrap();
        storage
            .delete_missing_sources_with("shuvdev", &HashSet::from([conv.agent]), |_, _| Ok(false))
            .unwrap();
        assert_eq!(
            count(
                &storage.conn,
                "SELECT COUNT(*) FROM conversation_source_digests"
            ),
            0
        );
    }

    #[test]
    fn stale_cleanup_only_inspects_the_scanned_host() {
        let temp_file = NamedTempFile::new().unwrap();
        let mut storage = Storage::new(temp_file.path()).unwrap();
        let local = storage
            .upsert_conversation(&hosted("local", "/missing/local.jsonl"))
            .unwrap();
        let remote = storage
            .upsert_conversation(&hosted("shuvbot", "/missing/remote.jsonl"))
            .unwrap();
        let summary = storage
            .delete_missing_sources_with("local", &HashSet::from([Agent::ClaudeCode]), |_, _| {
                Ok(false)
            })
            .unwrap();
        assert_eq!(summary.deleted_ids, [local.conversation_id]);
        assert!(
            storage
                .get_conversation(remote.conversation_id)
                .unwrap()
                .is_some()
        );

        // A moved-session key never matches a live row on another host.
        let mut moved = hosted("shuvbot", "/missing/old/rollout.jsonl");
        moved.agent = Agent::Codex;
        moved.external_id = Some("moved".into());
        let old = storage.upsert_conversation(&moved).unwrap().conversation_id;
        moved.host = "shuvdev".into();
        moved.source_path = "/live/rollout.jsonl".into();
        storage.upsert_conversation(&moved).unwrap();
        let exists = |_: Agent, path: &Path| Ok(path.starts_with("/live"));
        let codex = HashSet::from([Agent::Codex]);
        let (moved_rows, _) = storage
            .classify_moved_sources("shuvbot", &codex, exists)
            .unwrap();
        assert!(moved_rows.is_empty());
        let (moved_rows, _) = storage
            .classify_moved_sources("shuvdev", &codex, exists)
            .unwrap();
        assert!(moved_rows.is_empty());
        assert!(storage.get_conversation(old).unwrap().is_some());
    }

    #[test]
    fn changing_the_default_host_relabels_its_rows() {
        let temp_file = NamedTempFile::new().unwrap();
        let mut storage = Storage::new(temp_file.path()).unwrap();
        let mut local = hosted("local", "/s1.jsonl");
        local.source_digests = vec![digest("s1.jsonl", 'a')];
        let local_id = storage.upsert_conversation(&local).unwrap().conversation_id;
        storage
            .upsert_conversation(&hosted("shuvbot", "/s1.jsonl"))
            .unwrap();

        assert_eq!(storage.set_default_host("shuvdev").unwrap(), 1);
        assert_eq!(storage.default_host().unwrap(), "shuvdev");
        assert_eq!(
            storage.get_conversation(local_id).unwrap().unwrap().host,
            "shuvdev"
        );
        assert!(
            storage
                .has_indexed_digest("shuvdev", "s1.jsonl", &"a".repeat(64))
                .unwrap()
        );
        assert_eq!(storage.set_default_host("shuvdev").unwrap(), 0);

        // Relabelling onto a host that already indexes the same source fails
        // without changing anything.
        let error = storage.set_default_host("shuvbot").unwrap_err();
        assert!(format!("{error:#}").contains("both hosts index the same source"));
        assert_eq!(storage.default_host().unwrap(), "shuvdev");
        assert_eq!(
            storage.get_conversation(local_id).unwrap().unwrap().host,
            "shuvdev"
        );
    }

    fn query_plan(storage: &Storage, sql: &str, params: &[&str]) -> Vec<String> {
        storage
            .conn
            .prepare(&format!("EXPLAIN QUERY PLAN {sql}"))
            .unwrap()
            .query_map(rusqlite::params_from_iter(params), |row| row.get(3))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap()
    }

    #[test]
    fn host_scoped_upsert_lookup_uses_an_index() {
        let temp_file = NamedTempFile::new().unwrap();
        let storage = Storage::new(temp_file.path()).unwrap();
        let plan = query_plan(&storage, SOURCE_KEY_LOOKUP_SQL, &["local", "codex", "/x"]);
        assert!(
            plan.iter()
                .any(|step| step.starts_with("SEARCH conversations USING")
                    && step.contains("host=? AND agent=? AND logical_source_key=?")),
            "{plan:?}"
        );
        let plan = query_plan(&storage, S2CODE_THREAD_LOOKUP_SQL, &["local", "thread-1"]);
        assert!(
            plan.iter().any(|step| step.contains(
                "idx_conv_host_agent_external_id (host=? AND agent=? AND external_id=?)"
            )),
            "{plan:?}"
        );
    }

    #[test]
    fn host_scoped_source_resolution_seeks_both_indexes() {
        let temp_file = NamedTempFile::new().unwrap();
        let mut storage = Storage::new(temp_file.path()).unwrap();
        let mut keyed = hosted("shuvbot", "/view/a.jsonl");
        keyed.logical_source_key = Some("home/a.jsonl".into());
        let keyed = storage.upsert_conversation(&keyed).unwrap().conversation_id;
        // The keyed row matches both by key and by path; it is listed once.
        let mut other = hosted("shuvbot", "/view/b.jsonl");
        other.agent = Agent::Codex;
        let other = storage.upsert_conversation(&other).unwrap().conversation_id;
        assert_eq!(
            storage
                .conversation_ids_by_source(
                    Some("shuvbot"),
                    &[
                        "/view/b.jsonl".into(),
                        "home/a.jsonl".into(),
                        "/view/a.jsonl".into()
                    ],
                )
                .unwrap(),
            [
                (keyed, "shuvbot".to_string()),
                (other, "shuvbot".to_string())
            ]
        );

        let plan = query_plan(
            &storage,
            "SELECT id, host, 0 AS rank FROM conversations
             WHERE host = ?1 AND logical_source_key IN (SELECT value FROM json_each(?2))
             UNION ALL
             SELECT id, host, 1 AS rank FROM conversations
             WHERE host = ?1 AND source_path IN (SELECT value FROM json_each(?2))
             ORDER BY rank, id",
            &["shuvbot", "[\"/x\"]"],
        );
        assert!(
            plan.iter()
                .all(|step| !step.starts_with("SCAN conversations")),
            "{plan:?}"
        );
        assert!(
            plan.iter()
                .any(|step| step.contains("idx_conv_host_source_key")),
            "{plan:?}"
        );
        assert!(
            plan.iter()
                .any(|step| step.contains("idx_conv_host_source_path")),
            "{plan:?}"
        );
    }

    #[test]
    fn agents_sharing_a_source_key_stay_separate_across_a_relabel() {
        let temp_file = NamedTempFile::new().unwrap();
        let mut storage = Storage::new(temp_file.path()).unwrap();
        let path = "/shared/session.jsonl";
        let mut claude = hosted("local", path);
        let mut codex = hosted("local", path);
        codex.agent = Agent::Codex;
        codex.source_fingerprint = "codex-v1".into();
        let claude_id = storage
            .upsert_conversation(&claude)
            .unwrap()
            .conversation_id;
        let codex_id = storage.upsert_conversation(&codex).unwrap().conversation_id;
        assert_ne!(claude_id, codex_id);
        assert!(
            !storage
                .needs_reindex("local", Agent::Codex, path, "codex-v1")
                .unwrap()
        );
        assert!(
            storage
                .needs_reindex("local", Agent::ClaudeCode, path, "codex-v1")
                .unwrap()
        );
        assert!(
            !storage
                .has_source_key("local", Agent::OpenCode, path)
                .unwrap()
        );

        assert_eq!(storage.set_default_host("shuvdev").unwrap(), 2);
        claude.host = "shuvdev".into();
        codex.host = "shuvdev".into();
        codex.source_fingerprint = "codex-v2".into();
        codex.messages[0].content = "codex only".into();
        let outcome = storage.upsert_conversation(&codex).unwrap();
        assert_eq!((outcome.conversation_id, outcome.changed), (codex_id, true));
        assert!(!storage.upsert_conversation(&claude).unwrap().changed);
        assert!(
            storage
                .has_source_key_at("shuvdev", Agent::ClaudeCode, path, claude_id)
                .unwrap()
        );
        assert!(
            !storage
                .has_source_key_at("shuvdev", Agent::Codex, path, claude_id)
                .unwrap()
        );
        assert_eq!(
            storage
                .get_conversation(claude_id)
                .unwrap()
                .unwrap()
                .messages[0]
                .content,
            "Hello"
        );
        assert_eq!(storage.stats().unwrap().total_conversations, 2);
    }

    #[test]
    fn a_failed_config_update_changes_nothing() {
        use crate::indexer::STALE_CLEANUP_KEY;

        let temp_file = NamedTempFile::new().unwrap();
        let mut storage = Storage::new(temp_file.path()).unwrap();
        storage
            .upsert_conversation(&hosted("local", "/s1.jsonl"))
            .unwrap();
        storage
            .upsert_conversation(&hosted("shuvbot", "/s1.jsonl"))
            .unwrap();
        storage.set_meta(STALE_CLEANUP_KEY, "on").unwrap();
        storage.set_meta(TANTIVY_DOC_VERSION_KEY, "3").unwrap();

        let error = storage
            .apply_config(&ConfigUpdate {
                archive_mode: Some(true),
                default_host: Some("shuvbot"),
                ..Default::default()
            })
            .unwrap_err();
        assert!(format!("{error:#}").contains("both hosts index the same source"));
        assert!(!storage.archive_mode_enabled().unwrap());
        assert_eq!(
            storage.get_meta(STALE_CLEANUP_KEY).unwrap().as_deref(),
            Some("on")
        );
        assert_eq!(storage.default_host().unwrap(), "local");
        assert_eq!(
            storage
                .get_meta(TANTIVY_DOC_VERSION_KEY)
                .unwrap()
                .as_deref(),
            Some("3")
        );

        let outcome = storage
            .apply_config(&ConfigUpdate {
                archive_mode: Some(true),
                default_host: Some("shuvdev"),
                ..Default::default()
            })
            .unwrap();
        assert_eq!(
            outcome,
            ConfigOutcome {
                stale_cleanup_forced_off: true,
                previous_host: "local".into(),
                relabelled: 1,
            }
        );
        assert_eq!(
            storage.get_meta(STALE_CLEANUP_KEY).unwrap().as_deref(),
            Some("off")
        );
        assert_eq!(storage.get_meta(TANTIVY_DOC_VERSION_KEY).unwrap(), None);
        assert!(
            storage
                .apply_config(&ConfigUpdate {
                    stale_cleanup: Some(true),
                    ..Default::default()
                })
                .is_err()
        );
    }

    #[test]
    fn additive_tables_upgrade_without_schema_version_bump() {
        let temp_file = NamedTempFile::new().unwrap();
        drop(Storage::new(temp_file.path()).unwrap());
        let legacy = Connection::open(temp_file.path()).unwrap();
        legacy
            .execute_batch(
                "DROP TABLE verified_receipt_digests;
                 CREATE TABLE verified_receipt_digests (
                     host TEXT NOT NULL,
                     logical_path TEXT NOT NULL,
                     dev INTEGER NOT NULL,
                     ino INTEGER NOT NULL,
                     size INTEGER NOT NULL,
                     mtime_sec INTEGER NOT NULL,
                     mtime_nsec INTEGER NOT NULL,
                     sha256 TEXT NOT NULL,
                     PRIMARY KEY (host, logical_path)
                 );
                 INSERT INTO verified_receipt_digests VALUES
                     ('h', 'home/a', 1, 2, 3, 4, 5, 'aa');",
            )
            .unwrap();
        drop(legacy);

        let storage = Storage::new(temp_file.path()).unwrap();
        assert_eq!(
            count(&storage.conn, "SELECT MAX(version) FROM schema_migrations"),
            7
        );
        for column in ["ctime_sec", "ctime_nsec"] {
            assert!(table_has_column(&storage.conn, "verified_receipt_digests", column).unwrap());
        }
        assert_eq!(
            count(
                &storage.conn,
                "SELECT COUNT(*) FROM verified_receipt_digests"
            ),
            0
        );
        assert!(table_has_column(&storage.conn, "opencode_store_sessions", "store_path").unwrap());
        assert!(table_has_column(&storage.conn, "opencode_store_baselines", "store_path").unwrap());
    }

    #[test]
    fn deletion_rechecks_archive_mode_in_its_transaction() {
        let temp_file = NamedTempFile::new().unwrap();
        let mut storage = Storage::new(temp_file.path()).unwrap();
        let id = storage
            .upsert_conversation(&hosted("local", "/missing/s1.jsonl"))
            .unwrap()
            .conversation_id;
        let writer = Connection::open(temp_file.path()).unwrap();
        // Archive mode turns on after the rows were classified as missing.
        let summary = storage
            .delete_missing_sources_with("local", &HashSet::from([Agent::ClaudeCode]), |_, _| {
                writer
                    .execute(
                        "INSERT OR REPLACE INTO meta (key, value) VALUES (?, 'on')",
                        [ARCHIVE_MODE_KEY],
                    )
                    .unwrap();
                Ok(false)
            })
            .unwrap();
        assert!(summary.deleted_ids.is_empty());
        assert!(storage.get_conversation(id).unwrap().is_some());
    }
}
