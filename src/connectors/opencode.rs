use std::collections::{HashMap, HashSet};
use std::ffi::OsString;
use std::fs;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result};
use base64::Engine;
use rayon::prelude::*;
use rusqlite::{Connection, OpenFlags, OptionalExtension};
use serde::{Deserialize, de::DeserializeOwned};
use serde_json::Value;
use walkdir::WalkDir;

use crate::connectors::{
    Connector, ConnectorScan, RootOrigin, ScanSummary, SourceRoot, StoreSessionInventory,
    database_source_path, file_modified_since, flatten_json_content, json_f64, json_u64,
    normalized_token_total, parse_database_source_path, root_paths, source_file,
};
use crate::model::{
    Agent, Conversation, ConversationMetadata, Message, Role, SourceFile, UsageGrain,
    UsageMetadata, UsageRecord, source_fingerprint,
};

const PARSER_REVISION: &str = "8";
const RECOVER_ORPHANS_ENV: &str = "SESS_OPENCODE_RECOVER_ORPHANS";
const OPENCODE_EVENT_TOKEN_SEMANTICS: &str = "opencode.non-overlapping-components.v1";
const OPENCODE_SESSION_TOKEN_SEMANTICS: &str = "opencode.session-aggregate.v1";

/// Progress information for OpenCode scanning.
#[derive(Debug, Clone)]
pub struct OpenCodeProgress {
    pub phase: OpenCodePhase,
    pub sessions_loaded: usize,
    pub sessions_total: usize,
    pub messages_loaded: usize,
    pub parts_loaded: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OpenCodePhase {
    Sessions,
    Messages,
    Parts,
    Assembly,
}

pub struct OpenCodeConnector {
    storage_root: Option<SourceRoot>,
    data_root: Option<PathBuf>,
    /// Data directories of OpenCode forks (e.g. shuvcode) that keep their own
    /// SQLite stores alongside, or copied from, the upstream data directory.
    fork_data_roots: Vec<PathBuf>,
    db_override: Option<PathBuf>,
    /// `SESS_OPENCODE_RECOVER_ORPHANS`, read once by `new()`.
    recover_orphans: bool,
}

const FORK_DATA_DIRS: &[&str] = &[".local/share/shuvcode"];

impl OpenCodeConnector {
    pub fn new() -> Self {
        Self::build(
            dirs::home_dir(),
            std::env::var("OPENCODE_STORAGE_ROOT")
                .ok()
                .map(PathBuf::from),
            std::env::var_os("OPENCODE_DB")
                .filter(|value| !value.is_empty())
                .map(PathBuf::from),
            recover_legacy_orphans_enabled(),
        )
    }

    /// A connector over `home_dir` that never consults the environment.
    pub(crate) fn with_homes(home_dir: Option<PathBuf>) -> Self {
        Self::build(home_dir, None, None, false)
    }

    fn build(
        home: Option<PathBuf>,
        storage_root_override: Option<PathBuf>,
        db_override: Option<PathBuf>,
        recover_orphans: bool,
    ) -> Self {
        let data_root = home.as_ref().map(|home| home.join(".local/share/opencode"));
        let fork_data_roots = home
            .as_ref()
            .map(|home| FORK_DATA_DIRS.iter().map(|dir| home.join(dir)).collect())
            .unwrap_or_default();
        // OPENCODE_STORAGE_ROOT overrides the legacy JSON tree.
        let storage_root = storage_root_override
            .map(|path| SourceRoot::new(path, RootOrigin::Env))
            .or_else(|| {
                data_root
                    .as_ref()
                    .map(|root| SourceRoot::new(root.join("storage"), RootOrigin::Default))
            });
        let db_override = db_override.map(|path| {
            if path.is_absolute() {
                path
            } else {
                data_root
                    .as_ref()
                    .map(|root| root.join(&path))
                    .unwrap_or(path)
            }
        });

        Self {
            storage_root,
            data_root,
            fork_data_roots,
            db_override,
            recover_orphans,
        }
    }
}

impl Default for OpenCodeConnector {
    fn default() -> Self {
        Self::new()
    }
}

impl Connector for OpenCodeConnector {
    fn agent(&self) -> Agent {
        Agent::OpenCode
    }

    fn detect(&self) -> bool {
        self.default_roots().iter().any(|root| {
            legacy_storage_root(root, self.recover_orphans)
                .is_some_and(|storage| storage.join("session").is_dir())
                || !discover_databases(root).is_empty()
        })
    }

    fn default_roots(&self) -> Vec<PathBuf> {
        root_paths(self.roots_with_origin())
    }

    fn roots_with_origin(&self) -> Vec<SourceRoot> {
        let mut roots = Vec::new();
        if let Some(root) = &self.storage_root {
            roots.push(root.clone());
        }
        if let Some(root) = &self.data_root {
            roots.push(SourceRoot::new(root.clone(), RootOrigin::Default));
        }
        roots.extend(
            self.fork_data_roots
                .iter()
                .filter(|root| root.is_dir())
                .map(|root| SourceRoot::new(root.clone(), RootOrigin::Default)),
        );
        if let Some(path) = &self.db_override {
            roots.push(SourceRoot::new(path.clone(), RootOrigin::Env));
        }
        roots.sort_by(|a, b| a.path.cmp(&b.path));
        roots.dedup_by(|a, b| a.path == b.path);
        roots
    }

    fn scan(&self, roots: &[PathBuf], since_ts: Option<i64>) -> Result<ConnectorScan> {
        scan_opencode_roots(roots, since_ts, self.recover_orphans)
    }

    fn scan_streaming(
        &self,
        roots: &[PathBuf],
        since_ts: Option<i64>,
        visitor: &mut dyn FnMut(Conversation) -> Result<()>,
    ) -> Result<ScanSummary> {
        scan_opencode_roots_streaming(roots, since_ts, self.recover_orphans, visitor)
    }

    fn scan_streaming_tracked(
        &self,
        roots: &[PathBuf],
        since_ts: Option<i64>,
        visitor: &mut dyn FnMut(Conversation) -> Result<()>,
    ) -> Result<(ScanSummary, Option<StoreSessionInventory>)> {
        scan_opencode_roots_streaming_inner(
            roots,
            since_ts,
            None,
            None,
            self.recover_orphans,
            visitor,
        )
    }

    fn scan_paths_streaming(
        &self,
        roots: &[PathBuf],
        targets: &HashSet<PathBuf>,
        visitor: &mut dyn FnMut(Conversation) -> Result<()>,
    ) -> Result<ScanSummary> {
        scan_opencode_roots_targeted_streaming(roots, targets, self.recover_orphans, visitor)
    }

    fn scan_paths_streaming_tracked(
        &self,
        roots: &[PathBuf],
        targets: &HashSet<PathBuf>,
        previous_store_sessions: &HashMap<PathBuf, HashSet<String>>,
        visitor: &mut dyn FnMut(Conversation) -> Result<()>,
    ) -> Result<(ScanSummary, Option<StoreSessionInventory>)> {
        scan_opencode_roots_targeted_streaming_tracked(
            roots,
            targets,
            previous_store_sessions,
            self.recover_orphans,
            visitor,
        )
    }

    fn auxiliary_read_roots(&self, roots: &[PathBuf]) -> Vec<PathBuf> {
        // A file-valued root or a root named `storage` widens to its parent
        // family directory, where sibling databases and legacy stores live.
        let mut audited = roots
            .iter()
            .map(|root| family_virtual_root(root))
            .collect::<Vec<_>>();
        audited.sort();
        audited.dedup();
        audited
    }

    fn scan_unindexed_sources(
        &self,
        roots: &[PathBuf],
        since_ts: Option<i64>,
        is_indexed: &dyn Fn(&Path) -> Result<bool>,
    ) -> Result<ConnectorScan> {
        scan_unindexed_opencode_sources(roots, since_ts, is_indexed, self.recover_orphans)
    }

    fn parser_revision(&self) -> Option<&'static str> {
        Some(PARSER_REVISION)
    }

    fn inventory(&self, roots: &[PathBuf]) -> Result<crate::connectors::SourceInventory> {
        use crate::connectors::{SourceKind, SourceRole};
        let mut inventory = crate::connectors::SourceInventory {
            complete: true,
            ..Default::default()
        };
        for (_, family) in discover_opencode_families(roots, self.recover_orphans) {
            for database in family.databases {
                inventory.push(database, SourceKind::Sqlite, SourceRole::Indexable);
            }
            for storage in family.legacy_roots {
                for kind in ["session", "message", "part"] {
                    let dir = storage.join(kind);
                    if !dir.is_dir() {
                        continue;
                    }
                    for entry in WalkDir::new(&dir).follow_links(true) {
                        match entry {
                            Ok(entry) if entry.file_type().is_file() => inventory.push(
                                entry.into_path(),
                                SourceKind::File,
                                SourceRole::Indexable,
                            ),
                            Ok(_) => {}
                            Err(_) => inventory.complete = false,
                        }
                    }
                }
            }
        }
        Ok(inventory)
    }

    fn source_exists(&self, path: &Path) -> Result<bool> {
        let Some((root, session_id)) = parse_database_source_path(path, Agent::OpenCode) else {
            // OpenCode sessions now use one virtual identity regardless of
            // whether their payload came from SQLite, legacy JSON, or orphan
            // recovery. Treat pre-migration physical paths as stale so the
            // parser-revision rescan cannot leave a duplicate row behind.
            return Ok(false);
        };
        let mut first_error = None;
        for database in discover_databases(&root) {
            let connection = match open_read_only(&database) {
                Ok(connection) => connection,
                Err(error) => {
                    first_error.get_or_insert(error);
                    continue;
                }
            };
            let Some(session_table) = session_table(&connection)? else {
                continue;
            };
            if connection
                .query_row(
                    &format!("SELECT 1 FROM {session_table} WHERE id = ? LIMIT 1"),
                    [&session_id],
                    |_| Ok(()),
                )
                .optional()?
                .is_some()
            {
                return Ok(true);
            }
        }
        if legacy_session_source_exists(&root, &session_id)? {
            return Ok(true);
        }
        match first_error {
            Some(error) => Err(error),
            None => Ok(false),
        }
    }
}

#[derive(Default)]
struct OpenCodeFamily {
    legacy_roots: Vec<PathBuf>,
    databases: Vec<PathBuf>,
}

/// Whether `path` names an OpenCode SQLite database by extension. A directory
/// ending in `.db` is a legacy store, not a database file.
pub(crate) fn is_database_file(path: &Path) -> bool {
    !path.is_dir() && path.extension().is_some_and(|extension| extension == "db")
}

/// The family directory a configured root widens to: a file-valued root
/// (`OPENCODE_DB`) or a `storage` root shares its parent directory with
/// sibling databases and legacy stores. Discovery, routing, and containment
/// all use this exact rule.
pub(crate) fn family_virtual_root(root: &Path) -> PathBuf {
    if root.is_file() {
        root.parent().unwrap_or(Path::new(".")).to_path_buf()
    } else if root.file_name().is_some_and(|name| name == "storage") {
        root.parent().unwrap_or(root).to_path_buf()
    } else {
        root.to_path_buf()
    }
}

/// Whether `path` is an OpenCode store that belongs to `virtual_root`'s
/// widened family: a database directly in the family directory, or any file
/// under its legacy `storage/`, `session/`, `message/`, or `part/` trees.
pub(crate) fn is_family_store_path(virtual_root: &Path, path: &Path) -> bool {
    let storage = virtual_root.join("storage");
    (path.parent() == Some(virtual_root) && is_database_file(path))
        || (path.starts_with(&storage) && path != storage)
        || ["session", "message", "part"].iter().any(|kind| {
            let legacy = virtual_root.join(kind);
            path.starts_with(&legacy) && path != legacy
        })
}

/// Whether `target` is a file inside a legacy store's actual transcript
/// trees. A legacy store can sit directly beside SQLite databases in the same
/// family directory, so a database receipt must not look like a legacy-store
/// receipt just because it starts with that shared directory.
pub(crate) fn is_legacy_store_targeted(storage: &Path, target: &Path) -> bool {
    ["session", "message", "part"].iter().any(|kind| {
        let legacy = storage.join(kind);
        target.starts_with(&legacy) && target != legacy
    })
}

/// Whether `target` names a receipt from this OpenCode store, using the same
/// rule when planning a scan and when loading or persisting store membership.
pub(crate) fn is_store_targeted(store: &Path, target: &Path) -> bool {
    if is_database_file(store) {
        target == store
    } else {
        is_legacy_store_targeted(store, target)
    }
}

/// Whether a targeted OpenCode family has a newly targeted database with no
/// recorded complete baseline beside an unbaselined sibling store (legacy or
/// database) that still holds sessions. When a file-valued root (e.g.
/// `OPENCODE_DB`) first becomes discoverable, earlier sibling receipts may have
/// been unroutable; a targeted scan of just the new store would miss them. One
/// full scan recovers and seeds every store in the family.
pub(crate) fn targeted_store_needs_full_scan(
    roots: &[PathBuf],
    targets: &HashSet<PathBuf>,
    is_baselined: &dyn Fn(&Path) -> bool,
) -> bool {
    for (_, family) in discover_opencode_families(roots, false) {
        let targeted_new_database = family
            .databases
            .iter()
            .any(|database| targets.contains(database) && !is_baselined(database));
        if !targeted_new_database {
            continue;
        }
        let sibling_legacy_has_sessions = family
            .legacy_roots
            .iter()
            .filter(|store| {
                !targets
                    .iter()
                    .any(|target| is_legacy_store_targeted(store, target))
                    && !is_baselined(store)
            })
            .any(|store| {
                inventory_legacy_session_ids(store)
                    .ok()
                    .is_some_and(|(ids, _)| !ids.is_empty())
            });
        let sibling_database_has_sessions = family
            .databases
            .iter()
            .filter(|database| !targets.contains(*database) && !is_baselined(database))
            .any(|database| {
                inventory_database_session_ids(database)
                    .ok()
                    .is_some_and(|ids| !ids.is_empty())
            });
        if sibling_legacy_has_sessions || sibling_database_has_sessions {
            return true;
        }
    }
    false
}

fn discover_opencode_families(
    roots: &[PathBuf],
    recover_orphans: bool,
) -> Vec<(PathBuf, OpenCodeFamily)> {
    let mut families: HashMap<PathBuf, OpenCodeFamily> = HashMap::new();

    for root in roots {
        let virtual_root = family_virtual_root(root);
        let family = families.entry(virtual_root.clone()).or_default();
        if let Some(storage) = legacy_storage_root(root, recover_orphans) {
            family.legacy_roots.push(storage);
        }
        if let Some(storage) = legacy_storage_root(&virtual_root, recover_orphans) {
            family.legacy_roots.push(storage);
        }
        family.databases.extend(discover_databases(&virtual_root));
    }
    let mut families = families.into_iter().collect::<Vec<_>>();
    families.sort_by(|left, right| left.0.cmp(&right.0));
    for (_, family) in &mut families {
        family.legacy_roots.sort();
        family.legacy_roots.dedup();
        family.databases.sort();
        family.databases.dedup();
    }
    families
}

fn scan_opencode_roots(
    roots: &[PathBuf],
    since_ts: Option<i64>,
    recover_orphans: bool,
) -> Result<ConnectorScan> {
    let families = discover_opencode_families(roots, recover_orphans);

    let database_count = families
        .iter()
        .map(|(_, family)| family.databases.len())
        .sum::<usize>();
    let mut by_session: HashMap<String, Conversation> = HashMap::new();
    let mut parse_errors = 0usize;
    if recover_orphans {
        tracing::info!(
            agent = Agent::OpenCode.slug(),
            environment = RECOVER_ORPHANS_ENV,
            "Opt-in recovery of legacy OpenCode message directories is enabled"
        );
    }

    // Families can hold copies of the same session (an OpenCode fork's data
    // directory seeded from upstream). Rescan every family when any changed so
    // merged content and the canonical source path never depend on which
    // family happened to change.
    if !recover_orphans && !any_family_changed(&families, since_ts) {
        tracing::info!(
            agent = Agent::OpenCode.slug(),
            roots = roots.len(),
            databases = database_count,
            discovered = 0,
            parsed = 0,
            parse_errors,
            "Completed OpenCode session scan"
        );
        return Ok(ConnectorScan::new(Vec::new(), true));
    }

    for (virtual_root, family) in families {
        for storage in &family.legacy_roots {
            match scan_legacy_storage(storage, &virtual_root, None, recover_orphans, None) {
                Ok((conversations, complete)) => {
                    if !complete {
                        parse_errors += 1;
                    }
                    for conversation in conversations {
                        merge_conversation(&mut by_session, conversation);
                    }
                }
                Err(error) => {
                    parse_errors += 1;
                    tracing::warn!(
                        agent = Agent::OpenCode.slug(),
                        root = %storage.display(),
                        error = %error,
                        "Failed to scan legacy OpenCode storage"
                    );
                }
            }
        }

        for database in family.databases {
            match scan_opencode_database(&database, &virtual_root) {
                Ok(conversations) => {
                    for conversation in conversations {
                        merge_conversation(&mut by_session, conversation);
                    }
                }
                Err(error) => {
                    parse_errors += 1;
                    tracing::warn!(
                        agent = Agent::OpenCode.slug(),
                        database = %database.display(),
                        error = %error,
                        "Failed to scan OpenCode database"
                    );
                }
            }
        }
    }

    let mut conversations: Vec<_> = by_session.into_values().collect();
    conversations.sort_by(|left, right| left.source_path.cmp(&right.source_path));
    tracing::info!(
        agent = Agent::OpenCode.slug(),
        roots = roots.len(),
        databases = database_count,
        discovered = conversations.len(),
        parsed = conversations.len(),
        parse_errors,
        "Completed OpenCode session scan"
    );
    Ok(ConnectorScan::new(conversations, parse_errors == 0))
}

/// Sessions copied into several stores are merged in groups this large, so
/// only one group of copies is held in memory at a time.
const SHARED_SESSION_BATCH: usize = 64;

/// One OpenCode store in a family: a legacy JSON tree or a SQLite database.
enum OpenCodeSource {
    Legacy(PathBuf),
    Database(PathBuf),
}

impl OpenCodeSource {
    fn path(&self) -> &Path {
        match self {
            Self::Legacy(path) | Self::Database(path) => path,
        }
    }
}

/// Streaming form of [`scan_opencode_roots`] with the same output.
///
/// Receipt batches for an OpenCode store can target just the stores named by
/// the receipts; everything else is skipped for single-copy sessions. The
/// databases can hold tens of thousands of sessions (gigabytes of
/// transcripts), so the conversations are never collected. Each store's
/// session IDs are inventoried first: a session found in only one store is
/// parsed and handed to `visitor` on its own, and only sessions copied into
/// several stores are read again in small batches and merged exactly as the
/// buffered scan merges them.
fn scan_opencode_roots_streaming(
    roots: &[PathBuf],
    since_ts: Option<i64>,
    recover_orphans: bool,
    visitor: &mut dyn FnMut(Conversation) -> Result<()>,
) -> Result<ScanSummary> {
    scan_opencode_roots_streaming_inner(roots, since_ts, None, None, recover_orphans, visitor)
        .map(|(summary, _)| summary)
}

/// Targeted streaming scan for receipt paths. Single-copy sessions are
/// visited only from targeted stores; shared sessions with a copy in a
/// targeted store are still merged with every store holding them.
fn scan_opencode_roots_targeted_streaming(
    roots: &[PathBuf],
    targets: &HashSet<PathBuf>,
    recover_orphans: bool,
    visitor: &mut dyn FnMut(Conversation) -> Result<()>,
) -> Result<ScanSummary> {
    let previous = HashMap::new();
    scan_opencode_roots_targeted_streaming_tracked(
        roots,
        targets,
        &previous,
        recover_orphans,
        visitor,
    )
    .map(|(summary, _)| summary)
}

fn scan_opencode_roots_targeted_streaming_tracked(
    roots: &[PathBuf],
    targets: &HashSet<PathBuf>,
    previous_store_sessions: &HashMap<PathBuf, HashSet<String>>,
    recover_orphans: bool,
    visitor: &mut dyn FnMut(Conversation) -> Result<()>,
) -> Result<(ScanSummary, Option<StoreSessionInventory>)> {
    scan_opencode_roots_streaming_inner(
        roots,
        None,
        Some(targets),
        Some(previous_store_sessions),
        recover_orphans,
        visitor,
    )
}

fn scan_opencode_roots_streaming_inner(
    roots: &[PathBuf],
    since_ts: Option<i64>,
    targets: Option<&HashSet<PathBuf>>,
    previous_store_sessions: Option<&HashMap<PathBuf, HashSet<String>>>,
    recover_orphans: bool,
    visitor: &mut dyn FnMut(Conversation) -> Result<()>,
) -> Result<(ScanSummary, Option<StoreSessionInventory>)> {
    // Orphan recovery synthesizes sessions no inventory can list; it is an
    // explicit opt-in, so it keeps the buffered scan.
    if recover_orphans {
        let summary = scan_opencode_roots(roots, since_ts, recover_orphans)?.visit(visitor)?;
        return Ok((summary, None));
    }
    let families = discover_opencode_families(roots, recover_orphans);
    let database_count = families
        .iter()
        .map(|(_, family)| family.databases.len())
        .sum::<usize>();
    if targets.is_none() && !any_family_changed(&families, since_ts) {
        tracing::info!(
            agent = Agent::OpenCode.slug(),
            roots = roots.len(),
            databases = database_count,
            discovered = 0,
            parsed = 0,
            parse_errors = 0,
            "Completed OpenCode session scan"
        );
        return Ok((
            ScanSummary {
                conversations: 0,
                complete: true,
            },
            None,
        ));
    }

    // Stores in the order the buffered scan reads them.
    let mut sources = Vec::new();
    for (virtual_root, family) in families {
        for storage in family.legacy_roots {
            sources.push((virtual_root.clone(), OpenCodeSource::Legacy(storage)));
        }
        for database in family.databases {
            sources.push((virtual_root.clone(), OpenCodeSource::Database(database)));
        }
    }
    let targeted = if let Some(target_paths) = targets {
        for target in target_paths {
            let matched = sources.iter().any(|(_, source)| match source {
                OpenCodeSource::Legacy(storage) => is_legacy_store_targeted(storage, target),
                OpenCodeSource::Database(database) => target == database,
            });
            if !matched {
                // An unexpected target layout could belong to any store;
                // fall back to scanning every store.
                return scan_opencode_roots_streaming_inner(
                    roots,
                    None,
                    None,
                    None,
                    recover_orphans,
                    visitor,
                );
            }
        }
        Some(
            sources
                .iter()
                .map(|(_, source)| match source {
                    OpenCodeSource::Legacy(storage) => target_paths
                        .iter()
                        .any(|target| is_legacy_store_targeted(storage, target)),
                    OpenCodeSource::Database(database) => target_paths.contains(database),
                })
                .collect::<Vec<bool>>(),
        )
    } else {
        None
    };
    let mut inventories = Vec::with_capacity(sources.len());
    for (_, source) in &sources {
        let inventory = match source {
            OpenCodeSource::Legacy(storage) => inventory_legacy_session_ids(storage),
            OpenCodeSource::Database(database) => {
                inventory_database_session_ids(database).map(|ids| (ids, true))
            }
        };
        let failure = match inventory {
            Ok((ids, true)) => {
                inventories.push(ids);
                continue;
            }
            Ok((_, false)) => "inventory incomplete".to_string(),
            Err(error) => format!("{error:#}"),
        };
        // A session the inventory missed could have a copy in another store,
        // and streaming it alone would let the copies overwrite each other.
        // The buffered scan merges every copy; the scan stays incomplete so
        // it is retried.
        tracing::debug!(
            agent = Agent::OpenCode.slug(),
            source = %source.path().display(),
            error = %failure,
            "Could not fully inventory an OpenCode store; using the buffered scan"
        );
        let mut scan = scan_opencode_roots(roots, since_ts, recover_orphans)?;
        scan.complete = false;
        let summary = scan.visit(visitor)?;
        return Ok((summary, None));
    }
    let mut copies: HashMap<&str, usize> = HashMap::new();
    for ids in &inventories {
        for id in ids {
            *copies.entry(id.as_str()).or_default() += 1;
        }
    }
    let shared_ids: HashSet<String> = copies
        .into_iter()
        .filter(|(_, count)| *count > 1)
        .map(|(id, _)| id.to_string())
        .collect();

    let emitted = std::cell::Cell::new(0usize);
    let mut parse_errors = 0usize;
    let visitor_error = std::cell::RefCell::new(None);
    // Hands a conversation to `visitor`, keeping its error apart from parse
    // errors: a failed write must abort the scan, not be logged and skipped.
    let mut forward = |conversation: Conversation| -> Result<()> {
        if conversation.external_id.is_none() {
            return Ok(());
        }
        emitted.set(emitted.get() + 1);
        if let Err(error) = visitor(conversation) {
            *visitor_error.borrow_mut() = Some(error);
            anyhow::bail!("OpenCode scan visitor failed");
        }
        Ok(())
    };

    // Sessions copied into several stores are merged a batch at a time. When
    // targeting, use shared sessions with a copy in a targeted store, plus
    // previously targeted sessions that still exist in any sibling so removing
    // one copy rebuilds the session from survivors. A survivor found in one
    // untargeted store is single-copy now and is streamed once with its store
    // below instead of entering the batched merge pass.
    let mut single_copy_survivors: HashSet<String> = HashSet::new();
    let selected_shared: HashSet<String> = match &targeted {
        Some(flags) => {
            let mut selected = HashSet::new();
            let mut targeted_single = HashSet::new();
            for (index, ids) in inventories.iter().enumerate() {
                if !flags[index] {
                    continue;
                }
                for id in ids {
                    if shared_ids.contains(id) {
                        selected.insert(id.clone());
                    } else {
                        targeted_single.insert(id.clone());
                    }
                }
            }
            if let Some(previous) = previous_store_sessions {
                let previously_targeted: HashSet<String> = sources.iter().enumerate().fold(
                    HashSet::new(),
                    |mut ids, (index, (_, source))| {
                        if flags[index]
                            && let Some(store_ids) = previous.get(source.path())
                        {
                            ids.extend(store_ids.iter().cloned());
                        }
                        ids
                    },
                );
                let current_ids: HashSet<&str> = inventories
                    .iter()
                    .flat_map(|ids| ids.iter().map(String::as_str))
                    .collect();
                for id in previously_targeted {
                    if !current_ids.contains(id.as_str()) || targeted_single.contains(&id) {
                        continue;
                    }
                    if shared_ids.contains(id.as_str()) {
                        selected.insert(id);
                    } else {
                        single_copy_survivors.insert(id);
                    }
                }
            }
            selected
        }
        None => shared_ids.clone(),
    };
    let single_copy_by_source: Vec<HashSet<String>> = sources
        .iter()
        .enumerate()
        .map(|(index, _)| {
            let untargeted = targeted.as_ref().is_some_and(|flags| !flags[index]);
            inventories[index]
                .iter()
                .filter(|id| {
                    !shared_ids.contains(*id)
                        && (!untargeted || single_copy_survivors.contains(*id))
                })
                .cloned()
                .collect()
        })
        .collect();

    // Sessions with a single copy, each streamed from its store once.
    for (index, (virtual_root, source)) in sources.iter().enumerate() {
        let single_copy_ids = &single_copy_by_source[index];
        if single_copy_ids.is_empty() {
            continue;
        }
        let scanned = match source {
            OpenCodeSource::Legacy(storage) => (|| -> Result<()> {
                let mut sorted_ids: Vec<&str> =
                    single_copy_ids.iter().map(String::as_str).collect();
                sorted_ids.sort_unstable();
                for chunk in sorted_ids.chunks(SHARED_SESSION_BATCH) {
                    let batch: HashSet<String> = chunk.iter().map(|id| (*id).to_string()).collect();
                    let (conversations, complete) =
                        scan_legacy_storage(storage, virtual_root, None, false, Some(&batch))?;
                    if !complete {
                        parse_errors += 1;
                    }
                    for conversation in conversations {
                        forward(conversation)?;
                    }
                }
                Ok(())
            })(),
            OpenCodeSource::Database(database) => visit_opencode_database(
                database,
                virtual_root,
                &|id| single_copy_ids.contains(id),
                &mut forward,
            ),
        };
        if let Err(error) = scanned {
            if let Some(error) = visitor_error.borrow_mut().take() {
                return Err(error);
            }
            parse_errors += 1;
            warn_source_scan_failed(source, &error);
        }
    }

    let mut contributed_ids = selected_shared.clone();
    contributed_ids.extend(single_copy_survivors);
    let mut contributed: HashMap<PathBuf, HashSet<String>> = HashMap::new();
    if let Some(flags) = &targeted {
        for (index, (_, source)) in sources.iter().enumerate() {
            if flags[index] {
                continue;
            }
            let ids: HashSet<String> = inventories[index]
                .iter()
                .filter(|id| contributed_ids.contains(*id))
                .cloned()
                .collect();
            if !ids.is_empty() {
                contributed.insert(source.path().to_path_buf(), ids);
            }
        }
    }
    let mut shared = selected_shared.into_iter().collect::<Vec<_>>();
    shared.sort();
    for batch in shared.chunks(SHARED_SESSION_BATCH) {
        let batch = batch.iter().cloned().collect::<HashSet<_>>();
        let mut by_session: HashMap<String, Conversation> = HashMap::new();
        for ((virtual_root, source), ids) in sources.iter().zip(&inventories) {
            if ids.is_disjoint(&batch) {
                continue;
            }
            let scanned = match source {
                OpenCodeSource::Legacy(storage) => {
                    scan_legacy_storage(storage, virtual_root, None, false, Some(&batch))
                }
                OpenCodeSource::Database(database) => {
                    scan_opencode_database_matching(database, virtual_root, Some(&batch))
                        .map(|conversations| (conversations, true))
                }
            };
            match scanned {
                Ok((conversations, complete)) => {
                    if !complete {
                        parse_errors += 1;
                    }
                    for conversation in conversations {
                        merge_conversation(&mut by_session, conversation);
                    }
                }
                Err(error) => {
                    parse_errors += 1;
                    warn_source_scan_failed(source, &error);
                }
            }
        }
        let mut merged = by_session.into_values().collect::<Vec<_>>();
        merged.sort_by(|left, right| left.source_path.cmp(&right.source_path));
        for conversation in merged {
            if let Err(error) = forward(conversation) {
                return Err(visitor_error.borrow_mut().take().unwrap_or(error));
            }
        }
    }

    tracing::info!(
        agent = Agent::OpenCode.slug(),
        roots = roots.len(),
        databases = database_count,
        discovered = emitted.get(),
        parsed = emitted.get(),
        parse_errors,
        "Completed OpenCode session scan"
    );
    let stores = sources
        .iter()
        .zip(&inventories)
        .map(|((_, source), ids)| (source.path().to_path_buf(), ids.clone()))
        .collect();
    Ok((
        ScanSummary {
            conversations: emitted.get(),
            complete: parse_errors == 0,
        },
        Some(StoreSessionInventory {
            complete: true,
            full_scan: targeted.is_none(),
            stores,
            contributed,
        }),
    ))
}

fn warn_source_scan_failed(source: &OpenCodeSource, error: &anyhow::Error) {
    match source {
        OpenCodeSource::Legacy(storage) => tracing::warn!(
            agent = Agent::OpenCode.slug(),
            root = %storage.display(),
            error = %error,
            "Failed to scan legacy OpenCode storage"
        ),
        OpenCodeSource::Database(database) => tracing::warn!(
            agent = Agent::OpenCode.slug(),
            database = %database.display(),
            error = %error,
            "Failed to scan OpenCode database"
        ),
    }
}

fn scan_unindexed_opencode_sources(
    roots: &[PathBuf],
    since_ts: Option<i64>,
    is_indexed: &dyn Fn(&Path) -> Result<bool>,
    recover_orphans: bool,
) -> Result<ConnectorScan> {
    let Some(_) = since_ts else {
        return Ok(ConnectorScan::new(Vec::new(), true));
    };

    let mut by_session: HashMap<String, Conversation> = HashMap::new();
    let mut complete = true;

    // The ordinary incremental scan parses every family once any changed, so
    // this backstop only has work to do when nothing changed.
    let families = discover_opencode_families(roots, recover_orphans);
    if recover_orphans || any_family_changed(&families, since_ts) {
        return Ok(ConnectorScan::new(Vec::new(), true));
    }

    let mut family_inventories = Vec::new();
    let mut session_roots: HashMap<String, Vec<PathBuf>> = HashMap::new();
    for (virtual_root, family) in families {
        let mut legacy_inventories = Vec::new();
        let mut database_inventories = Vec::new();
        let mut discovered_ids = HashSet::new();

        for storage in &family.legacy_roots {
            match inventory_legacy_session_ids(storage) {
                Ok((ids, inventory_complete)) => {
                    complete &= inventory_complete;
                    discovered_ids.extend(ids.iter().cloned());
                    legacy_inventories.push((storage.clone(), ids));
                }
                Err(error) => {
                    complete = false;
                    tracing::warn!(
                        agent = Agent::OpenCode.slug(),
                        root = %storage.display(),
                        error = %error,
                        "Failed to inventory legacy OpenCode sessions"
                    );
                }
            }
        }
        for database in &family.databases {
            match inventory_database_session_ids(database) {
                Ok(ids) => {
                    discovered_ids.extend(ids.iter().cloned());
                    database_inventories.push((database.clone(), ids));
                }
                Err(error) => {
                    complete = false;
                    tracing::warn!(
                        agent = Agent::OpenCode.slug(),
                        database = %database.display(),
                        error = %error,
                        "Failed to inventory an OpenCode database"
                    );
                }
            }
        }

        for session_id in &discovered_ids {
            session_roots
                .entry(session_id.clone())
                .or_default()
                .push(virtual_root.clone());
        }
        family_inventories.push((
            virtual_root,
            legacy_inventories,
            database_inventories,
            discovered_ids,
        ));
    }

    // A session copied into several families is indexed under one canonical
    // source path, chosen the same way `merge_conversation` picks it.
    let mut unknown_ids = HashSet::new();
    for (session_id, roots) in &session_roots {
        let source = roots
            .iter()
            .map(|root| database_source_path(root, Agent::OpenCode, session_id))
            .min()
            .expect("every inventoried session has a root");
        if !is_indexed(&source)? {
            unknown_ids.insert(session_id.clone());
        }
    }

    for (virtual_root, legacy_inventories, database_inventories, discovered_ids) in
        family_inventories
    {
        if discovered_ids.is_disjoint(&unknown_ids) {
            continue;
        }

        for (storage, ids) in legacy_inventories {
            if ids.is_disjoint(&unknown_ids) {
                continue;
            }
            match scan_legacy_storage(&storage, &virtual_root, None, false, Some(&unknown_ids)) {
                Ok((conversations, scan_complete)) => {
                    complete &= scan_complete;
                    for conversation in conversations {
                        merge_conversation(&mut by_session, conversation);
                    }
                }
                Err(error) => {
                    complete = false;
                    tracing::warn!(
                        agent = Agent::OpenCode.slug(),
                        root = %storage.display(),
                        error = %error,
                        "Failed to recover unindexed legacy OpenCode sessions"
                    );
                }
            }
        }
        for (database, ids) in database_inventories {
            if ids.is_disjoint(&unknown_ids) {
                continue;
            }
            match scan_opencode_database_matching(&database, &virtual_root, Some(&unknown_ids)) {
                Ok(conversations) => {
                    for conversation in conversations {
                        merge_conversation(&mut by_session, conversation);
                    }
                }
                Err(error) => {
                    complete = false;
                    tracing::warn!(
                        agent = Agent::OpenCode.slug(),
                        database = %database.display(),
                        error = %error,
                        "Failed to recover unindexed OpenCode database sessions"
                    );
                }
            }
        }
    }

    let mut conversations = by_session.into_values().collect::<Vec<_>>();
    conversations.sort_by(|left, right| left.source_path.cmp(&right.source_path));
    Ok(ConnectorScan::new(conversations, complete))
}

fn any_family_changed(families: &[(PathBuf, OpenCodeFamily)], since_ts: Option<i64>) -> bool {
    since_ts.is_none()
        || families.iter().any(|(_, family)| {
            family
                .legacy_roots
                .iter()
                .any(|storage| legacy_storage_modified_since(storage, since_ts))
                || family
                    .databases
                    .iter()
                    .any(|database| database_modified_since(database, since_ts))
        })
}

fn recover_legacy_orphans_enabled() -> bool {
    std::env::var_os(RECOVER_ORPHANS_ENV).is_some_and(|value| {
        matches!(
            value.to_string_lossy().trim().to_ascii_lowercase().as_str(),
            "1" | "true" | "yes" | "on"
        )
    })
}

fn legacy_storage_modified_since(storage: &Path, since_ts: Option<i64>) -> bool {
    if since_ts.is_none() {
        return true;
    }
    for entry in WalkDir::new(storage).follow_links(true) {
        match entry {
            Ok(entry) if file_modified_since(entry.path(), since_ts) => return true,
            Ok(_) => {}
            Err(_) => return true,
        }
    }
    false
}

fn merge_conversation(conversations: &mut HashMap<String, Conversation>, candidate: Conversation) {
    let Some(id) = candidate.external_id.clone() else {
        return;
    };
    let Some(existing) = conversations.get_mut(&id) else {
        conversations.insert(id, candidate);
        return;
    };

    existing.source_path = canonical_source_path(&existing.source_path, &candidate.source_path);
    existing.source_files.extend(candidate.source_files);
    normalize_source_files(&mut existing.source_files);

    existing.started_at = match (existing.started_at, candidate.started_at) {
        (Some(left), Some(right)) => Some(left.min(right)),
        (left, right) => left.or(right),
    };
    existing.ended_at = match (existing.ended_at, candidate.ended_at) {
        (Some(left), Some(right)) => Some(left.max(right)),
        (left, right) => left.or(right),
    };
    existing.title = preferred_text(existing.title.take(), candidate.title);
    existing.workspace = preferred_path(existing.workspace.take(), candidate.workspace);
    let candidate_logical_session_id = candidate.metadata.logical_session_id;
    existing.metadata.parent_external_id = preferred_text(
        existing.metadata.parent_external_id.take(),
        candidate.metadata.parent_external_id,
    );
    existing.metadata.logical_session_id =
        if let Some(parent) = existing.metadata.parent_external_id.clone() {
            [
                existing.metadata.logical_session_id.take(),
                candidate_logical_session_id,
            ]
            .into_iter()
            .flatten()
            .find(|logical| logical != &id)
            .or(Some(parent))
        } else {
            preferred_text(
                existing.metadata.logical_session_id.take(),
                candidate_logical_session_id,
            )
        };
    existing.metadata.record_kind = preferred_record_kind(
        existing.metadata.record_kind.take(),
        candidate.metadata.record_kind,
    );
    existing.metadata.is_synthetic |= candidate.metadata.is_synthetic;

    existing.messages.extend(candidate.messages);
    normalize_messages(&mut existing.messages);
    existing.usage.extend(candidate.usage);
    normalize_usage(&mut existing.usage);
    existing.source_fingerprint = conversation_fingerprint(existing);
}

fn preferred_record_kind(left: Option<String>, right: Option<String>) -> Option<String> {
    fn rank(value: &str) -> u8 {
        match value {
            "test" => 5,
            "child_agent" => 4,
            "fork" => 3,
            "top_level" => 2,
            "recovered" => 1,
            _ => 0,
        }
    }
    [left, right]
        .into_iter()
        .flatten()
        .max_by(|left, right| rank(left).cmp(&rank(right)).then_with(|| left.cmp(right)))
}

fn canonical_source_path(left: &Path, right: &Path) -> PathBuf {
    let left_exists = left.try_exists().unwrap_or(false);
    let right_exists = right.try_exists().unwrap_or(false);
    match (left_exists, right_exists) {
        (true, false) => left.to_path_buf(),
        (false, true) => right.to_path_buf(),
        _ => std::cmp::min(left.to_path_buf(), right.to_path_buf()),
    }
}

fn preferred_text(left: Option<String>, right: Option<String>) -> Option<String> {
    [left, right]
        .into_iter()
        .flatten()
        .filter(|value| !value.trim().is_empty())
        .max_by(|left, right| (left.len(), left).cmp(&(right.len(), right)))
}

fn preferred_path(left: Option<PathBuf>, right: Option<PathBuf>) -> Option<PathBuf> {
    [left, right].into_iter().flatten().max_by(|left, right| {
        let left = left.to_string_lossy();
        let right = right.to_string_lossy();
        (left.len(), left.as_ref()).cmp(&(right.len(), right.as_ref()))
    })
}

fn normalize_source_files(source_files: &mut Vec<SourceFile>) {
    source_files.sort_by(|left, right| {
        left.path
            .cmp(&right.path)
            .then_with(|| right.mtime.cmp(&left.mtime))
            .then_with(|| right.size.cmp(&left.size))
    });
    source_files.dedup_by(|left, right| left.path == right.path);
}

fn normalize_messages(messages: &mut Vec<Message>) {
    messages.sort_by(|left, right| {
        (
            left.timestamp,
            left.role.as_str(),
            left.model.as_deref(),
            left.content.as_str(),
        )
            .cmp(&(
                right.timestamp,
                right.role.as_str(),
                right.model.as_deref(),
                right.content.as_str(),
            ))
    });
    messages.dedup_by(|left, right| {
        left.timestamp == right.timestamp
            && left.role == right.role
            && left.model == right.model
            && left.content == right.content
    });
    for (index, message) in messages.iter_mut().enumerate() {
        message.idx = index;
    }
}

fn normalize_usage(usage: &mut Vec<UsageRecord>) {
    let mut identified: HashMap<String, UsageRecord> = HashMap::new();
    let mut anonymous = Vec::new();
    for record in usage.drain(..) {
        if let Some(identity) = record
            .source_event_id
            .as_deref()
            .map(str::trim)
            .filter(|identity| !identity.is_empty())
        {
            identified
                .entry(identity.to_string())
                .and_modify(|existing| merge_duplicate_usage(existing, &record))
                .or_insert(record);
        } else if !anonymous
            .iter()
            .any(|existing| usage_equal(existing, &record))
        {
            anonymous.push(record);
        }
    }
    usage.extend(identified.into_values());
    usage.extend(anonymous);
    usage.sort_by(usage_cmp);
}

fn merge_duplicate_usage(existing: &mut UsageRecord, candidate: &UsageRecord) {
    if usage_grain_rank(candidate.metadata.grain) > usage_grain_rank(existing.metadata.grain) {
        existing.metadata.grain = candidate.metadata.grain;
    }
    existing.timestamp = match (existing.timestamp, candidate.timestamp) {
        (Some(left), Some(right)) => Some(left.min(right)),
        (left, right) => left.or(right),
    };
    existing.provider = preferred_text(existing.provider.take(), candidate.provider.clone());
    existing.model = preferred_text(existing.model.take(), candidate.model.clone());
    existing.api_calls = existing.api_calls.max(candidate.api_calls);
    existing.input_tokens = existing.input_tokens.max(candidate.input_tokens);
    existing.output_tokens = existing.output_tokens.max(candidate.output_tokens);
    existing.cache_read_tokens = existing.cache_read_tokens.max(candidate.cache_read_tokens);
    existing.cache_write_tokens = existing
        .cache_write_tokens
        .max(candidate.cache_write_tokens);
    existing.reasoning_tokens = existing.reasoning_tokens.max(candidate.reasoning_tokens);
    let merged_component_total = existing
        .input_tokens
        .saturating_add(existing.output_tokens)
        .saturating_add(existing.cache_read_tokens)
        .saturating_add(existing.cache_write_tokens);
    existing.total_tokens = existing
        .total_tokens
        .max(candidate.total_tokens)
        .max(merged_component_total);
    existing.actual_cost_usd = preferred_cost(existing.actual_cost_usd, candidate.actual_cost_usd);
    existing.estimated_cost_usd =
        preferred_cost(existing.estimated_cost_usd, candidate.estimated_cost_usd);
    existing.metadata.interval_start = match (
        existing.metadata.interval_start,
        candidate.metadata.interval_start,
    ) {
        (Some(left), Some(right)) => Some(left.min(right)),
        (left, right) => left.or(right),
    };
    existing.metadata.interval_end = match (
        existing.metadata.interval_end,
        candidate.metadata.interval_end,
    ) {
        (Some(left), Some(right)) => Some(left.max(right)),
        (left, right) => left.or(right),
    };
    existing.metadata.provider_family = preferred_text(
        existing.metadata.provider_family.take(),
        candidate.metadata.provider_family.clone(),
    );
    existing.metadata.provider_inference_source = preferred_text(
        existing.metadata.provider_inference_source.take(),
        candidate.metadata.provider_inference_source.clone(),
    );
    existing.metadata.provider_inference_confidence = preferred_text(
        existing.metadata.provider_inference_confidence.take(),
        candidate.metadata.provider_inference_confidence.clone(),
    );
    existing.metadata.model_family = preferred_text(
        existing.metadata.model_family.take(),
        candidate.metadata.model_family.clone(),
    );
    existing.metadata.model_variant = preferred_text(
        existing.metadata.model_variant.take(),
        candidate.metadata.model_variant.clone(),
    );
    existing.metadata.task = preferred_text(
        existing.metadata.task.take(),
        candidate.metadata.task.clone(),
    );
    existing.metadata.billing_base_url = preferred_text(
        existing.metadata.billing_base_url.take(),
        candidate.metadata.billing_base_url.clone(),
    );
    existing.metadata.billing_mode = preferred_text(
        existing.metadata.billing_mode.take(),
        candidate.metadata.billing_mode.clone(),
    );
    existing.metadata.request_attempts = existing
        .metadata
        .request_attempts
        .max(candidate.metadata.request_attempts);
    existing.metadata.reported_total_tokens = existing
        .metadata
        .reported_total_tokens
        .max(candidate.metadata.reported_total_tokens);
    existing.metadata.component_total_tokens = existing
        .metadata
        .component_total_tokens
        .max(candidate.metadata.component_total_tokens)
        .or(Some(merged_component_total));
    existing.metadata.token_semantics = preferred_text(
        existing.metadata.token_semantics.take(),
        candidate.metadata.token_semantics.clone(),
    );
    existing.metadata.cost_status = preferred_text(
        existing.metadata.cost_status.take(),
        candidate.metadata.cost_status.clone(),
    );
    existing.metadata.cost_source = preferred_text(
        existing.metadata.cost_source.take(),
        candidate.metadata.cost_source.clone(),
    );
    existing.metadata.cost_currency = preferred_text(
        existing.metadata.cost_currency.take(),
        candidate.metadata.cost_currency.clone(),
    );
    existing.metadata.pricing_version = preferred_text(
        existing.metadata.pricing_version.take(),
        candidate.metadata.pricing_version.clone(),
    );
    existing.enrich_metadata();
}

fn usage_grain_rank(grain: UsageGrain) -> u8 {
    match grain {
        UsageGrain::Event => 0,
        UsageGrain::SessionAggregate => 1,
        UsageGrain::IntervalAggregate => 2,
    }
}

fn preferred_cost(left: Option<f64>, right: Option<f64>) -> Option<f64> {
    match (left, right) {
        (Some(left), Some(right)) => Some(if left.total_cmp(&right).is_ge() {
            left
        } else {
            right
        }),
        (left, right) => left.or(right),
    }
}

fn usage_equal(left: &UsageRecord, right: &UsageRecord) -> bool {
    left.timestamp == right.timestamp
        && left.provider == right.provider
        && left.model == right.model
        && left.api_calls == right.api_calls
        && left.input_tokens == right.input_tokens
        && left.output_tokens == right.output_tokens
        && left.cache_read_tokens == right.cache_read_tokens
        && left.cache_write_tokens == right.cache_write_tokens
        && left.reasoning_tokens == right.reasoning_tokens
        && left.total_tokens == right.total_tokens
        && option_f64_bits(left.actual_cost_usd) == option_f64_bits(right.actual_cost_usd)
        && option_f64_bits(left.estimated_cost_usd) == option_f64_bits(right.estimated_cost_usd)
        && left.metadata == right.metadata
}

fn option_f64_bits(value: Option<f64>) -> Option<u64> {
    value.map(f64::to_bits)
}

fn usage_cmp(left: &UsageRecord, right: &UsageRecord) -> std::cmp::Ordering {
    let ordering = (
        (left.timestamp.is_none(), left.timestamp.unwrap_or_default()),
        left.source_event_id.as_deref(),
        left.provider.as_deref(),
        left.model.as_deref(),
        (
            left.api_calls,
            left.input_tokens,
            left.output_tokens,
            left.cache_read_tokens,
            left.cache_write_tokens,
            left.reasoning_tokens,
            left.total_tokens,
        ),
        option_f64_bits(left.actual_cost_usd),
        option_f64_bits(left.estimated_cost_usd),
    )
        .cmp(&(
            (
                right.timestamp.is_none(),
                right.timestamp.unwrap_or_default(),
            ),
            right.source_event_id.as_deref(),
            right.provider.as_deref(),
            right.model.as_deref(),
            (
                right.api_calls,
                right.input_tokens,
                right.output_tokens,
                right.cache_read_tokens,
                right.cache_write_tokens,
                right.reasoning_tokens,
                right.total_tokens,
            ),
            option_f64_bits(right.actual_cost_usd),
            option_f64_bits(right.estimated_cost_usd),
        ));
    ordering.then_with(|| {
        serde_json::to_string(&left.metadata)
            .expect("OpenCode usage metadata is serializable")
            .cmp(
                &serde_json::to_string(&right.metadata)
                    .expect("OpenCode usage metadata is serializable"),
            )
    })
}

fn conversation_fingerprint(conversation: &Conversation) -> String {
    let mut hasher = blake3::Hasher::new();
    hasher.update(format!("opencode:{PARSER_REVISION}\0").as_bytes());
    hasher.update(
        &serde_json::to_vec(&(
            &conversation.external_id,
            &conversation.title,
            &conversation.workspace,
            conversation.started_at,
            conversation.ended_at,
            &conversation.messages,
            &conversation.usage,
            &conversation.metadata,
        ))
        .expect("OpenCode normalized conversations are serializable"),
    );
    hasher.finalize().to_hex().to_string()
}

fn legacy_storage_root(root: &Path, recover_orphans: bool) -> Option<PathBuf> {
    let eligible = |storage: &Path| {
        storage.join("session").is_dir() || (recover_orphans && storage.join("message").is_dir())
    };
    if eligible(root) {
        Some(root.to_path_buf())
    } else if eligible(&root.join("storage")) {
        Some(root.join("storage"))
    } else {
        None
    }
}

fn legacy_storage_candidates(root: &Path) -> Vec<PathBuf> {
    let mut candidates = [root.to_path_buf(), root.join("storage")]
        .into_iter()
        .filter(|storage| storage.join("session").is_dir() || storage.join("message").is_dir())
        .collect::<Vec<_>>();
    candidates.sort();
    candidates.dedup();
    candidates
}

fn legacy_session_source_exists(root: &Path, session_id: &str) -> Result<bool> {
    for storage in legacy_storage_candidates(root) {
        // Orphan recovery has no session metadata file, so its durable source
        // is the per-session message directory.
        if storage.join("message").join(session_id).is_dir() {
            return Ok(true);
        }

        let session_dir = storage.join("session");
        if !session_dir.is_dir() {
            continue;
        }
        for entry in WalkDir::new(session_dir).follow_links(true) {
            let entry = entry?;
            if entry.file_type().is_file()
                && entry
                    .path()
                    .extension()
                    .is_some_and(|extension| extension == "json")
                && entry
                    .path()
                    .file_stem()
                    .and_then(|stem| stem.to_str())
                    .is_some_and(|stem| stem == session_id)
            {
                return Ok(true);
            }
        }
    }
    Ok(false)
}

fn inventory_legacy_session_ids(storage_root: &Path) -> Result<(HashSet<String>, bool)> {
    let (sessions, complete) = load_sessions_with_status(&storage_root.join("session"), None)?;
    Ok((sessions.into_keys().collect(), complete))
}

fn scan_legacy_storage(
    storage_root: &Path,
    virtual_root: &Path,
    since_ts: Option<i64>,
    recover_orphans: bool,
    session_filter: Option<&HashSet<String>>,
) -> Result<(Vec<Conversation>, bool)> {
    #[cfg(test)]
    LEGACY_STORE_SCANS.with(|count| count.set(count.get() + 1));
    let session_dir = storage_root.join("session");
    if !session_dir.is_dir() && !recover_orphans {
        return Ok((Vec::new(), true));
    }
    let (mut sessions, mut sessions_complete) = load_sessions_with_status(&session_dir, since_ts)?;
    if recover_orphans {
        let (recovered, recovery_complete) =
            recover_orphan_sessions(&storage_root.join("message"), &sessions)?;
        sessions_complete &= recovery_complete;
        if !recovered.is_empty() {
            tracing::info!(
                agent = Agent::OpenCode.slug(),
                root = %storage_root.display(),
                recovered = recovered.len(),
                environment = RECOVER_ORPHANS_ENV,
                "Recovered orphaned legacy OpenCode message directories"
            );
        }
        for session in recovered {
            sessions.insert(session.id.clone(), session);
        }
    }
    let logical_session_ids = resolve_legacy_logical_session_ids(&sessions);
    if let Some(session_filter) = session_filter {
        sessions.retain(|session_id, _| session_filter.contains(session_id));
    }
    if sessions.is_empty() {
        return Ok((Vec::new(), sessions_complete));
    }
    let (message_map, session_messages, messages_complete) =
        load_messages_with_status(&storage_root.join("message"), &sessions)?;
    let part_dir = storage_root.join("part");
    let session_sources: HashMap<String, Vec<SourceFile>> = sessions
        .iter()
        .map(|(id, session)| {
            let mut files = vec![session.source_file.clone()];
            if let Some(message_ids) = session_messages.get(id) {
                files.extend(
                    message_ids
                        .iter()
                        .filter_map(|id| message_map.get(id))
                        .map(|message| message.source_file.clone()),
                );
            }
            (id.clone(), files)
        })
        .collect();

    let conversations = sessions
        .into_par_iter()
        .map(
            |(session_id, session)| -> Result<(Option<Conversation>, bool)> {
                let mut complete = true;
                let mut messages = Vec::new();
                let usage = session_messages
                    .get(&session_id)
                    .into_iter()
                    .flatten()
                    .filter_map(|message_id| message_map.get(message_id))
                    .filter_map(|metadata| metadata.usage.clone())
                    .collect::<Vec<_>>();
                let mut all_source_files = session_sources
                    .get(&session_id)
                    .cloned()
                    .unwrap_or_default();
                for message_id in session_messages.get(&session_id).into_iter().flatten() {
                    let Some(metadata) = message_map.get(message_id) else {
                        continue;
                    };
                    let message_part_dir = part_dir.join(message_id);
                    let (parts, parts_complete) = load_parts_with_status(&message_part_dir)?;
                    complete &= parts_complete;
                    for part in parts {
                        all_source_files.push(part.source_file.clone());
                        let content = match part.part_type.as_str() {
                            "text" => part
                                .data
                                .get("text")
                                .and_then(Value::as_str)
                                .map(ToOwned::to_owned),
                            "subtask" => part
                                .data
                                .get("prompt")
                                .and_then(Value::as_str)
                                .map(|prompt| format!("[Subtask] {prompt}")),
                            "tool" => part
                                .data
                                .get("name")
                                .and_then(Value::as_str)
                                .map(|name| format!("[Tool: {name}]"))
                                .or_else(|| Some("[Tool: unknown]".to_string())),
                            _ => None,
                        };
                        if let Some(content) = content.filter(|content| !content.trim().is_empty())
                        {
                            messages.push(Message {
                                idx: messages.len(),
                                role: metadata.role.clone(),
                                content,
                                timestamp: metadata.created_at,
                                model: metadata.model.clone(),
                            });
                        }
                    }
                }
                if messages.is_empty() && usage.is_empty() {
                    return Ok((None, complete));
                }
                messages.sort_by_key(|message| message.timestamp);
                for (index, message) in messages.iter_mut().enumerate() {
                    message.idx = index;
                }
                let title = session.title.clone().or_else(|| derive_title(&messages));
                let started_at = messages
                    .iter()
                    .filter_map(|message| message.timestamp)
                    .min()
                    .or(session.created_at);
                let ended_at = messages
                    .iter()
                    .filter_map(|message| message.timestamp)
                    .max()
                    .or(session.updated_at);
                all_source_files.sort_by(|left, right| left.path.cmp(&right.path));
                let fingerprint = format!(
                    "opencode-v{PARSER_REVISION}:{}",
                    source_fingerprint(&all_source_files)
                );
                Ok((
                    Some(Conversation {
                        agent: Agent::OpenCode,
                        external_id: Some(session_id.clone()),
                        title,
                        workspace: session.directory,
                        source_path: database_source_path(
                            virtual_root,
                            Agent::OpenCode,
                            &session_id,
                        ),
                        source_files: all_source_files,
                        source_fingerprint: fingerprint,
                        started_at,
                        ended_at,
                        messages,
                        usage,
                        links: vec![],
                        metadata: ConversationMetadata {
                            logical_session_id: logical_session_ids
                                .get(&session_id)
                                .cloned()
                                .or_else(|| Some(session_id.clone())),
                            parent_external_id: session.parent_id.clone(),
                            record_kind: Some(if session.recovered {
                                "recovered".to_string()
                            } else if session.parent_id.is_some() {
                                "child_agent".to_string()
                            } else {
                                "top_level".to_string()
                            }),
                            // Recovery is deliberately opt-in because these
                            // message-only rows have no authoritative session
                            // parent. Keep them visible, but classify them as
                            // synthetic so `sess usage --exclude-synthetic`
                            // retains its organic-only contract.
                            is_synthetic: session.recovered,
                        },
                        host: crate::model::default_host(),
                        logical_source_key: None,
                        source_digests: Vec::new(),
                    }),
                    complete,
                ))
            },
        )
        .collect::<Result<Vec<_>>>()?;
    let complete = sessions_complete
        && messages_complete
        && conversations.iter().all(|(_, complete)| *complete);
    Ok((
        conversations
            .into_iter()
            .filter_map(|(conversation, _)| conversation)
            .collect(),
        complete,
    ))
}

fn resolve_legacy_logical_session_ids(
    sessions: &HashMap<String, SessionMeta>,
) -> HashMap<String, String> {
    sessions
        .keys()
        .map(|session_id| {
            let mut current = session_id.as_str();
            let mut logical = session_id.clone();
            let mut seen = HashSet::new();
            while seen.insert(current.to_string()) {
                let Some(parent) = sessions
                    .get(current)
                    .and_then(|session| session.parent_id.as_deref())
                else {
                    break;
                };
                logical = parent.to_string();
                current = parent;
            }
            (session_id.clone(), logical)
        })
        .collect()
}

fn recover_orphan_sessions(
    message_root: &Path,
    known_sessions: &HashMap<String, SessionMeta>,
) -> Result<(Vec<SessionMeta>, bool)> {
    if !message_root.is_dir() {
        return Ok((Vec::new(), true));
    }
    let mut recovered = Vec::new();
    let mut complete = true;
    let mut entries = match fs::read_dir(message_root) {
        Ok(entries) => entries
            .filter_map(std::result::Result::ok)
            .collect::<Vec<_>>(),
        Err(error) => return Err(error.into()),
    };
    entries.sort_by_key(|entry| entry.path());
    for entry in entries {
        let directory = entry.path();
        if !directory.is_dir() {
            continue;
        }
        let Some(directory_id) = directory.file_name().and_then(|name| name.to_str()) else {
            continue;
        };
        if known_sessions.contains_key(directory_id) {
            continue;
        }

        let mut message_paths = match fs::read_dir(&directory) {
            Ok(entries) => entries
                .filter_map(std::result::Result::ok)
                .map(|entry| entry.path())
                .filter(|path| {
                    path.is_file()
                        && path
                            .extension()
                            .is_some_and(|extension| extension == "json")
                })
                .collect::<Vec<_>>(),
            Err(error) => {
                complete = false;
                tracing::warn!(
                    agent = Agent::OpenCode.slug(),
                    root = %directory.display(),
                    error = %error,
                    "Failed to inventory an orphaned OpenCode message directory"
                );
                continue;
            }
        };
        message_paths.sort();
        let mut session_id = None;
        let mut created_at: Option<i64> = None;
        let mut updated_at: Option<i64> = None;
        for path in message_paths {
            match parse_message_file(&path) {
                Ok(Some(message)) if message.session_id == directory_id => {
                    session_id.get_or_insert(message.session_id);
                    if let Some(timestamp) = message.created_at {
                        created_at = Some(created_at.map_or(timestamp, |left| left.min(timestamp)));
                        updated_at = Some(updated_at.map_or(timestamp, |left| left.max(timestamp)));
                    }
                }
                Ok(Some(_)) | Ok(None) => {}
                Err(error) => {
                    complete = false;
                    tracing::warn!(
                        agent = Agent::OpenCode.slug(),
                        path = %path.display(),
                        error = %error,
                        "Failed to parse a message while recovering an orphaned OpenCode session"
                    );
                }
            }
        }
        let Some(session_id) = session_id else {
            continue;
        };
        let Some(directory_source) = source_file(&directory) else {
            complete = false;
            continue;
        };
        recovered.push(SessionMeta {
            id: session_id.clone(),
            project_id: "recovered".to_string(),
            directory: None,
            title: Some(format!("Recovered OpenCode session {session_id}")),
            created_at,
            updated_at,
            parent_id: None,
            recovered: true,
            source_file: directory_source,
        });
    }
    Ok((recovered, complete))
}

fn discover_databases(root: &Path) -> Vec<PathBuf> {
    if root.is_file() {
        return is_database_file(root)
            .then(|| root.to_path_buf())
            .into_iter()
            .collect();
    }
    let Ok(entries) = std::fs::read_dir(root) else {
        return Vec::new();
    };
    let mut databases: Vec<_> = entries
        .flatten()
        .map(|entry| entry.path())
        .filter(|path| path.is_file() && is_database_file(path))
        .collect();
    databases.sort();
    databases
}

fn open_read_only(path: &Path) -> Result<Connection> {
    let connection = Connection::open_with_flags(
        path,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )?;
    connection.busy_timeout(std::time::Duration::from_secs(2))?;
    Ok(connection)
}

fn sidecar_path(path: &Path, suffix: &str) -> PathBuf {
    let mut value: OsString = path.as_os_str().to_os_string();
    value.push(suffix);
    PathBuf::from(value)
}

fn database_modified_since(path: &Path, since_ts: Option<i64>) -> bool {
    let wal = sidecar_path(path, "-wal");
    file_modified_since(path, since_ts) || (wal.exists() && file_modified_since(&wal, since_ts))
}

fn database_source_files(path: &Path) -> Result<Vec<SourceFile>> {
    let mut files = Vec::new();
    if let Some(file) = source_file(path) {
        files.push(file);
    }
    if let Some(file) = source_file(&sidecar_path(path, "-wal")) {
        files.push(file);
    }
    if files.is_empty() {
        anyhow::bail!(
            "OpenCode database disappeared during scan: {}",
            path.display()
        );
    }
    Ok(files)
}

fn table_exists(connection: &Connection, table: &str) -> Result<bool> {
    Ok(connection
        .query_row(
            "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ? LIMIT 1",
            [table],
            |_| Ok(()),
        )
        .optional()?
        .is_some())
}

fn session_table(connection: &Connection) -> Result<Option<&'static str>> {
    if table_exists(connection, "session")? {
        Ok(Some("session"))
    } else if table_exists(connection, "session_v2")? {
        Ok(Some("session_v2"))
    } else {
        Ok(None)
    }
}

fn table_columns(connection: &Connection, table: &str) -> Result<HashSet<String>> {
    let mut statement = connection.prepare(&format!("PRAGMA table_info({table})"))?;
    Ok(statement
        .query_map([], |row| row.get::<_, String>(1))?
        .collect::<std::result::Result<HashSet<_>, _>>()?)
}

fn optional_table_column<'a>(columns: &HashSet<String>, name: &'a str) -> &'a str {
    if columns.contains(name) { name } else { "NULL" }
}

fn inventory_database_session_ids(database: &Path) -> Result<HashSet<String>> {
    let connection = open_read_only(database)?;
    let Some(session_table) = session_table(&connection)? else {
        tracing::debug!(
            agent = Agent::OpenCode.slug(),
            database = %database.display(),
            "Ignoring SQLite database without an OpenCode session table"
        );
        return Ok(HashSet::new());
    };
    let columns = table_columns(&connection, session_table)?;
    if !columns.contains("id") {
        anyhow::bail!("unsupported session schema: missing id");
    }
    let mut statement = connection.prepare(&format!("SELECT id FROM {session_table}"))?;
    Ok(statement
        .query_map([], |row| row.get::<_, String>(0))?
        .collect::<std::result::Result<HashSet<_>, _>>()?)
}

fn scan_opencode_database(database: &Path, virtual_root: &Path) -> Result<Vec<Conversation>> {
    scan_opencode_database_matching(database, virtual_root, None)
}

#[cfg(test)]
thread_local! {
    /// Counts batched database scans so targeted-scan tests can assert that
    /// single-copy survivors never enter the shared-session merge pass.
    static BATCHED_DATABASE_SCANS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    /// Counts legacy-store scan calls so tests can assert survivor chunking.
    static LEGACY_STORE_SCANS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

fn scan_opencode_database_matching(
    database: &Path,
    virtual_root: &Path,
    session_filter: Option<&HashSet<String>>,
) -> Result<Vec<Conversation>> {
    #[cfg(test)]
    BATCHED_DATABASE_SCANS.with(|count| count.set(count.get() + 1));
    let mut conversations = Vec::new();
    visit_opencode_database(
        database,
        virtual_root,
        &|id| session_filter.is_none_or(|filter| filter.contains(id)),
        &mut |conversation| {
            conversations.push(conversation);
            Ok(())
        },
    )?;
    Ok(conversations)
}

/// Parse the sessions of one database that `include` accepts, handing each
/// conversation to `visit` as soon as its messages are loaded.
fn visit_opencode_database(
    database: &Path,
    virtual_root: &Path,
    include: &dyn Fn(&str) -> bool,
    visit: &mut dyn FnMut(Conversation) -> Result<()>,
) -> Result<()> {
    let connection = open_read_only(database)?;
    let Some(session_table) = session_table(&connection)? else {
        tracing::debug!(
            agent = Agent::OpenCode.slug(),
            database = %database.display(),
            "Ignoring SQLite database without an OpenCode session table"
        );
        return Ok(());
    };
    let columns = table_columns(&connection, session_table)?;
    for required in ["id", "directory", "title", "time_created", "time_updated"] {
        if !columns.contains(required) {
            anyhow::bail!("unsupported session schema: missing {required}");
        }
    }
    let model = if columns.contains("model") {
        "model"
    } else {
        "NULL"
    };
    let parent_id = optional_table_column(&columns, "parent_id");
    let fork_session_id = optional_table_column(&columns, "fork_session_id");
    let agent = optional_table_column(&columns, "agent");
    let cost = optional_table_column(&columns, "cost");
    let tokens_input = optional_table_column(&columns, "tokens_input");
    let tokens_output = optional_table_column(&columns, "tokens_output");
    let tokens_reasoning = optional_table_column(&columns, "tokens_reasoning");
    let tokens_cache_read = optional_table_column(&columns, "tokens_cache_read");
    let tokens_cache_write = optional_table_column(&columns, "tokens_cache_write");
    let query = format!(
        "SELECT id, directory, title, time_created, time_updated, {model}, \
                {parent_id}, {fork_session_id}, {agent}, \
                {cost}, {tokens_input}, {tokens_output}, {tokens_reasoning}, \
                {tokens_cache_read}, {tokens_cache_write} \
         FROM {session_table} ORDER BY time_created, id"
    );
    let has_v1 = table_exists(&connection, "message")? && table_exists(&connection, "part")?;
    let has_v2 = table_exists(&connection, "session_message")?;
    let source_files = database_source_files(database)?;
    let mut statement = connection.prepare(&query)?;
    let rows = statement
        .query_map([], |row| {
            Ok(DatabaseSession {
                id: row.get(0)?,
                directory: row.get(1)?,
                title: row.get(2)?,
                created_at: row.get(3)?,
                updated_at: row.get(4)?,
                model: row.get(5)?,
                parent_id: row.get(6)?,
                fork_session_id: row.get(7)?,
                agent: row.get(8)?,
                cost: row.get(9)?,
                input_tokens: row.get(10)?,
                output_tokens: row.get(11)?,
                reasoning_tokens: row.get(12)?,
                cache_read_tokens: row.get(13)?,
                cache_write_tokens: row.get(14)?,
            })
        })?
        .collect::<std::result::Result<Vec<_>, _>>()?;
    let logical_session_ids = resolve_database_logical_session_ids(&rows);

    for row in rows {
        let session = row;
        if !include(&session.id) {
            continue;
        }
        let mut messages = Vec::new();
        let mut usage = Vec::new();
        if has_v1 {
            let (v1_messages, v1_usage) = load_v1_messages(&connection, &session)?;
            messages.extend(v1_messages);
            usage.extend(v1_usage);
        }
        if has_v2 {
            let (v2_messages, v2_usage) = load_v2_messages(&connection, &session)?;
            messages.extend(v2_messages);
            usage.extend(v2_usage);
        }
        normalize_messages(&mut messages);
        normalize_usage(&mut usage);
        append_session_usage_residual(&session, &mut usage);
        normalize_usage(&mut usage);
        if messages.is_empty() && usage.is_empty() {
            continue;
        }
        let title = session
            .title
            .clone()
            .filter(|title| !title.trim().is_empty())
            .or_else(|| derive_title(&messages));
        let started_at = messages
            .iter()
            .filter_map(|message| message.timestamp)
            .min()
            .or(Some(session.created_at));
        let ended_at = messages
            .iter()
            .filter_map(|message| message.timestamp)
            .max()
            .or(Some(session.updated_at));
        let fingerprint = database_fingerprint(
            &session,
            title.as_deref(),
            started_at,
            ended_at,
            &messages,
            &usage,
            &ConversationMetadata {
                logical_session_id: logical_session_ids
                    .get(&session.id)
                    .cloned()
                    .or_else(|| Some(session.id.clone())),
                parent_external_id: session
                    .parent_id
                    .clone()
                    .or_else(|| session.fork_session_id.clone()),
                record_kind: Some(if session.parent_id.is_some() {
                    "child_agent".to_string()
                } else if session.fork_session_id.is_some() {
                    "fork".to_string()
                } else {
                    "top_level".to_string()
                }),
                is_synthetic: false,
            },
        )?;
        visit(Conversation {
            agent: Agent::OpenCode,
            external_id: Some(session.id.clone()),
            title,
            workspace: Some(PathBuf::from(&session.directory)),
            source_path: database_source_path(virtual_root, Agent::OpenCode, &session.id),
            source_files: source_files.clone(),
            source_fingerprint: fingerprint,
            started_at,
            ended_at,
            messages,
            usage,
            links: vec![],
            metadata: ConversationMetadata {
                logical_session_id: logical_session_ids
                    .get(&session.id)
                    .cloned()
                    .or_else(|| Some(session.id.clone())),
                parent_external_id: session
                    .parent_id
                    .clone()
                    .or_else(|| session.fork_session_id.clone()),
                record_kind: Some(if session.parent_id.is_some() {
                    "child_agent".to_string()
                } else if session.fork_session_id.is_some() {
                    "fork".to_string()
                } else {
                    "top_level".to_string()
                }),
                is_synthetic: false,
            },
            host: crate::model::default_host(),
            logical_source_key: None,
            source_digests: Vec::new(),
        })?;
    }
    Ok(())
}

struct DatabaseSession {
    id: String,
    directory: String,
    title: Option<String>,
    created_at: i64,
    updated_at: i64,
    model: Option<String>,
    parent_id: Option<String>,
    fork_session_id: Option<String>,
    agent: Option<String>,
    cost: Option<f64>,
    input_tokens: Option<i64>,
    output_tokens: Option<i64>,
    reasoning_tokens: Option<i64>,
    cache_read_tokens: Option<i64>,
    cache_write_tokens: Option<i64>,
}

fn resolve_database_logical_session_ids(sessions: &[DatabaseSession]) -> HashMap<String, String> {
    let parents = sessions
        .iter()
        .map(|session| {
            (
                session.id.as_str(),
                session
                    .parent_id
                    .as_deref()
                    .or(session.fork_session_id.as_deref()),
            )
        })
        .collect::<HashMap<_, _>>();
    sessions
        .iter()
        .map(|session| {
            let mut current = session.id.as_str();
            let mut logical = session.id.clone();
            let mut seen = HashSet::new();
            while seen.insert(current) {
                let Some(parent) = parents.get(current).copied().flatten() else {
                    break;
                };
                logical = parent.to_string();
                current = parent;
            }
            (session.id.clone(), logical)
        })
        .collect()
}

fn append_session_usage_residual(session: &DatabaseSession, usage: &mut Vec<UsageRecord>) {
    let nonnegative = |value: Option<i64>| value.unwrap_or_default().max(0) as u64;
    let input = nonnegative(session.input_tokens);
    let visible_output = nonnegative(session.output_tokens);
    let reasoning = nonnegative(session.reasoning_tokens);
    let output = visible_output.saturating_add(reasoning);
    let cache_read = nonnegative(session.cache_read_tokens);
    let cache_write = nonnegative(session.cache_write_tokens);
    let aggregate_total = input
        .saturating_add(output)
        .saturating_add(cache_read)
        .saturating_add(cache_write);
    let aggregate_cost = session.cost.filter(|cost| cost.is_finite() && *cost > 0.0);
    if aggregate_total == 0 && aggregate_cost.is_none() {
        return;
    }

    let sum = |value: fn(&UsageRecord) -> u64| {
        usage
            .iter()
            .fold(0_u64, |total, row| total.saturating_add(value(row)))
    };
    let projected_input = sum(|row| row.input_tokens);
    let projected_output = sum(|row| row.output_tokens);
    let projected_reasoning = sum(|row| row.reasoning_tokens);
    let projected_cache_read = sum(|row| row.cache_read_tokens);
    let projected_cache_write = sum(|row| row.cache_write_tokens);
    let projected_total = sum(|row| row.total_tokens);
    let projected_cost = usage
        .iter()
        .filter_map(|row| row.actual_cost_usd.or(row.estimated_cost_usd))
        .filter(|cost| cost.is_finite() && *cost > 0.0)
        .sum::<f64>();

    let residual_cost = aggregate_cost
        .map(|cost| (cost - projected_cost).max(0.0))
        .filter(|cost| *cost > f64::EPSILON);
    let residual_total = aggregate_total.saturating_sub(projected_total);
    let mut residual = UsageRecord {
        // These are authoritative session aggregates, not event-exact rows.
        timestamp: None,
        provider: parse_provider(session.model.as_deref()),
        model: parse_model(session.model.as_deref()),
        source_event_id: Some(format!("opencode-session-aggregate:{}", session.id)),
        api_calls: 0,
        input_tokens: input.saturating_sub(projected_input),
        output_tokens: output.saturating_sub(projected_output),
        cache_read_tokens: cache_read.saturating_sub(projected_cache_read),
        cache_write_tokens: cache_write.saturating_sub(projected_cache_write),
        reasoning_tokens: reasoning.saturating_sub(projected_reasoning),
        total_tokens: residual_total,
        actual_cost_usd: None,
        estimated_cost_usd: residual_cost,
        metadata: UsageMetadata {
            interval_start: Some(session.created_at),
            interval_end: Some(session.updated_at),
            grain: UsageGrain::SessionAggregate,
            model_variant: parse_model_variant(session.model.as_deref()),
            task: session.agent.clone(),
            reported_total_tokens: Some(aggregate_total),
            component_total_tokens: Some(residual_total),
            token_semantics: Some(OPENCODE_SESSION_TOKEN_SEMANTICS.to_string()),
            cost_source: residual_cost.map(|_| "opencode.session.cost".to_string()),
            ..UsageMetadata::default()
        },
    };
    residual.enrich_metadata();
    if residual.has_usage() {
        usage.push(residual);
    }
}

fn load_v1_messages(
    connection: &Connection,
    session: &DatabaseSession,
) -> Result<(Vec<Message>, Vec<UsageRecord>)> {
    let mut statement = connection.prepare(
        "SELECT m.id, m.time_created, m.data, p.data \
         FROM message m LEFT JOIN part p ON p.message_id = m.id \
         WHERE m.session_id = ? ORDER BY m.time_created, m.id, p.time_created, p.id",
    )?;
    let rows = statement.query_map([&session.id], |row| {
        Ok((
            row.get::<_, String>(0)?,
            row.get::<_, i64>(1)?,
            row.get::<_, String>(2)?,
            row.get::<_, Option<String>>(3)?,
        ))
    })?;
    let fallback_model = parse_model(session.model.as_deref());
    let fallback_provider = parse_provider(session.model.as_deref());
    let fallback_variant = parse_model_variant(session.model.as_deref());
    let mut messages = Vec::new();
    let mut usage = Vec::new();
    let mut usage_messages = HashSet::new();
    for row in rows {
        let (message_id, created_at, message_json, part_json) = row?;
        let message_data: Value = serde_json::from_str(&message_json)?;
        let role = message_data
            .get("role")
            .and_then(Value::as_str)
            .and_then(crate::connectors::parse_role)
            .unwrap_or(Role::User);
        let model = message_model(&message_data).or_else(|| fallback_model.clone());
        let timestamp = message_data
            .pointer("/time/created")
            .and_then(Value::as_i64)
            .or(Some(created_at));
        if role == Role::Assistant
            && usage_messages.insert(message_id.clone())
            && let Some(record) = opencode_usage_record(
                &message_data,
                timestamp,
                fallback_provider.clone(),
                fallback_model.clone(),
                fallback_variant.clone(),
                session.agent.clone(),
                Some(opencode_usage_event_id(&session.id, &message_id)),
            )
        {
            usage.push(record);
        }
        let Some(part_json) = part_json else {
            continue;
        };
        let part: Value = serde_json::from_str(&part_json)?;
        let part_type = part.get("type").and_then(Value::as_str).unwrap_or("");
        let normalized = match part_type {
            "text" => part
                .get("text")
                .and_then(Value::as_str)
                .map(|text| (role.clone(), text.to_string())),
            "subtask" => part
                .get("prompt")
                .and_then(Value::as_str)
                .map(|prompt| (role.clone(), format!("[Subtask] {prompt}"))),
            "tool" => Some((Role::Tool, format_opencode_tool(&part))),
            "file" => Some((role.clone(), format_opencode_file(&part))),
            "patch" => Some((Role::Tool, format_opencode_patch(&part))),
            "compaction" => Some((Role::System, "[Compaction]".to_string())),
            _ => None,
        };
        if let Some((role, content)) = normalized.filter(|(_, content)| !content.trim().is_empty())
        {
            messages.push(Message {
                idx: messages.len(),
                role,
                content,
                timestamp,
                model,
            });
        }
    }
    Ok((messages, usage))
}

fn load_v2_messages(
    connection: &Connection,
    session: &DatabaseSession,
) -> Result<(Vec<Message>, Vec<UsageRecord>)> {
    let mut statement = connection.prepare(
        "SELECT id, type, time_created, data FROM session_message \
         WHERE session_id = ? ORDER BY seq, id",
    )?;
    let rows = statement.query_map([&session.id], |row| {
        Ok((
            row.get::<_, String>(0)?,
            row.get::<_, String>(1)?,
            row.get::<_, i64>(2)?,
            row.get::<_, String>(3)?,
        ))
    })?;
    let fallback_model = parse_model(session.model.as_deref());
    let fallback_provider = parse_provider(session.model.as_deref());
    let fallback_variant = parse_model_variant(session.model.as_deref());
    let mut messages = Vec::new();
    let mut usage = Vec::new();
    for row in rows {
        let (message_id, message_type, created_at, raw_data) = row?;
        let data: Value = serde_json::from_str(&raw_data)?;
        let timestamp = data
            .pointer("/time/created")
            .and_then(Value::as_i64)
            .or(Some(created_at));
        match message_type.as_str() {
            "user" => {
                let content = format_v2_user_message(&data);
                push_message(
                    &mut messages,
                    Role::User,
                    &content,
                    timestamp,
                    fallback_model.clone(),
                );
            }
            "synthetic" => push_message(
                &mut messages,
                Role::System,
                data.get("text").and_then(Value::as_str).unwrap_or(""),
                timestamp,
                fallback_model.clone(),
            ),
            "system" => push_message(
                &mut messages,
                Role::System,
                data.get("text").and_then(Value::as_str).unwrap_or(""),
                timestamp,
                fallback_model.clone(),
            ),
            "skill" => {
                let name = data
                    .get("name")
                    .and_then(Value::as_str)
                    .unwrap_or("unknown");
                let text = data.get("text").and_then(Value::as_str).unwrap_or("");
                push_message(
                    &mut messages,
                    Role::System,
                    &format!("[Skill: {name}]\n{text}"),
                    timestamp,
                    fallback_model.clone(),
                );
            }
            "shell" => {
                let command = data.get("command").and_then(Value::as_str).unwrap_or("");
                let output = data.get("output").map(json_value_text).unwrap_or_default();
                push_message(
                    &mut messages,
                    Role::Tool,
                    &format!("[Shell]\nCommand: {command}\nOutput: {output}"),
                    timestamp,
                    fallback_model.clone(),
                );
            }
            "compaction" => {
                let summary = data.get("summary").and_then(Value::as_str).unwrap_or("");
                let recent = data.get("recent").and_then(Value::as_str).unwrap_or("");
                push_message(
                    &mut messages,
                    Role::System,
                    &format!("[Compaction summary]\n{summary}\n{recent}"),
                    timestamp,
                    fallback_model.clone(),
                );
            }
            "assistant" => {
                let model = message_model(&data).or_else(|| fallback_model.clone());
                if let Some(record) = opencode_usage_record(
                    &data,
                    timestamp,
                    fallback_provider.clone(),
                    fallback_model.clone(),
                    fallback_variant.clone(),
                    session.agent.clone(),
                    Some(opencode_usage_event_id(&session.id, &message_id)),
                ) {
                    usage.push(record);
                } else if let Some(record) = opencode_failed_request_record(
                    &data,
                    timestamp,
                    fallback_provider.clone(),
                    fallback_model.clone(),
                    fallback_variant.clone(),
                    session.agent.clone(),
                    Some(opencode_usage_event_id(&session.id, &message_id)),
                ) {
                    usage.push(record);
                }
                let before = messages.len();
                for content in data
                    .get("content")
                    .and_then(Value::as_array)
                    .into_iter()
                    .flatten()
                {
                    match content.get("type").and_then(Value::as_str) {
                        Some("text") => push_message(
                            &mut messages,
                            Role::Assistant,
                            content.get("text").and_then(Value::as_str).unwrap_or(""),
                            timestamp,
                            model.clone(),
                        ),
                        Some("tool") => {
                            let text = format_opencode_tool(content);
                            push_message(
                                &mut messages,
                                Role::Tool,
                                &text,
                                timestamp,
                                model.clone(),
                            );
                        }
                        Some("file") => {
                            let text = format_opencode_file(content);
                            push_message(
                                &mut messages,
                                Role::Assistant,
                                &text,
                                timestamp,
                                model.clone(),
                            );
                        }
                        Some("patch") => {
                            let text = format_opencode_patch(content);
                            push_message(
                                &mut messages,
                                Role::Tool,
                                &text,
                                timestamp,
                                model.clone(),
                            );
                        }
                        _ => {}
                    }
                }
                if messages.len() == before
                    && let Some(error) = data.get("error")
                {
                    push_message(
                        &mut messages,
                        Role::Assistant,
                        &format!("[Assistant error] {}", json_value_text(error)),
                        timestamp,
                        model,
                    );
                }
            }
            _ => {}
        }
    }
    Ok((messages, usage))
}

fn push_message(
    messages: &mut Vec<Message>,
    role: Role,
    content: &str,
    timestamp: Option<i64>,
    model: Option<String>,
) {
    if content.trim().is_empty() {
        return;
    }
    messages.push(Message {
        idx: messages.len(),
        role,
        content: content.to_string(),
        timestamp,
        model,
    });
}

fn format_opencode_tool(value: &Value) -> String {
    let name = value
        .get("name")
        .or_else(|| value.get("tool"))
        .and_then(Value::as_str)
        .unwrap_or("unknown");
    let state = value.get("state").unwrap_or(&Value::Null);
    let mut sections = vec![format!("[Tool: {name}]")];
    if let Some(input) = state.get("input").filter(|value| !value.is_null()) {
        sections.push(format!("Input: {}", json_value_text(input)));
    }
    if let Some(output) = state
        .get("output")
        .or_else(|| state.get("result"))
        .filter(|value| !value.is_null())
    {
        sections.push(format!("Output: {}", json_value_text(output)));
    } else if let Some(content) = state.get("content").filter(|value| !value.is_null()) {
        let text = flatten_json_content(content);
        sections.push(format!(
            "Output: {}",
            if text.is_empty() {
                json_value_text(content)
            } else {
                text
            }
        ));
    } else if let Some(structured) = state.get("structured").filter(|value| !value.is_null()) {
        sections.push(format!("Output: {}", json_value_text(structured)));
    } else if let Some(error) = state.get("error").filter(|value| !value.is_null()) {
        sections.push(format!("Error: {}", json_value_text(error)));
    }
    sections.join("\n")
}

fn format_v2_user_message(data: &Value) -> String {
    let mut sections = Vec::new();
    if let Some(text) = data.get("text").and_then(Value::as_str)
        && !text.trim().is_empty()
    {
        sections.push(text.to_string());
    }
    sections.extend(
        data.get("files")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
            .map(format_opencode_file),
    );
    sections.join("\n")
}

fn format_opencode_file(value: &Value) -> String {
    let name = value
        .get("filename")
        .or_else(|| value.get("name"))
        .or_else(|| value.pointer("/source/path"))
        .or_else(|| value.get("url"))
        .and_then(Value::as_str)
        .unwrap_or("unnamed");
    let mime = value.get("mime").and_then(Value::as_str);
    let mut sections = vec![match mime {
        Some(mime) => format!("[Attachment: {name} ({mime})]"),
        None => format!("[Attachment: {name}]"),
    }];
    if let Some(reference) = value.pointer("/source/text/value").and_then(Value::as_str)
        && !reference.trim().is_empty()
    {
        sections.push(reference.to_string());
    }
    if mime.is_some_and(|mime| mime.starts_with("text/") || mime == "application/json")
        && let Some(encoded) = value.get("data").and_then(Value::as_str)
        && let Ok(bytes) = base64::engine::general_purpose::STANDARD.decode(encoded)
        && let Ok(text) = String::from_utf8(bytes)
        && !text.trim().is_empty()
    {
        sections.push(text);
    }
    sections.join("\n")
}

fn format_opencode_patch(value: &Value) -> String {
    let files = value
        .get("files")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .map(json_value_text)
        .collect::<Vec<_>>();
    if files.is_empty() {
        "[Patch]".to_string()
    } else {
        format!("[Patch]\n{}", files.join("\n"))
    }
}

fn json_value_text(value: &Value) -> String {
    value
        .as_str()
        .map(ToOwned::to_owned)
        .unwrap_or_else(|| value.to_string())
}

fn opencode_usage_record(
    data: &Value,
    timestamp: Option<i64>,
    fallback_provider: Option<String>,
    fallback_model: Option<String>,
    fallback_variant: Option<String>,
    fallback_task: Option<String>,
    source_event_id: Option<String>,
) -> Option<UsageRecord> {
    let tokens = data.get("tokens").or_else(|| data.get("usage"))?;
    let input = json_u64(tokens, &["/input", "/input_tokens"]);
    let visible_output = json_u64(tokens, &["/output", "/output_tokens"]);
    let reasoning = json_u64(tokens, &["/reasoning", "/reasoning_tokens"]);
    let output = visible_output.saturating_add(reasoning);
    let cache_read = json_u64(tokens, &["/cache/read", "/cacheRead"]);
    let cache_write = json_u64(tokens, &["/cache/write", "/cacheWrite"]);
    let reported_total = optional_json_token_total(tokens);
    let estimated_cost_usd = json_f64(data, &["/cost", "/cost/total", "/cost_usd"]);
    let component_total = input
        .saturating_add(output)
        .saturating_add(cache_read)
        .saturating_add(cache_write);
    let mut record = UsageRecord {
        timestamp,
        provider: data
            .pointer("/model/providerID")
            .or_else(|| data.get("providerID"))
            .and_then(Value::as_str)
            .map(str::to_owned)
            .or(fallback_provider),
        model: message_model(data).or(fallback_model),
        source_event_id,
        api_calls: 1,
        input_tokens: input,
        output_tokens: output,
        cache_read_tokens: cache_read,
        cache_write_tokens: cache_write,
        reasoning_tokens: reasoning,
        total_tokens: normalized_token_total(
            reported_total.unwrap_or_default(),
            input,
            output,
            cache_read,
            cache_write,
        ),
        actual_cost_usd: None,
        estimated_cost_usd,
        metadata: UsageMetadata {
            model_variant: message_model_variant(data).or(fallback_variant),
            task: data
                .get("agent")
                .and_then(Value::as_str)
                .map(str::to_owned)
                .or(fallback_task),
            request_attempts: 1,
            reported_total_tokens: reported_total,
            component_total_tokens: Some(component_total),
            token_semantics: Some(OPENCODE_EVENT_TOKEN_SEMANTICS.to_string()),
            cost_status: estimated_cost_usd
                .filter(|cost| cost.abs() <= f64::EPSILON)
                .map(|_| "source_reported_zero".to_string()),
            cost_source: estimated_cost_usd.map(|_| "opencode.message.cost".to_string()),
            ..UsageMetadata::default()
        },
    };
    record.enrich_metadata();
    record.has_usage().then_some(record)
}

fn opencode_failed_request_record(
    data: &Value,
    timestamp: Option<i64>,
    fallback_provider: Option<String>,
    fallback_model: Option<String>,
    fallback_variant: Option<String>,
    fallback_task: Option<String>,
    source_event_id: Option<String>,
) -> Option<UsageRecord> {
    data.get("error").filter(|error| !error.is_null())?;
    let mut record = UsageRecord {
        timestamp,
        provider: data
            .pointer("/model/providerID")
            .or_else(|| data.get("providerID"))
            .and_then(Value::as_str)
            .map(str::to_owned)
            .or(fallback_provider),
        model: message_model(data).or(fallback_model),
        source_event_id,
        metadata: UsageMetadata {
            model_variant: message_model_variant(data).or(fallback_variant),
            task: data
                .get("agent")
                .and_then(Value::as_str)
                .map(str::to_owned)
                .or(fallback_task),
            request_attempts: 1,
            component_total_tokens: Some(0),
            token_semantics: Some(OPENCODE_EVENT_TOKEN_SEMANTICS.to_string()),
            cost_status: Some("unknown".to_string()),
            ..UsageMetadata::default()
        },
        ..UsageRecord::default()
    };
    record.enrich_metadata();
    Some(record)
}

fn optional_json_token_total(tokens: &Value) -> Option<u64> {
    ["/total", "/totalTokens", "/total_tokens"]
        .into_iter()
        .find_map(|pointer| {
            let value = tokens.pointer(pointer)?;
            value
                .as_u64()
                .or_else(|| value.as_i64().and_then(|number| number.try_into().ok()))
        })
}

fn opencode_usage_event_id(session_id: &str, message_id: &str) -> String {
    format!("opencode-message:{session_id}:{message_id}")
}

fn parse_model(raw: Option<&str>) -> Option<String> {
    let raw = raw?.trim();
    if raw.is_empty() {
        return None;
    }
    serde_json::from_str::<Value>(raw)
        .ok()
        .and_then(|value| message_model(&value))
        .or_else(|| Some(raw.to_string()))
}

fn parse_provider(raw: Option<&str>) -> Option<String> {
    let raw = raw?.trim();
    if raw.is_empty() {
        return None;
    }
    serde_json::from_str::<Value>(raw).ok().and_then(|value| {
        value
            .get("providerID")
            .or_else(|| value.pointer("/model/providerID"))
            .and_then(Value::as_str)
            .map(str::to_owned)
    })
}

fn parse_model_variant(raw: Option<&str>) -> Option<String> {
    let raw = raw?.trim();
    if raw.is_empty() {
        return None;
    }
    serde_json::from_str::<Value>(raw)
        .ok()
        .and_then(|value| message_model_variant(&value))
}

fn message_model(data: &Value) -> Option<String> {
    data.pointer("/model/id")
        .or_else(|| data.pointer("/model/modelID"))
        .or_else(|| data.get("modelID"))
        .and_then(Value::as_str)
        .map(ToOwned::to_owned)
}

fn message_model_variant(data: &Value) -> Option<String> {
    data.pointer("/model/variant")
        .or_else(|| data.get("variant"))
        .and_then(Value::as_str)
        .map(str::to_owned)
}

fn derive_title(messages: &[Message]) -> Option<String> {
    messages
        .iter()
        .find(|message| message.role == Role::User)
        .map(|message| message.content.clone())
}

fn database_fingerprint(
    session: &DatabaseSession,
    title: Option<&str>,
    started_at: Option<i64>,
    ended_at: Option<i64>,
    messages: &[Message],
    usage: &[UsageRecord],
    metadata: &ConversationMetadata,
) -> Result<String> {
    let mut hasher = blake3::Hasher::new();
    hasher.update(format!("opencode:{PARSER_REVISION}\0").as_bytes());
    hasher.update(
        serde_json::to_string(&(
            &session.id,
            &session.directory,
            title,
            started_at,
            ended_at,
            messages,
            usage,
            metadata,
        ))?
        .as_bytes(),
    );
    Ok(hasher.finalize().to_hex().to_string())
}

#[derive(Debug, Clone)]
struct SessionMeta {
    id: String,
    project_id: String,
    directory: Option<PathBuf>,
    title: Option<String>,
    created_at: Option<i64>,
    updated_at: Option<i64>,
    parent_id: Option<String>,
    recovered: bool,
    source_file: SourceFile,
}

#[derive(Debug, Clone)]
struct MessageMeta {
    id: String,
    session_id: String,
    role: Role,
    created_at: Option<i64>,
    model: Option<String>,
    usage: Option<UsageRecord>,
    source_file: SourceFile,
}

#[derive(Debug, Clone)]
struct PartMeta {
    id: String,
    message_id: String,
    part_type: String,
    data: Value,
    source_file: SourceFile,
}

#[cfg(test)]
fn load_sessions(
    session_dir: &Path,
    since_ts: Option<i64>,
) -> Result<HashMap<String, SessionMeta>> {
    Ok(load_sessions_with_status(session_dir, since_ts)?.0)
}

fn load_sessions_with_status(
    session_dir: &Path,
    since_ts: Option<i64>,
) -> Result<(HashMap<String, SessionMeta>, bool)> {
    let mut sessions = HashMap::new();
    let mut complete = true;

    if !session_dir.is_dir() {
        return Ok((sessions, true));
    }

    for entry in WalkDir::new(session_dir).follow_links(true) {
        let entry = match entry {
            Ok(entry) => entry,
            Err(error) => {
                complete = false;
                tracing::warn!(
                    root = %session_dir.display(),
                    error = %error,
                    "Failed to traverse OpenCode session storage"
                );
                continue;
            }
        };
        if !entry.file_type().is_file()
            || entry
                .path()
                .extension()
                .is_none_or(|extension| extension != "json")
        {
            continue;
        }
        let path = entry.path();

        if !file_modified_since(path, since_ts) {
            continue;
        }

        match parse_session_file(path) {
            Ok(Some(session)) => {
                sessions.insert(session.id.clone(), session);
            }
            Ok(None) => {}
            Err(e) => {
                tracing::warn!("Failed to parse session file {}: {}", path.display(), e);
                complete = false;
            }
        }
    }

    Ok((sessions, complete))
}

#[derive(Deserialize)]
struct SessionJson {
    id: String,
    #[serde(rename = "projectID")]
    project_id: String,
    #[serde(default)]
    directory: Option<String>,
    #[serde(default)]
    title: Option<String>,
    #[serde(default)]
    time: Option<SessionTime>,
    #[serde(default, rename = "parentID")]
    parent_id: Option<String>,
}

#[derive(Deserialize)]
struct SessionTime {
    #[serde(default)]
    created: Option<i64>,
    #[serde(default)]
    updated: Option<i64>,
}

fn parse_session_file(path: &Path) -> Result<Option<SessionMeta>> {
    let content =
        fs::read_to_string(path).with_context(|| format!("Failed to read {}", path.display()))?;

    let data: SessionJson = serde_json::from_str(&content)
        .with_context(|| format!("Failed to parse {}", path.display()))?;

    let source_file = source_file(path)
        .with_context(|| format!("Failed to get source file info for {}", path.display()))?;

    Ok(Some(SessionMeta {
        id: data.id,
        project_id: data.project_id,
        directory: data.directory.map(PathBuf::from),
        title: data.title,
        created_at: data.time.as_ref().and_then(|t| t.created),
        updated_at: data.time.as_ref().and_then(|t| t.updated),
        parent_id: data.parent_id,
        recovered: false,
        source_file,
    }))
}

type MessageLoad = (
    HashMap<String, MessageMeta>,
    HashMap<String, Vec<String>>,
    bool,
);

fn load_messages_with_status(
    message_dir: &Path,
    sessions: &HashMap<String, SessionMeta>,
) -> Result<MessageLoad> {
    let mut message_map = HashMap::new();
    let mut session_messages: HashMap<String, Vec<String>> = HashMap::new();
    let mut complete = true;

    // Only scan message directories for sessions we know about
    for session_id in sessions.keys() {
        let session_msg_dir = message_dir.join(session_id);
        if !session_msg_dir.exists() {
            continue;
        }

        for entry in fs::read_dir(&session_msg_dir)? {
            let entry = entry?;
            let path = entry.path();

            if !path.is_file() || path.extension().map(|e| e != "json").unwrap_or(true) {
                continue;
            }

            match parse_message_file(&path) {
                Ok(Some(msg)) => {
                    let msg_id = msg.id.clone();
                    session_messages
                        .entry(session_id.clone())
                        .or_default()
                        .push(msg_id.clone());
                    message_map.insert(msg_id, msg);
                }
                Ok(None) => {}
                Err(e) => {
                    tracing::warn!("Failed to parse message file {}: {}", path.display(), e);
                    complete = false;
                }
            }
        }
    }

    Ok((message_map, session_messages, complete))
}

#[derive(Deserialize)]
struct MessageJson {
    id: String,
    #[serde(rename = "sessionID")]
    session_id: String,
    role: String,
    #[serde(default)]
    time: Option<MessageTime>,
}

#[derive(Deserialize)]
struct MessageTime {
    #[serde(default)]
    created: Option<i64>,
}

fn parse_message_file(path: &Path) -> Result<Option<MessageMeta>> {
    let content =
        fs::read_to_string(path).with_context(|| format!("Failed to read {}", path.display()))?;

    let raw: Value = serde_json::from_str(&content)
        .with_context(|| format!("Failed to parse {}", path.display()))?;
    let data: MessageJson = serde_json::from_value(raw.clone())
        .with_context(|| format!("Failed to parse {}", path.display()))?;

    let source_file = source_file(path)
        .with_context(|| format!("Failed to get source file info for {}", path.display()))?;

    let role = match data.role.to_lowercase().as_str() {
        "user" => Role::User,
        "assistant" => Role::Assistant,
        "tool" => Role::Tool,
        "system" => Role::System,
        _ => Role::User, // Default to user for unknown roles
    };

    let timestamp = data.time.as_ref().and_then(|t| t.created);
    let model = message_model(&raw);
    let usage = (role == Role::Assistant)
        .then(|| {
            opencode_usage_record(
                &raw,
                timestamp,
                None,
                model.clone(),
                None,
                None,
                Some(opencode_usage_event_id(&data.session_id, &data.id)),
            )
        })
        .flatten();

    Ok(Some(MessageMeta {
        id: data.id,
        session_id: data.session_id,
        role,
        created_at: timestamp,
        model,
        usage,
        source_file,
    }))
}

#[cfg(test)]
fn load_parts(part_dir: &Path) -> Result<Vec<PartMeta>> {
    Ok(load_parts_with_status(part_dir)?.0)
}

fn load_parts_with_status(part_dir: &Path) -> Result<(Vec<PartMeta>, bool)> {
    let mut parts = Vec::new();
    let mut complete = true;

    if !part_dir.is_dir() {
        return Ok((parts, true));
    }

    for entry in fs::read_dir(part_dir)? {
        let entry = entry?;
        let path = entry.path();

        if !path.is_file() || path.extension().map(|e| e != "json").unwrap_or(true) {
            continue;
        }

        match parse_part_file(&path) {
            Ok(Some(part)) => {
                parts.push(part);
            }
            Ok(None) => {}
            Err(e) => {
                tracing::warn!("Failed to parse part file {}: {}", path.display(), e);
                complete = false;
            }
        }
    }

    // Sort parts by ID for stable ordering
    parts.sort_by(|a, b| a.id.cmp(&b.id));

    Ok((parts, complete))
}

#[derive(Deserialize)]
struct PartJson {
    id: String,
    #[serde(rename = "messageID")]
    message_id: String,
    #[serde(rename = "type")]
    part_type: String,
    #[serde(flatten)]
    data: Value,
}

fn parse_part_file(path: &Path) -> Result<Option<PartMeta>> {
    let content =
        fs::read_to_string(path).with_context(|| format!("Failed to read {}", path.display()))?;

    let data: PartJson = parse_json_repairing_surrogates(&content)
        .with_context(|| format!("Failed to parse {}", path.display()))?;

    let source_file = source_file(path)
        .with_context(|| format!("Failed to get source file info for {}", path.display()))?;

    Ok(Some(PartMeta {
        id: data.id,
        message_id: data.message_id,
        part_type: data.part_type,
        data: data.data,
        source_file,
    }))
}

fn parse_json_repairing_surrogates<T: DeserializeOwned>(content: &str) -> serde_json::Result<T> {
    match serde_json::from_str(content) {
        Ok(value) => Ok(value),
        Err(original_error) => {
            let repaired = replace_unpaired_surrogates(content);
            serde_json::from_str(&repaired).map_err(|_| original_error)
        }
    }
}

fn replace_unpaired_surrogates(content: &str) -> String {
    let bytes = content.as_bytes();
    let mut output = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        if bytes.get(index..index + 2) == Some(br"\\") {
            output.extend_from_slice(br"\\");
            index += 2;
            continue;
        }
        let Some(codepoint) = unicode_escape_at(bytes, index) else {
            output.push(bytes[index]);
            index += 1;
            continue;
        };
        if (0xD800..=0xDBFF).contains(&codepoint)
            && unicode_escape_at(bytes, index + 6)
                .is_some_and(|next| (0xDC00..=0xDFFF).contains(&next))
        {
            output.extend_from_slice(&bytes[index..index + 12]);
            index += 12;
        } else if (0xD800..=0xDFFF).contains(&codepoint) {
            output.extend_from_slice(br"\uFFFD");
            index += 6;
        } else {
            output.extend_from_slice(&bytes[index..index + 6]);
            index += 6;
        }
    }
    String::from_utf8(output).expect("repair preserves UTF-8")
}

fn unicode_escape_at(bytes: &[u8], index: usize) -> Option<u16> {
    let escape = bytes.get(index..index + 6)?;
    if &escape[..2] != br"\u" {
        return None;
    }
    std::str::from_utf8(&escape[2..])
        .ok()
        .and_then(|digits| u16::from_str_radix(digits, 16).ok())
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    /// Helper to create a full OpenCode storage tree for testing.
    fn create_opencode_tree(base: &Path) {
        let session_dir = base.join("session").join("proj1");
        let message_dir = base.join("message").join("sess1");
        let part_dir_msg1 = base.join("part").join("msg1");
        let part_dir_msg2 = base.join("part").join("msg2");

        fs::create_dir_all(&session_dir).unwrap();
        fs::create_dir_all(&message_dir).unwrap();
        fs::create_dir_all(&part_dir_msg1).unwrap();
        fs::create_dir_all(&part_dir_msg2).unwrap();

        // Session file
        fs::write(
            session_dir.join("sess1.json"),
            r#"{
                "id": "sess1",
                "projectID": "proj1",
                "directory": "/home/user/myproject",
                "title": "Test Session",
                "time": {"created": 1705312800000, "updated": 1705312900000}
            }"#,
        )
        .unwrap();

        // Message files
        fs::write(
            message_dir.join("msg1.json"),
            r#"{
                "id": "msg1",
                "sessionID": "sess1",
                "role": "user",
                "time": {"created": 1705312800000},
                "model": {"modelID": "gpt-4"}
            }"#,
        )
        .unwrap();

        fs::write(
            message_dir.join("msg2.json"),
            r#"{
                "id": "msg2",
                "sessionID": "sess1",
                "role": "assistant",
                "time": {"created": 1705312805000},
                "model": {"modelID": "gpt-4"}
            }"#,
        )
        .unwrap();

        // Part files
        fs::write(
            part_dir_msg1.join("part1.json"),
            r#"{
                "id": "part1",
                "messageID": "msg1",
                "type": "text",
                "text": "Hello, can you help me?"
            }"#,
        )
        .unwrap();

        fs::write(
            part_dir_msg2.join("part2.json"),
            r#"{
                "id": "part2",
                "messageID": "msg2",
                "type": "text",
                "text": "Sure, I can help!"
            }"#,
        )
        .unwrap();
    }

    #[test]
    fn test_parse_session_file() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("sess1.json");
        fs::write(
            &path,
            r#"{
                "id": "sess1",
                "projectID": "proj1",
                "directory": "/test/project",
                "title": "My Session",
                "parentID": "parent-session",
                "time": {"created": 1705312800000, "updated": 1705312900000}
            }"#,
        )
        .unwrap();

        let session = parse_session_file(&path).unwrap().unwrap();
        assert_eq!(session.id, "sess1");
        assert_eq!(session.project_id, "proj1");
        assert_eq!(session.directory, Some(PathBuf::from("/test/project")));
        assert_eq!(session.title, Some("My Session".to_string()));
        assert_eq!(session.created_at, Some(1705312800000));
        assert_eq!(session.updated_at, Some(1705312900000));
        assert_eq!(session.parent_id.as_deref(), Some("parent-session"));
        assert!(!session.recovered);
    }

    #[test]
    fn test_parse_session_file_minimal() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("sess2.json");
        fs::write(&path, r#"{"id": "sess2", "projectID": "proj1"}"#).unwrap();

        let session = parse_session_file(&path).unwrap().unwrap();
        assert_eq!(session.id, "sess2");
        assert!(session.directory.is_none());
        assert!(session.title.is_none());
        assert!(session.created_at.is_none());
    }

    #[test]
    fn test_parse_message_file() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("msg1.json");
        fs::write(
            &path,
            r#"{
                "id": "msg1",
                "sessionID": "sess1",
                "role": "assistant",
                "time": {"created": 1705312800000},
                "model": {"modelID": "claude-3-opus"}
            }"#,
        )
        .unwrap();

        let msg = parse_message_file(&path).unwrap().unwrap();
        assert_eq!(msg.id, "msg1");
        assert_eq!(msg.session_id, "sess1");
        assert_eq!(msg.role, Role::Assistant);
        assert_eq!(msg.created_at, Some(1705312800000));
        assert_eq!(msg.model, Some("claude-3-opus".to_string()));
    }

    #[test]
    fn test_parse_legacy_message_usage_from_top_level_fields() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("msg-usage.json");
        fs::write(
            &path,
            r#"{
                "id": "msg-usage",
                "sessionID": "sess1",
                "role": "assistant",
                "time": {"created": 1705312800000},
                "providerID": "openrouter",
                "modelID": "gpt-test",
                "tokens": {
                    "input": 100,
                    "output": 20,
                    "reasoning": 5,
                    "cache": {"read": 30, "write": 10},
                    "total": 165
                },
                "cost": 0.125
            }"#,
        )
        .unwrap();

        let message = parse_message_file(&path).unwrap().unwrap();
        assert_eq!(message.model.as_deref(), Some("gpt-test"));
        let usage = message.usage.as_ref().unwrap();
        assert_eq!(usage.provider.as_deref(), Some("openrouter"));
        assert_eq!(usage.model.as_deref(), Some("gpt-test"));
        assert_eq!(usage.api_calls, 1);
        assert_eq!(usage.input_tokens, 100);
        assert_eq!(usage.output_tokens, 25);
        assert_eq!(usage.reasoning_tokens, 5);
        assert_eq!(usage.cache_read_tokens, 30);
        assert_eq!(usage.cache_write_tokens, 10);
        assert_eq!(usage.total_tokens, 165);
        assert_eq!(usage.estimated_cost_usd, Some(0.125));
    }

    #[test]
    fn test_parse_message_file_unknown_role() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("msg_unknown.json");
        fs::write(
            &path,
            r#"{"id": "msg1", "sessionID": "s1", "role": "unknown_role"}"#,
        )
        .unwrap();

        let msg = parse_message_file(&path).unwrap().unwrap();
        assert_eq!(msg.role, Role::User); // Defaults to user
    }

    #[test]
    fn test_parse_part_file_text() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("part1.json");
        fs::write(
            &path,
            r#"{"id": "p1", "messageID": "m1", "type": "text", "text": "Hello world"}"#,
        )
        .unwrap();

        let part = parse_part_file(&path).unwrap().unwrap();
        assert_eq!(part.id, "p1");
        assert_eq!(part.message_id, "m1");
        assert_eq!(part.part_type, "text");
        assert_eq!(
            part.data.get("text").unwrap().as_str().unwrap(),
            "Hello world"
        );
    }

    #[test]
    fn test_parse_part_file_subtask() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("part_sub.json");
        fs::write(
            &path,
            r#"{"id": "p2", "messageID": "m1", "type": "subtask", "prompt": "Analyze the code"}"#,
        )
        .unwrap();

        let part = parse_part_file(&path).unwrap().unwrap();
        assert_eq!(part.part_type, "subtask");
        assert_eq!(
            part.data.get("prompt").unwrap().as_str().unwrap(),
            "Analyze the code"
        );
    }

    #[test]
    fn test_parse_part_file_tool() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("part_tool.json");
        fs::write(
            &path,
            r#"{"id": "p3", "messageID": "m1", "type": "tool", "name": "read_file"}"#,
        )
        .unwrap();

        let part = parse_part_file(&path).unwrap().unwrap();
        assert_eq!(part.part_type, "tool");
    }

    #[test]
    fn test_parse_part_file_repairs_unpaired_surrogate() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("part_surrogate.json");
        fs::write(
            &path,
            r#"{"id":"p3","messageID":"m1","type":"tool","tool":"websearch","state":{"output":"broken \ud83e escape"}}"#,
        )
        .unwrap();

        let part = parse_part_file(&path).unwrap().unwrap();
        assert_eq!(
            part.data.pointer("/state/output").unwrap(),
            "broken � escape"
        );
    }

    #[test]
    fn test_load_sessions() {
        let dir = TempDir::new().unwrap();
        let session_dir = dir.path().join("proj1");
        fs::create_dir_all(&session_dir).unwrap();

        fs::write(
            session_dir.join("s1.json"),
            r#"{"id": "s1", "projectID": "proj1", "directory": "/test"}"#,
        )
        .unwrap();

        fs::write(
            session_dir.join("s2.json"),
            r#"{"id": "s2", "projectID": "proj1", "directory": "/test2"}"#,
        )
        .unwrap();

        let sessions = load_sessions(dir.path(), None).unwrap();
        assert_eq!(sessions.len(), 2);
        assert!(sessions.contains_key("s1"));
        assert!(sessions.contains_key("s2"));
    }

    #[test]
    fn test_load_sessions_with_since_ts() {
        let dir = TempDir::new().unwrap();
        let session_dir = dir.path().join("proj1");
        fs::create_dir_all(&session_dir).unwrap();

        fs::write(
            session_dir.join("s1.json"),
            r#"{"id": "s1", "projectID": "proj1"}"#,
        )
        .unwrap();

        // Far future timestamp should exclude files
        let future = chrono::Utc::now().timestamp_millis() + 1_000_000;
        let sessions = load_sessions(dir.path(), Some(future)).unwrap();
        assert!(sessions.is_empty());
    }

    #[test]
    fn test_load_sessions_skips_malformed() {
        let dir = TempDir::new().unwrap();
        fs::write(dir.path().join("bad.json"), "NOT JSON").unwrap();
        fs::write(
            dir.path().join("good.json"),
            r#"{"id": "s1", "projectID": "proj1"}"#,
        )
        .unwrap();

        let sessions = load_sessions(dir.path(), None).unwrap();
        assert_eq!(sessions.len(), 1);
    }

    #[test]
    fn malformed_legacy_source_marks_scan_incomplete_but_keeps_valid_sessions() {
        let root = TempDir::new().unwrap();
        create_opencode_tree(root.path());
        fs::write(root.path().join("session/proj1/malformed.json"), "NOT JSON").unwrap();

        let scan = scan_opencode_roots(&[root.path().to_path_buf()], None, false).unwrap();
        assert!(!scan.complete);
        assert_eq!(scan.conversations.len(), 1);
        assert_eq!(scan.conversations[0].external_id.as_deref(), Some("sess1"));
    }

    #[test]
    fn test_load_parts_sorted() {
        let dir = TempDir::new().unwrap();

        // Write parts in reverse order
        fs::write(
            dir.path().join("b_part.json"),
            r#"{"id": "b", "messageID": "m1", "type": "text", "text": "Second"}"#,
        )
        .unwrap();
        fs::write(
            dir.path().join("a_part.json"),
            r#"{"id": "a", "messageID": "m1", "type": "text", "text": "First"}"#,
        )
        .unwrap();

        let parts = load_parts(dir.path()).unwrap();
        assert_eq!(parts.len(), 2);
        assert_eq!(parts[0].id, "a"); // Sorted by ID
        assert_eq!(parts[1].id, "b");
    }

    #[test]
    fn test_full_scan() {
        let dir = TempDir::new().unwrap();
        create_opencode_tree(dir.path());

        let connector = OpenCodeConnector {
            storage_root: Some(SourceRoot::new(
                dir.path().to_path_buf(),
                RootOrigin::Default,
            )),
            data_root: None,
            fork_data_roots: Vec::new(),
            db_override: None,
            recover_orphans: false,
        };

        assert!(connector.detect());

        let conversations = connector.scan(&[dir.path().to_path_buf()], None).unwrap();
        assert_eq!(conversations.len(), 1);

        let conv = &conversations[0];
        assert_eq!(conv.agent, Agent::OpenCode);
        assert_eq!(conv.external_id, Some("sess1".to_string()));
        assert_eq!(conv.workspace, Some(PathBuf::from("/home/user/myproject")));
        assert_eq!(conv.title, Some("Test Session".to_string()));
        assert_eq!(conv.messages.len(), 2);

        // Check messages are ordered
        assert_eq!(conv.messages[0].role, Role::User);
        assert_eq!(conv.messages[1].role, Role::Assistant);

        // Source files should include session + message + part files
        assert!(conv.source_files.len() >= 3);
        assert!(!conv.source_fingerprint.is_empty());
    }

    #[test]
    fn test_scan_empty_storage() {
        let dir = TempDir::new().unwrap();
        let session_dir = dir.path().join("session");
        fs::create_dir_all(&session_dir).unwrap();

        let connector = OpenCodeConnector {
            storage_root: Some(SourceRoot::new(
                dir.path().to_path_buf(),
                RootOrigin::Default,
            )),
            data_root: None,
            fork_data_roots: Vec::new(),
            db_override: None,
            recover_orphans: false,
        };

        let conversations = connector.scan(&[dir.path().to_path_buf()], None).unwrap();
        assert!(conversations.is_empty());
    }

    #[test]
    fn test_scan_session_no_messages() {
        let dir = TempDir::new().unwrap();
        let session_dir = dir.path().join("session").join("proj1");
        fs::create_dir_all(&session_dir).unwrap();

        fs::write(
            session_dir.join("orphan.json"),
            r#"{"id": "orphan", "projectID": "proj1", "title": "No Messages"}"#,
        )
        .unwrap();

        let connector = OpenCodeConnector {
            storage_root: Some(SourceRoot::new(
                dir.path().to_path_buf(),
                RootOrigin::Default,
            )),
            data_root: None,
            fork_data_roots: Vec::new(),
            db_override: None,
            recover_orphans: false,
        };

        let conversations = connector.scan(&[dir.path().to_path_buf()], None).unwrap();
        assert!(conversations.is_empty()); // No messages → no conversation
    }

    #[test]
    fn test_connector_detect_nonexistent() {
        let connector = OpenCodeConnector {
            storage_root: Some(SourceRoot::new(
                "/nonexistent/storage".into(),
                RootOrigin::Default,
            )),
            data_root: None,
            fork_data_roots: Vec::new(),
            db_override: None,
            recover_orphans: false,
        };
        assert!(!connector.detect());
    }

    #[test]
    fn test_connector_default_roots() {
        let connector = OpenCodeConnector {
            storage_root: Some(SourceRoot::new("/test/storage".into(), RootOrigin::Default)),
            data_root: None,
            fork_data_roots: Vec::new(),
            db_override: None,
            recover_orphans: false,
        };
        let roots = connector.default_roots();
        assert_eq!(roots.len(), 1);
        assert_eq!(roots[0], PathBuf::from("/test/storage"));
    }

    #[test]
    fn database_without_session_store_is_ignored_without_incomplete_scan() {
        let root = TempDir::new().unwrap();
        let connection = Connection::open(root.path().join("unrelated.db")).unwrap();
        connection
            .execute("CREATE TABLE cache (key TEXT PRIMARY KEY, value TEXT)", [])
            .unwrap();
        drop(connection);

        let scan = scan_opencode_roots(&[root.path().to_path_buf()], None, false).unwrap();
        assert!(scan.complete);
        assert!(scan.is_empty());
    }

    #[test]
    fn test_scan_session_v2_table_with_nullable_title() {
        let root = TempDir::new().unwrap();
        let connection = Connection::open(root.path().join("opencode-local.db")).unwrap();
        connection
            .execute_batch(
                r#"CREATE TABLE session_v2 (
                    id TEXT PRIMARY KEY, directory TEXT NOT NULL, title TEXT,
                    time_created INTEGER NOT NULL, time_updated INTEGER NOT NULL, model TEXT
                );
                CREATE TABLE session_message (
                    id TEXT PRIMARY KEY, session_id TEXT NOT NULL, type TEXT NOT NULL,
                    seq INTEGER NOT NULL, time_created INTEGER NOT NULL,
                    time_updated INTEGER NOT NULL, data TEXT NOT NULL
                );
                INSERT INTO session_v2 VALUES ('local-v2', '/tmp/local', NULL, 1000, 2000, NULL);
                INSERT INTO session_message VALUES
                    ('u1', 'local-v2', 'user', 1, 1000, 1000, '{"text":"local user text"}');"#,
            )
            .unwrap();
        drop(connection);

        let scan = scan_opencode_roots(&[root.path().to_path_buf()], None, false).unwrap();
        assert!(scan.complete);
        assert_eq!(scan.len(), 1);
        assert_eq!(scan[0].external_id.as_deref(), Some("local-v2"));
        assert_eq!(scan[0].title.as_deref(), Some("local user text"));
    }

    #[test]
    fn test_scan_late_v1_sqlite() {
        let root = TempDir::new().unwrap();
        let connection = Connection::open(root.path().join("opencode.db")).unwrap();
        connection
            .execute_batch(
                r#"CREATE TABLE session (
                    id TEXT PRIMARY KEY, directory TEXT NOT NULL, title TEXT NOT NULL,
                    time_created INTEGER NOT NULL, time_updated INTEGER NOT NULL, model TEXT
                );
                CREATE TABLE message (
                    id TEXT PRIMARY KEY, session_id TEXT NOT NULL, time_created INTEGER NOT NULL,
                    time_updated INTEGER NOT NULL, data TEXT NOT NULL
                );
                CREATE TABLE part (
                    id TEXT PRIMARY KEY, message_id TEXT NOT NULL, session_id TEXT NOT NULL,
                    time_created INTEGER NOT NULL, time_updated INTEGER NOT NULL, data TEXT NOT NULL
                );
                INSERT INTO session VALUES ('sqlite-v1', '/tmp/v1', 'SQLite v1', 1000, 3000, NULL);
                INSERT INTO message VALUES
                    ('m1', 'sqlite-v1', 1000, 1000, '{"role":"user","time":{"created":1000},"model":{"modelID":"gpt-v1"}}'),
                    ('m2', 'sqlite-v1', 2000, 2000, '{"role":"assistant","time":{"created":2000},"modelID":"gpt-v1"}');
                INSERT INTO part VALUES
                    ('p1', 'm1', 'sqlite-v1', 1000, 1000, '{"type":"text","text":"v1 user text"}'),
                    ('p2', 'm2', 'sqlite-v1', 2000, 2000, '{"type":"text","text":"v1 assistant text"}'),
                    ('p3', 'm2', 'sqlite-v1', 2100, 2100, '{"type":"tool","tool":"read","state":{"status":"completed","input":{"path":"a"},"output":"done"}}'),
                    ('p4', 'm1', 'sqlite-v1', 1100, 1100, '{"type":"file","mime":"text/plain","filename":"notes.txt","source":{"text":{"value":"@notes.txt"}}}'),
                    ('p5', 'm2', 'sqlite-v1', 2200, 2200, '{"type":"patch","files":["/tmp/v1/src/main.rs"]}');"#,
            )
            .unwrap();
        drop(connection);
        let connector = OpenCodeConnector {
            storage_root: None,
            data_root: Some(root.path().to_path_buf()),
            fork_data_roots: Vec::new(),
            db_override: None,
            recover_orphans: false,
        };

        let conversations = connector.scan(&connector.default_roots(), None).unwrap();
        assert_eq!(conversations.len(), 1);
        assert_eq!(conversations[0].external_id.as_deref(), Some("sqlite-v1"));
        assert_eq!(conversations[0].messages.len(), 5);
        assert!(conversations[0].full_text().contains("Output: done"));
        assert!(conversations[0].full_text().contains("notes.txt"));
        assert!(conversations[0].full_text().contains("src/main.rs"));
        assert!(
            connector
                .source_exists(&conversations[0].source_path)
                .unwrap()
        );
    }

    #[test]
    fn test_scan_v2_projected_messages() {
        let root = TempDir::new().unwrap();
        let connection = Connection::open(root.path().join("opencode-next.db")).unwrap();
        connection
            .execute_batch(
                r#"CREATE TABLE session (
                    id TEXT PRIMARY KEY, directory TEXT NOT NULL, title TEXT NOT NULL,
                    time_created INTEGER NOT NULL, time_updated INTEGER NOT NULL, model TEXT
                );
                CREATE TABLE session_message (
                    id TEXT PRIMARY KEY, session_id TEXT NOT NULL, type TEXT NOT NULL,
                    seq INTEGER NOT NULL, time_created INTEGER NOT NULL,
                    time_updated INTEGER NOT NULL, data TEXT NOT NULL
                );
                INSERT INTO session VALUES
                    ('sqlite-v2', '/tmp/v2', 'SQLite v2', 1000, 4000, '{"id":"session-model","providerID":"test"}');
                INSERT INTO session_message VALUES
                    ('u1', 'sqlite-v2', 'user', 1, 1000, 1000, '{"time":{"created":1000},"text":"v2 user text","files":[{"name":"brief.txt","mime":"text/plain","data":"YXR0YWNobWVudCB0ZXh0"}]}'),
                    ('a1', 'sqlite-v2', 'assistant', 2, 2000, 3000,
                     '{"time":{"created":2000},"agent":"build","model":{"id":"gpt-v2","providerID":"test","variant":"xhigh"},"tokens":{"input":100,"output":20,"reasoning":5,"cache":{"read":30,"write":10},"total":165},"cost":0.125,"content":[{"type":"text","text":"v2 assistant text"},{"type":"reasoning","text":"hidden"},{"type":"tool","name":"shell","state":{"status":"completed","input":{"command":"pwd"},"output":"/tmp/v2"}}]}');"#,
            )
            .unwrap();
        drop(connection);
        let connector = OpenCodeConnector {
            storage_root: None,
            data_root: Some(root.path().to_path_buf()),
            fork_data_roots: Vec::new(),
            db_override: None,
            recover_orphans: false,
        };

        let conversations = connector.scan(&connector.default_roots(), None).unwrap();
        assert_eq!(conversations.len(), 1);
        let conversation = &conversations[0];
        assert_eq!(conversation.external_id.as_deref(), Some("sqlite-v2"));
        assert_eq!(conversation.messages.len(), 3);
        assert!(conversation.messages[0].content.contains("brief.txt"));
        assert!(conversation.messages[0].content.contains("attachment text"));
        assert_eq!(conversation.messages[1].model.as_deref(), Some("gpt-v2"));
        assert_eq!(conversation.messages[2].role, Role::Tool);
        assert!(!conversation.full_text().contains("hidden"));
        assert_eq!(conversation.usage.len(), 1);
        let usage = &conversation.usage[0];
        assert_eq!(usage.provider.as_deref(), Some("test"));
        assert_eq!(usage.model.as_deref(), Some("gpt-v2"));
        assert_eq!(usage.output_tokens, 25);
        assert_eq!(usage.reasoning_tokens, 5);
        assert_eq!(usage.total_tokens, 165);
        assert_eq!(usage.estimated_cost_usd, Some(0.125));
        assert_eq!(usage.metadata.model_variant.as_deref(), Some("xhigh"));
        assert_eq!(usage.metadata.task.as_deref(), Some("build"));
        assert_eq!(usage.metadata.request_attempts, 1);
        assert_eq!(usage.metadata.reported_total_tokens, Some(165));
        assert_eq!(usage.metadata.component_total_tokens, Some(165));
        assert_eq!(
            usage.metadata.token_semantics.as_deref(),
            Some(OPENCODE_EVENT_TOKEN_SEMANTICS)
        );
    }

    #[test]
    fn v2_usage_only_session_is_preserved() {
        let root = TempDir::new().unwrap();
        let connection = Connection::open(root.path().join("usage-only.db")).unwrap();
        connection
            .execute_batch(
                r#"CREATE TABLE session (
                    id TEXT PRIMARY KEY, directory TEXT NOT NULL, title TEXT NOT NULL,
                    time_created INTEGER NOT NULL, time_updated INTEGER NOT NULL, model TEXT
                );
                CREATE TABLE session_message (
                    id TEXT PRIMARY KEY, session_id TEXT NOT NULL, type TEXT NOT NULL,
                    seq INTEGER NOT NULL, time_created INTEGER NOT NULL,
                    time_updated INTEGER NOT NULL, data TEXT NOT NULL
                );
                INSERT INTO session VALUES
                    ('usage-only', '/tmp/v2', 'Usage only', 1000, 2000, NULL);
                INSERT INTO session_message VALUES
                    ('a1', 'usage-only', 'assistant', 1, 1000, 2000,
                     '{"time":{"created":1000},"model":{"id":"gpt-v2","providerID":"test"},"tokens":{"input":10,"output":5},"content":[]}');"#,
            )
            .unwrap();
        drop(connection);
        let connector = OpenCodeConnector {
            storage_root: None,
            data_root: Some(root.path().to_path_buf()),
            fork_data_roots: Vec::new(),
            db_override: None,
            recover_orphans: false,
        };

        let conversations = connector.scan(&connector.default_roots(), None).unwrap();
        assert_eq!(conversations.len(), 1);
        assert!(conversations[0].messages.is_empty());
        assert_eq!(conversations[0].usage.len(), 1);
        assert_eq!(conversations[0].usage[0].total_tokens, 15);
    }

    #[test]
    fn v2_failed_assistant_request_is_an_attempt_not_a_usage_call() {
        let root = TempDir::new().unwrap();
        let connection = Connection::open(root.path().join("failed.db")).unwrap();
        connection
            .execute_batch(
                r#"CREATE TABLE session (
                    id TEXT PRIMARY KEY, directory TEXT NOT NULL, title TEXT NOT NULL,
                    time_created INTEGER NOT NULL, time_updated INTEGER NOT NULL, model TEXT
                );
                CREATE TABLE session_message (
                    id TEXT PRIMARY KEY, session_id TEXT NOT NULL, type TEXT NOT NULL,
                    seq INTEGER NOT NULL, time_created INTEGER NOT NULL,
                    time_updated INTEGER NOT NULL, data TEXT NOT NULL
                );
                INSERT INTO session VALUES
                    ('failed', '/work', 'Failed request', 1000, 2000, NULL);
                INSERT INTO session_message VALUES
                    ('a1', 'failed', 'assistant', 1, 1000, 2000,
                     '{"time":{"created":1000},"agent":"explore","model":{"id":"gpt-5.6-sol","providerID":"openai","variant":"medium"},"finish":"error","error":{"type":"provider.auth","message":"denied"},"content":[]}');"#,
            )
            .unwrap();
        drop(connection);

        let conversations =
            scan_opencode_database(&root.path().join("failed.db"), root.path()).unwrap();
        assert_eq!(conversations.len(), 1);
        let usage = &conversations[0].usage;
        assert_eq!(usage.len(), 1);
        assert_eq!(usage[0].api_calls, 0);
        assert_eq!(usage[0].total_tokens, 0);
        assert_eq!(usage[0].metadata.request_attempts, 1);
        assert_eq!(usage[0].metadata.model_variant.as_deref(), Some("medium"));
        assert_eq!(usage[0].metadata.task.as_deref(), Some("explore"));
        assert_eq!(usage[0].provider.as_deref(), Some("openai"));
        assert_eq!(usage[0].model.as_deref(), Some("gpt-5.6-sol"));
    }

    #[test]
    fn sqlite_parent_id_groups_child_with_logical_root() {
        let root = TempDir::new().unwrap();
        let database = root.path().join("hierarchy.db");
        let connection = Connection::open(&database).unwrap();
        connection
            .execute_batch(
                r#"CREATE TABLE session (
                    id TEXT PRIMARY KEY, directory TEXT NOT NULL, title TEXT NOT NULL,
                    time_created INTEGER NOT NULL, time_updated INTEGER NOT NULL, model TEXT,
                    parent_id TEXT
                );
                CREATE TABLE session_message (
                    id TEXT PRIMARY KEY, session_id TEXT NOT NULL, type TEXT NOT NULL,
                    seq INTEGER NOT NULL, time_created INTEGER NOT NULL,
                    time_updated INTEGER NOT NULL, data TEXT NOT NULL
                );
                INSERT INTO session VALUES
                    ('parent', '/work', 'Parent', 1000, 3000, NULL, NULL),
                    ('child', '/work', 'Child', 2000, 3000, NULL, 'parent');
                INSERT INTO session_message VALUES
                    ('u1', 'child', 'user', 1, 2000, 2000,
                     '{"time":{"created":2000},"text":"inspect this"}');"#,
            )
            .unwrap();
        drop(connection);

        let conversations = scan_opencode_database(&database, root.path()).unwrap();
        assert_eq!(conversations.len(), 1);
        let child = &conversations[0];
        assert_eq!(child.external_id.as_deref(), Some("child"));
        assert_eq!(child.metadata.parent_external_id.as_deref(), Some("parent"));
        assert_eq!(child.metadata.logical_session_id.as_deref(), Some("parent"));
        assert_eq!(child.metadata.record_kind.as_deref(), Some("child_agent"));
    }

    #[test]
    fn legacy_orphan_recovery_is_explicit_and_preserves_provenance() {
        let storage = TempDir::new().unwrap();
        let orphan_id = "orphan-session";
        let message_dir = storage.path().join("message").join(orphan_id);
        fs::create_dir_all(&message_dir).unwrap();
        fs::write(
            message_dir.join("msg1.json"),
            r#"{"id":"msg1","sessionID":"orphan-session","role":"assistant","time":{"created":1705312800000},"model":{"providerID":"openrouter","modelID":"gpt-test","variant":"high"},"tokens":{"input":100,"output":20,"total":120}}"#,
        )
        .unwrap();

        let (default_scan, complete) =
            scan_legacy_storage(storage.path(), storage.path(), None, false, None).unwrap();
        assert!(complete);
        assert!(default_scan.is_empty());

        let (recovered, complete) =
            scan_legacy_storage(storage.path(), storage.path(), None, true, None).unwrap();
        assert!(complete);
        assert_eq!(recovered.len(), 1);
        let conversation = &recovered[0];
        assert_eq!(conversation.external_id.as_deref(), Some(orphan_id));
        assert_eq!(
            conversation.metadata.record_kind.as_deref(),
            Some("recovered")
        );
        assert_eq!(
            conversation.metadata.logical_session_id.as_deref(),
            Some(orphan_id)
        );
        assert!(conversation.metadata.is_synthetic);
        assert_eq!(
            conversation.source_path,
            database_source_path(storage.path(), Agent::OpenCode, orphan_id)
        );
        assert_eq!(conversation.usage.len(), 1);
        assert_eq!(conversation.usage[0].total_tokens, 120);
        assert_eq!(
            conversation.usage[0].metadata.model_variant.as_deref(),
            Some("high")
        );
    }

    #[test]
    fn source_path_is_stable_across_database_legacy_and_recovered_storage() {
        let root = TempDir::new().unwrap();
        let storage = root.path().join("storage");
        create_opencode_tree(&storage);
        let expected = database_source_path(root.path(), Agent::OpenCode, "sess1");

        let (legacy, complete) =
            scan_legacy_storage(&storage, root.path(), None, false, None).unwrap();
        assert!(complete);
        assert_eq!(legacy.len(), 1);
        assert_eq!(legacy[0].source_path, expected);

        let database = root.path().join("opencode.db");
        let connection = Connection::open(&database).unwrap();
        connection
            .execute_batch(
                r#"CREATE TABLE session (
                    id TEXT PRIMARY KEY, directory TEXT NOT NULL, title TEXT NOT NULL,
                    time_created INTEGER NOT NULL, time_updated INTEGER NOT NULL, model TEXT
                );
                CREATE TABLE session_message (
                    id TEXT PRIMARY KEY, session_id TEXT NOT NULL, type TEXT NOT NULL,
                    seq INTEGER NOT NULL, time_created INTEGER NOT NULL,
                    time_updated INTEGER NOT NULL, data TEXT NOT NULL
                );
                INSERT INTO session VALUES
                    ('sess1', '/tmp/db', 'DB copy', 1000, 2000, NULL);
                INSERT INTO session_message VALUES
                    ('db-a1', 'sess1', 'assistant', 1, 2000, 2000,
                     '{"time":{"created":2000},"content":[{"type":"text","text":"database copy"}]}');"#,
            )
            .unwrap();
        drop(connection);

        let database_conversation = scan_opencode_database(&database, root.path())
            .unwrap()
            .remove(0);
        assert_eq!(database_conversation.source_path, expected);

        let legacy_session_path = storage.join("session/proj1/sess1.json");
        fs::remove_file(&legacy_session_path).unwrap();
        let (recovered, complete) =
            scan_legacy_storage(&storage, root.path(), None, true, None).unwrap();
        assert!(complete);
        assert_eq!(recovered.len(), 1);
        assert_eq!(recovered[0].source_path, expected);
        assert_eq!(
            recovered[0].metadata.record_kind.as_deref(),
            Some("recovered")
        );

        fs::remove_file(database).unwrap();
        let connector = OpenCodeConnector {
            storage_root: Some(SourceRoot::new(storage, RootOrigin::Default)),
            data_root: Some(root.path().to_path_buf()),
            fork_data_roots: Vec::new(),
            db_override: None,
            recover_orphans: false,
        };
        assert!(connector.source_exists(&expected).unwrap());
        assert!(!connector.source_exists(&legacy_session_path).unwrap());
    }

    #[test]
    fn preserved_mtime_database_import_recovers_only_unknown_sessions() {
        let root = TempDir::new().unwrap();
        let database = root.path().join("imported.db");
        let connection = Connection::open(&database).unwrap();
        connection
            .execute_batch(
                r#"CREATE TABLE session (
                    id TEXT PRIMARY KEY, directory TEXT NOT NULL, title TEXT NOT NULL,
                    time_created INTEGER NOT NULL, time_updated INTEGER NOT NULL, model TEXT
                );
                CREATE TABLE session_message (
                    id TEXT PRIMARY KEY, session_id TEXT NOT NULL, type TEXT NOT NULL,
                    seq INTEGER NOT NULL, time_created INTEGER NOT NULL,
                    time_updated INTEGER NOT NULL, data TEXT NOT NULL
                );
                INSERT INTO session VALUES
                    ('known', '/work', 'Known', 1000, 2000, NULL),
                    ('imported', '/work', 'Imported', 1000, 2000, NULL);
                INSERT INTO session_message VALUES
                    ('known-u1', 'known', 'user', 1, 1000, 1000,
                     '{"time":{"created":1000},"text":"known"}'),
                    ('imported-u1', 'imported', 'user', 1, 1000, 1000,
                     '{"time":{"created":1000},"text":"imported"}');"#,
            )
            .unwrap();
        drop(connection);
        std::fs::File::open(&database)
            .unwrap()
            .set_times(
                std::fs::FileTimes::new()
                    .set_modified(std::time::UNIX_EPOCH + std::time::Duration::from_secs(10)),
            )
            .unwrap();

        let connector = OpenCodeConnector {
            storage_root: None,
            data_root: Some(root.path().to_path_buf()),
            fork_data_roots: Vec::new(),
            db_override: None,
            recover_orphans: false,
        };
        let roots = connector.default_roots();
        let since_ts = 20_000;
        assert!(connector.scan(&roots, Some(since_ts)).unwrap().is_empty());

        let known_source = database_source_path(root.path(), Agent::OpenCode, "known");
        let recovered = connector
            .scan_unindexed_sources(&roots, Some(since_ts), &|path| {
                Ok(path == known_source.as_path())
            })
            .unwrap();
        assert_eq!(recovered.len(), 1);
        assert_eq!(recovered[0].external_id.as_deref(), Some("imported"));
        assert_eq!(
            recovered[0].source_path,
            database_source_path(root.path(), Agent::OpenCode, "imported")
        );

        let already_indexed = connector
            .scan_unindexed_sources(&roots, Some(since_ts), &|_| Ok(true))
            .unwrap();
        assert!(already_indexed.is_empty());
    }

    #[test]
    fn preserved_mtime_legacy_import_is_recovered_by_session_inventory() {
        let root = TempDir::new().unwrap();
        let storage = root.path().join("storage");
        create_opencode_tree(&storage);
        let old_time = std::time::UNIX_EPOCH + std::time::Duration::from_secs(10);
        for entry in WalkDir::new(&storage) {
            let entry = entry.unwrap();
            std::fs::File::open(entry.path())
                .unwrap()
                .set_times(std::fs::FileTimes::new().set_modified(old_time))
                .unwrap();
        }

        let connector = OpenCodeConnector {
            storage_root: Some(SourceRoot::new(storage, RootOrigin::Default)),
            data_root: Some(root.path().to_path_buf()),
            fork_data_roots: Vec::new(),
            db_override: None,
            recover_orphans: false,
        };
        let roots = connector.default_roots();
        let since_ts = 20_000;
        assert!(connector.scan(&roots, Some(since_ts)).unwrap().is_empty());

        let recovered = connector
            .scan_unindexed_sources(&roots, Some(since_ts), &|_| Ok(false))
            .unwrap();
        assert_eq!(recovered.len(), 1);
        assert_eq!(recovered[0].external_id.as_deref(), Some("sess1"));
        assert_eq!(
            recovered[0].source_path,
            database_source_path(root.path(), Agent::OpenCode, "sess1")
        );
    }

    #[test]
    fn v2_session_aggregate_fills_missing_projected_usage() {
        let root = TempDir::new().unwrap();
        let connection = Connection::open(root.path().join("aggregate.db")).unwrap();
        connection
            .execute_batch(
                r#"CREATE TABLE session (
                    id TEXT PRIMARY KEY, directory TEXT NOT NULL, title TEXT NOT NULL,
                    time_created INTEGER NOT NULL, time_updated INTEGER NOT NULL, model TEXT,
                    cost REAL NOT NULL DEFAULT 0,
                    tokens_input INTEGER NOT NULL DEFAULT 0,
                    tokens_output INTEGER NOT NULL DEFAULT 0,
                    tokens_reasoning INTEGER NOT NULL DEFAULT 0,
                    tokens_cache_read INTEGER NOT NULL DEFAULT 0,
                    tokens_cache_write INTEGER NOT NULL DEFAULT 0
                );
                CREATE TABLE session_message (
                    id TEXT PRIMARY KEY, session_id TEXT NOT NULL, type TEXT NOT NULL,
                    seq INTEGER NOT NULL, time_created INTEGER NOT NULL,
                    time_updated INTEGER NOT NULL, data TEXT NOT NULL
                );
                INSERT INTO session VALUES
                    ('aggregate', '/tmp/v2', 'Aggregate', 1000, 2000,
                     '{"id":"gpt-v2","providerID":"test"}',
                     0.2, 100, 20, 5, 30, 10);
                INSERT INTO session_message VALUES
                    ('a1', 'aggregate', 'assistant', 1, 1000, 2000,
                     '{"time":{"created":1000},"model":{"id":"gpt-v2","providerID":"test"},"tokens":{"input":40,"output":5,"reasoning":2,"cache":{"read":10,"write":0},"total":57},"cost":0.05,"content":[]}');"#,
            )
            .unwrap();
        drop(connection);
        let connector = OpenCodeConnector {
            storage_root: None,
            data_root: Some(root.path().to_path_buf()),
            fork_data_roots: Vec::new(),
            db_override: None,
            recover_orphans: false,
        };

        let conversations = connector.scan(&connector.default_roots(), None).unwrap();
        assert_eq!(conversations.len(), 1);
        let usage = &conversations[0].usage;
        assert_eq!(usage.len(), 2);
        assert_eq!(usage.iter().map(|row| row.total_tokens).sum::<u64>(), 165);
        assert_eq!(usage.iter().map(|row| row.api_calls).sum::<u64>(), 1);
        assert_eq!(usage[1].timestamp, None);
        assert_eq!(usage[1].input_tokens, 60);
        assert_eq!(usage[1].output_tokens, 18);
        assert_eq!(usage[1].reasoning_tokens, 3);
        assert!((usage[1].estimated_cost_usd.unwrap() - 0.15).abs() < 1e-9);
    }

    #[test]
    fn hybrid_database_reconciles_v1_and_v2_rows_without_duplicate_usage() {
        let root = TempDir::new().unwrap();
        let database = root.path().join("hybrid.db");
        let connection = Connection::open(&database).unwrap();
        connection
            .execute_batch(
                r#"CREATE TABLE session (
                    id TEXT PRIMARY KEY, directory TEXT NOT NULL, title TEXT NOT NULL,
                    time_created INTEGER NOT NULL, time_updated INTEGER NOT NULL, model TEXT
                );
                CREATE TABLE message (
                    id TEXT PRIMARY KEY, session_id TEXT NOT NULL, time_created INTEGER NOT NULL,
                    time_updated INTEGER NOT NULL, data TEXT NOT NULL
                );
                CREATE TABLE part (
                    id TEXT PRIMARY KEY, message_id TEXT NOT NULL, session_id TEXT NOT NULL,
                    time_created INTEGER NOT NULL, time_updated INTEGER NOT NULL, data TEXT NOT NULL
                );
                CREATE TABLE session_message (
                    id TEXT PRIMARY KEY, session_id TEXT NOT NULL, type TEXT NOT NULL,
                    seq INTEGER NOT NULL, time_created INTEGER NOT NULL,
                    time_updated INTEGER NOT NULL, data TEXT NOT NULL
                );
                INSERT INTO session VALUES
                    ('hybrid', '/tmp/hybrid', 'Hybrid', 1000, 3000,
                     '{"id":"gpt-hybrid","providerID":"test"}');
                INSERT INTO message VALUES
                    ('m-user', 'hybrid', 1000, 1000,
                     '{"role":"user","time":{"created":1000},"model":{"modelID":"gpt-hybrid"}}'),
                    ('m-shared', 'hybrid', 2000, 2000,
                     '{"role":"assistant","time":{"created":2000},"model":{"modelID":"gpt-hybrid","providerID":"test"},"tokens":{"input":10,"output":5,"total":15}}');
                INSERT INTO part VALUES
                    ('p-user', 'm-user', 'hybrid', 1000, 1000,
                     '{"type":"text","text":"v1-only user"}'),
                    ('p-shared', 'm-shared', 'hybrid', 2000, 2000,
                     '{"type":"text","text":"shared answer"}');
                INSERT INTO session_message VALUES
                    ('m-shared', 'hybrid', 'assistant', 2, 2000, 2000,
                     '{"time":{"created":2000},"model":{"id":"gpt-hybrid","providerID":"test"},"tokens":{"input":10,"output":5,"total":15},"content":[{"type":"text","text":"shared answer"},{"type":"text","text":"v2-only continuation"}]}');"#,
            )
            .unwrap();
        drop(connection);

        let conversations = scan_opencode_database(&database, root.path()).unwrap();
        assert_eq!(conversations.len(), 1);
        let conversation = &conversations[0];
        assert_eq!(conversation.messages.len(), 3);
        assert!(conversation.full_text().contains("v1-only user"));
        assert!(conversation.full_text().contains("shared answer"));
        assert!(conversation.full_text().contains("v2-only continuation"));
        assert_eq!(conversation.usage.len(), 1);
        assert_eq!(conversation.usage[0].total_tokens, 15);
        assert_eq!(conversation.usage[0].api_calls, 1);
        assert_eq!(
            conversation.usage[0].source_event_id.as_deref(),
            Some("opencode-message:hybrid:m-shared")
        );
    }

    #[test]
    fn sibling_databases_union_complementary_usage_deterministically() {
        fn create_database(path: &Path, include_second_call: bool) {
            let connection = Connection::open(path).unwrap();
            connection
                .execute_batch(
                    r#"CREATE TABLE session (
                        id TEXT PRIMARY KEY, directory TEXT NOT NULL, title TEXT NOT NULL,
                        time_created INTEGER NOT NULL, time_updated INTEGER NOT NULL, model TEXT
                    );
                    CREATE TABLE session_message (
                        id TEXT PRIMARY KEY, session_id TEXT NOT NULL, type TEXT NOT NULL,
                        seq INTEGER NOT NULL, time_created INTEGER NOT NULL,
                        time_updated INTEGER NOT NULL, data TEXT NOT NULL
                    );
                    INSERT INTO session VALUES
                        ('shared-usage', '/tmp/shared', 'Shared usage', 1000, 3000,
                         '{"id":"gpt-shared","providerID":"test"}');
                    INSERT INTO session_message VALUES
                        ('u1', 'shared-usage', 'user', 1, 1000, 1000,
                         '{"time":{"created":1000},"text":"same prompt"}'),
                        ('a1', 'shared-usage', 'assistant', 2, 2000, 2000,
                         '{"time":{"created":2000},"model":{"id":"gpt-shared","providerID":"test"},"tokens":{"input":10,"output":5,"total":15},"content":[{"type":"text","text":"first answer"}]}');"#,
                )
                .unwrap();
            if include_second_call {
                connection
                    .execute_batch(
                        r#"INSERT INTO session_message VALUES
                            ('a2', 'shared-usage', 'assistant', 3, 3000, 3000,
                             '{"time":{"created":3000},"model":{"id":"gpt-shared","providerID":"test"},"tokens":{"input":20,"output":7,"total":27},"content":[{"type":"text","text":"second answer"}]}');"#,
                    )
                    .unwrap();
            }
        }

        let root = TempDir::new().unwrap();
        let first = root.path().join("a.db");
        let second = root.path().join("b.db");
        create_database(&first, false);
        create_database(&second, true);

        let scan = scan_opencode_roots(&[root.path().to_path_buf()], None, false).unwrap();
        assert_eq!(scan.conversations.len(), 1);
        let conversation = &scan.conversations[0];
        assert_eq!(conversation.messages.len(), 3);
        assert!(conversation.full_text().contains("first answer"));
        assert!(conversation.full_text().contains("second answer"));
        assert_eq!(conversation.usage.len(), 2);
        assert_eq!(
            conversation
                .usage
                .iter()
                .map(|record| record.total_tokens)
                .sum::<u64>(),
            42
        );
        assert_eq!(conversation.source_files.len(), 2);
        assert_eq!(
            conversation.source_path,
            database_source_path(root.path(), Agent::OpenCode, "shared-usage")
        );

        let left = scan_opencode_database(&first, root.path())
            .unwrap()
            .remove(0);
        let right = scan_opencode_database(&second, root.path())
            .unwrap()
            .remove(0);
        let mut forward = HashMap::new();
        merge_conversation(&mut forward, left.clone());
        merge_conversation(&mut forward, right.clone());
        let mut reverse = HashMap::new();
        merge_conversation(&mut reverse, right);
        merge_conversation(&mut reverse, left);
        let forward = forward.remove("shared-usage").unwrap();
        let reverse = reverse.remove("shared-usage").unwrap();
        assert_eq!(
            serde_json::to_value((&forward.messages, &forward.usage)).unwrap(),
            serde_json::to_value((&reverse.messages, &reverse.usage)).unwrap()
        );
        assert_eq!(forward.source_fingerprint, reverse.source_fingerprint);
        assert_eq!(
            forward
                .source_files
                .iter()
                .map(|source| &source.path)
                .collect::<Vec<_>>(),
            reverse
                .source_files
                .iter()
                .map(|source| &source.path)
                .collect::<Vec<_>>()
        );
    }

    #[test]
    fn changed_database_rescans_unchanged_legacy_family() {
        let root = TempDir::new().unwrap();
        let storage = root.path().join("storage");
        create_opencode_tree(&storage);
        for entry in WalkDir::new(&storage)
            .into_iter()
            .filter_map(|entry| entry.ok())
        {
            std::fs::File::open(entry.path())
                .unwrap()
                .set_times(
                    std::fs::FileTimes::new()
                        .set_modified(std::time::UNIX_EPOCH + std::time::Duration::from_secs(1)),
                )
                .unwrap();
        }

        let database = root.path().join("changed.db");
        let connection = Connection::open(&database).unwrap();
        connection
            .execute_batch(
                r#"CREATE TABLE session (
                    id TEXT PRIMARY KEY, directory TEXT NOT NULL, title TEXT NOT NULL,
                    time_created INTEGER NOT NULL, time_updated INTEGER NOT NULL, model TEXT
                );
                CREATE TABLE session_message (
                    id TEXT PRIMARY KEY, session_id TEXT NOT NULL, type TEXT NOT NULL,
                    seq INTEGER NOT NULL, time_created INTEGER NOT NULL,
                    time_updated INTEGER NOT NULL, data TEXT NOT NULL
                );
                INSERT INTO session VALUES
                    ('sess1', '/tmp/db', 'DB copy', 1000, 2000, NULL);
                INSERT INTO session_message VALUES
                    ('db-a1', 'sess1', 'assistant', 1, 2000, 2000,
                     '{"time":{"created":2000},"content":[{"type":"text","text":"changed DB content"}]}');"#,
            )
            .unwrap();
        drop(connection);

        let since = chrono::Utc::now().timestamp_millis() - 60_000;
        let scan = scan_opencode_roots(&[root.path().to_path_buf()], Some(since), false).unwrap();
        assert_eq!(scan.conversations.len(), 1);
        assert!(
            scan.conversations[0]
                .full_text()
                .contains("Sure, I can help!")
        );
        assert!(
            scan.conversations[0]
                .full_text()
                .contains("changed DB content")
        );
        assert_eq!(
            scan.conversations[0].source_path,
            database_source_path(root.path(), Agent::OpenCode, "sess1")
        );
    }

    #[test]
    fn sibling_session_aggregates_keep_one_conservative_residual() {
        fn create_database(path: &Path, aggregate_input: u64, aggregate_output: u64) {
            let connection = Connection::open(path).unwrap();
            connection
                .execute_batch(&format!(
                    r#"CREATE TABLE session (
                        id TEXT PRIMARY KEY, directory TEXT NOT NULL, title TEXT NOT NULL,
                        time_created INTEGER NOT NULL, time_updated INTEGER NOT NULL, model TEXT,
                        cost REAL NOT NULL DEFAULT 0, tokens_input INTEGER NOT NULL DEFAULT 0,
                        tokens_output INTEGER NOT NULL DEFAULT 0,
                        tokens_reasoning INTEGER NOT NULL DEFAULT 0,
                        tokens_cache_read INTEGER NOT NULL DEFAULT 0,
                        tokens_cache_write INTEGER NOT NULL DEFAULT 0
                    );
                    CREATE TABLE session_message (
                        id TEXT PRIMARY KEY, session_id TEXT NOT NULL, type TEXT NOT NULL,
                        seq INTEGER NOT NULL, time_created INTEGER NOT NULL,
                        time_updated INTEGER NOT NULL, data TEXT NOT NULL
                    );
                    INSERT INTO session VALUES
                        ('aggregate-shared', '/tmp/shared', 'Aggregate', 1000, 2000,
                         '{{"id":"gpt-shared","providerID":"test"}}', 0,
                         {aggregate_input}, {aggregate_output}, 0, 0, 0);
                    INSERT INTO session_message VALUES
                        ('a1', 'aggregate-shared', 'assistant', 1, 1000, 1000,
                         '{{"time":{{"created":1000}},"model":{{"id":"gpt-shared","providerID":"test"}},"tokens":{{"input":10,"output":5,"total":15}},"content":[]}}');"#
                ))
                .unwrap();
        }

        let root = TempDir::new().unwrap();
        // Each sibling is more complete for a different monotonic counter. The
        // merged residual must keep the component-wise maxima and normalize
        // its total to match those merged buckets.
        create_database(&root.path().join("complete.db"), 100, 10);
        create_database(&root.path().join("partial.db"), 60, 20);
        let scan = scan_opencode_roots(&[root.path().to_path_buf()], None, false).unwrap();
        let usage = &scan.conversations[0].usage;
        assert_eq!(usage.len(), 2);
        assert_eq!(usage.iter().map(|row| row.total_tokens).sum::<u64>(), 120);
        assert_eq!(
            usage
                .iter()
                .filter(|row| row
                    .source_event_id
                    .as_deref()
                    .is_some_and(|id| id == "opencode-session-aggregate:aggregate-shared"))
                .count(),
            1
        );
    }

    #[test]
    fn incremental_database_scan_merges_unchanged_sibling_copies() {
        fn create_database(path: &Path, rich: bool) {
            let connection = Connection::open(path).unwrap();
            connection
                .execute_batch(
                    "CREATE TABLE session (
                        id TEXT PRIMARY KEY, directory TEXT NOT NULL, title TEXT NOT NULL,
                        time_created INTEGER NOT NULL, time_updated INTEGER NOT NULL, model TEXT
                     );
                     CREATE TABLE session_message (
                        id TEXT PRIMARY KEY, session_id TEXT NOT NULL, type TEXT NOT NULL,
                        seq INTEGER NOT NULL, time_created INTEGER NOT NULL,
                        time_updated INTEGER NOT NULL, data TEXT NOT NULL
                     );
                     INSERT INTO session VALUES
                        ('shared-session', '/tmp/shared', 'Shared', 1000, 2000, NULL);",
                )
                .unwrap();
            if rich {
                connection
                    .execute_batch(
                        r#"INSERT INTO session_message VALUES
                            ('u1', 'shared-session', 'user', 1, 1000, 1000,
                             '{"time":{"created":1000},"text":"richer canonical user"}'),
                            ('a1', 'shared-session', 'assistant', 2, 2000, 2000,
                             '{"time":{"created":2000},"content":[{"type":"text","text":"richer canonical answer"}]}');"#,
                    )
                    .unwrap();
            } else {
                connection
                    .execute_batch(
                        r#"INSERT INTO session_message VALUES
                            ('a1', 'shared-session', 'assistant', 1, 2000, 2000,
                             '{"time":{"created":2000},"content":[{"type":"text","text":"poorer copy"}]}');"#,
                    )
                    .unwrap();
            }
        }

        let root = TempDir::new().unwrap();
        let rich = root.path().join("rich.db");
        let poor = root.path().join("poor.db");
        create_database(&rich, true);
        std::fs::OpenOptions::new()
            .write(true)
            .open(&rich)
            .unwrap()
            .set_times(
                std::fs::FileTimes::new()
                    .set_modified(std::time::UNIX_EPOCH + std::time::Duration::from_secs(1)),
            )
            .unwrap();
        create_database(&poor, false);

        let connector = OpenCodeConnector {
            storage_root: None,
            data_root: Some(root.path().to_path_buf()),
            fork_data_roots: Vec::new(),
            db_override: None,
            recover_orphans: false,
        };
        let since = chrono::Utc::now().timestamp_millis() - 60_000;
        let conversations = connector
            .scan(&connector.default_roots(), Some(since))
            .unwrap();

        assert_eq!(conversations.len(), 1);
        assert_eq!(conversations[0].messages.len(), 3);
        assert!(
            conversations[0]
                .full_text()
                .contains("richer canonical user")
        );
        assert!(conversations[0].full_text().contains("poorer copy"));
    }

    #[test]
    fn fork_data_root_copies_keep_one_canonical_source_path() {
        fn create_database(path: &Path, sessions: &[&str]) {
            let connection = Connection::open(path).unwrap();
            connection
                .execute_batch(
                    "CREATE TABLE session (
                        id TEXT PRIMARY KEY, directory TEXT NOT NULL, title TEXT NOT NULL,
                        time_created INTEGER NOT NULL, time_updated INTEGER NOT NULL, model TEXT
                     );
                     CREATE TABLE session_message (
                        id TEXT PRIMARY KEY, session_id TEXT NOT NULL, type TEXT NOT NULL,
                        seq INTEGER NOT NULL, time_created INTEGER NOT NULL,
                        time_updated INTEGER NOT NULL, data TEXT NOT NULL
                     );",
                )
                .unwrap();
            for session in sessions {
                connection
                    .execute(
                        "INSERT INTO session VALUES (?1, '/work', ?1, 1000, 2000, NULL)",
                        [session],
                    )
                    .unwrap();
                connection
                    .execute(
                        r#"INSERT INTO session_message VALUES
                            (?1 || '-u1', ?1, 'user', 1, 1000, 1000,
                             '{"time":{"created":1000},"text":"hello"}')"#,
                        [session],
                    )
                    .unwrap();
            }
        }
        fn age(path: &Path) {
            std::fs::OpenOptions::new()
                .write(true)
                .open(path)
                .unwrap()
                .set_times(
                    std::fs::FileTimes::new()
                        .set_modified(std::time::UNIX_EPOCH + std::time::Duration::from_secs(1)),
                )
                .unwrap();
        }

        let home = TempDir::new().unwrap();
        let upstream = home.path().join("opencode");
        let fork = home.path().join("shuvcode");
        std::fs::create_dir_all(&upstream).unwrap();
        std::fs::create_dir_all(&fork).unwrap();
        create_database(&upstream.join("opencode.db"), &["copied"]);
        age(&upstream.join("opencode.db"));
        create_database(&fork.join("opencode.db"), &["copied", "fork-only"]);

        let connector = OpenCodeConnector {
            storage_root: None,
            data_root: Some(upstream.clone()),
            fork_data_roots: vec![fork.clone()],
            db_override: None,
            recover_orphans: false,
        };
        let roots = connector.default_roots();
        assert_eq!(roots.len(), 2);

        // Only the fork changed, but the copied session keeps the same source
        // path a full scan assigns it.
        let since = chrono::Utc::now().timestamp_millis() - 60_000;
        let incremental = connector.scan(&roots, Some(since)).unwrap();
        let full = connector.scan(&roots, None).unwrap();
        let paths = |conversations: &[Conversation]| {
            conversations
                .iter()
                .map(|conversation| {
                    (
                        conversation.external_id.clone().unwrap(),
                        conversation.source_path.clone(),
                    )
                })
                .collect::<Vec<_>>()
        };
        assert_eq!(paths(&incremental), paths(&full));
        let copied_source = database_source_path(&upstream, Agent::OpenCode, "copied");
        let fork_only_source = database_source_path(&fork, Agent::OpenCode, "fork-only");
        assert!(
            paths(&full).contains(&("copied".to_string(), copied_source.clone()))
                && paths(&full).contains(&("fork-only".to_string(), fork_only_source.clone()))
        );

        // With nothing changed, the backstop recognises the canonical copy as
        // indexed and recovers only sessions that are really missing.
        age(&fork.join("opencode.db"));
        assert!(connector.scan(&roots, Some(since)).unwrap().is_empty());
        let recovered = connector
            .scan_unindexed_sources(&roots, Some(since), &|path| Ok(path == copied_source))
            .unwrap();
        assert_eq!(
            paths(&recovered),
            vec![("fork-only".to_string(), fork_only_source)]
        );
    }

    /// A v2 database holding `sessions` as `(id, answer)`; every session has a
    /// prompt and one assistant reply with usage.
    fn create_streaming_database(path: &Path, sessions: &[(String, String)]) {
        let connection = Connection::open(path).unwrap();
        connection
            .execute_batch(
                r#"CREATE TABLE session (
                    id TEXT PRIMARY KEY, directory TEXT NOT NULL, title TEXT NOT NULL,
                    time_created INTEGER NOT NULL, time_updated INTEGER NOT NULL, model TEXT
                );
                CREATE TABLE session_message (
                    id TEXT PRIMARY KEY, session_id TEXT NOT NULL, type TEXT NOT NULL,
                    seq INTEGER NOT NULL, time_created INTEGER NOT NULL,
                    time_updated INTEGER NOT NULL, data TEXT NOT NULL
                );"#,
            )
            .unwrap();
        for (index, (id, answer)) in sessions.iter().enumerate() {
            let created = 1_000 + index as i64 * 10;
            connection
                .execute(
                    "INSERT INTO session VALUES (?1, '/tmp/project', ?1, ?2, ?3, \
                     '{\"id\":\"gpt-test\",\"providerID\":\"test\"}')",
                    rusqlite::params![id, created, created + 5],
                )
                .unwrap();
            connection
                .execute(
                    "INSERT INTO session_message VALUES (?1, ?2, 'user', 1, ?3, ?3, ?4)",
                    rusqlite::params![
                        format!("{id}-u"),
                        id,
                        created,
                        format!(r#"{{"time":{{"created":{created}}},"text":"prompt {id}"}}"#),
                    ],
                )
                .unwrap();
            connection
                .execute(
                    "INSERT INTO session_message VALUES (?1, ?2, 'assistant', 2, ?3, ?3, ?4)",
                    rusqlite::params![
                        format!("{id}-{answer}"),
                        id,
                        created + 1,
                        format!(
                            r#"{{"time":{{"created":{}}},"model":{{"id":"gpt-test","providerID":"test"}},"tokens":{{"input":3,"output":2,"total":5}},"content":[{{"type":"text","text":"{answer}"}}]}}"#,
                            created + 1
                        ),
                    ],
                )
                .unwrap();
        }
    }

    fn by_source_path(mut conversations: Vec<Conversation>) -> Vec<serde_json::Value> {
        conversations.sort_by(|left, right| left.source_path.cmp(&right.source_path));
        conversations
            .iter()
            .map(|conversation| serde_json::to_value(conversation).unwrap())
            .collect()
    }

    #[test]
    fn streaming_scan_matches_buffered_scan_across_copied_sessions() {
        let root = TempDir::new().unwrap();
        let fork = TempDir::new().unwrap();
        create_opencode_tree(&root.path().join("storage"));
        // More copied sessions than one merge batch, plus sessions found in
        // a single store, spread over two databases and a fork family.
        let shared = (0..SHARED_SESSION_BATCH + 6)
            .map(|index| format!("shared-{index:03}"))
            .collect::<Vec<_>>();
        let mut first = shared
            .iter()
            .map(|id| (id.clone(), "first".to_string()))
            .collect::<Vec<_>>();
        first.push(("only-first".to_string(), "alone".to_string()));
        // Copies in the second store span every merge batch.
        let mut second = shared
            .iter()
            .map(|id| (id.clone(), "second".to_string()))
            .collect::<Vec<_>>();
        second.push(("only-second".to_string(), "alone".to_string()));
        let forked = shared[5..20]
            .iter()
            .map(|id| (id.clone(), "forked".to_string()))
            .chain([("only-fork".to_string(), "alone".to_string())])
            .collect::<Vec<_>>();
        create_streaming_database(&root.path().join("opencode.db"), &first);
        create_streaming_database(&root.path().join("opencode-local.db"), &second);
        create_streaming_database(&fork.path().join("opencode.db"), &forked);
        let roots = [root.path().to_path_buf(), fork.path().to_path_buf()];

        let buffered = scan_opencode_roots(&roots, None, false).unwrap();
        assert!(buffered.complete);
        let buffered_count = buffered.conversations.len();
        assert_eq!(buffered_count, shared.len() + 4);

        let mut streamed = Vec::new();
        let summary = scan_opencode_roots_streaming(&roots, None, false, &mut |conversation| {
            streamed.push(conversation);
            Ok(())
        })
        .unwrap();
        assert!(summary.complete);
        assert_eq!(summary.conversations, buffered_count);
        assert_eq!(
            by_source_path(streamed),
            by_source_path(buffered.conversations)
        );

        // The connector's streaming scan (used by receipts and incremental
        // runs) is the streaming path.
        let connector = OpenCodeConnector::with_homes(None);
        let mut via_connector = 0;
        connector
            .scan_streaming(&roots, None, &mut |_| {
                via_connector += 1;
                Ok(())
            })
            .unwrap();
        assert_eq!(via_connector, buffered_count);
    }

    #[test]
    fn incomplete_legacy_inventory_falls_back_to_the_buffered_scan() {
        let root = TempDir::new().unwrap();
        let storage = root.path().join("storage");
        create_opencode_tree(&storage);
        fs::write(storage.join("session/proj1/malformed.json"), "NOT JSON").unwrap();
        // A database copy of the legacy session must still be merged with it.
        create_streaming_database(
            &root.path().join("opencode.db"),
            &[
                ("sess1".to_string(), "database copy".to_string()),
                ("only-db".to_string(), "alone".to_string()),
            ],
        );
        let (_, inventory_complete) = inventory_legacy_session_ids(&storage).unwrap();
        assert!(!inventory_complete);
        let roots = [root.path().to_path_buf()];

        let buffered = scan_opencode_roots(&roots, None, false).unwrap();
        let mut streamed = Vec::new();
        let summary = scan_opencode_roots_streaming(&roots, None, false, &mut |conversation| {
            streamed.push(conversation);
            Ok(())
        })
        .unwrap();
        assert!(!summary.complete, "an incomplete inventory must be retried");
        assert_eq!(summary.conversations, 2);
        let merged = streamed
            .iter()
            .find(|conversation| conversation.external_id.as_deref() == Some("sess1"))
            .unwrap();
        assert!(merged.full_text().contains("database copy"));
        assert!(merged.full_text().contains("Hello, can you help me?"));
        assert_eq!(
            by_source_path(streamed),
            by_source_path(buffered.conversations)
        );
    }

    #[test]
    fn streaming_scan_propagates_visitor_errors() {
        let root = TempDir::new().unwrap();
        create_streaming_database(
            &root.path().join("opencode.db"),
            &[
                ("one".to_string(), "a".to_string()),
                ("two".to_string(), "b".to_string()),
            ],
        );
        let mut calls = 0;
        let error =
            scan_opencode_roots_streaming(&[root.path().to_path_buf()], None, false, &mut |_| {
                calls += 1;
                anyhow::bail!("sqlite write failed")
            })
            .unwrap_err();
        assert_eq!(calls, 1);
        assert_eq!(error.to_string(), "sqlite write failed");
    }

    #[test]
    fn family_virtual_root_only_widens_existing_files_and_filters_stores() {
        let missing_db = Path::new("/view/home/opencode.db");
        assert_eq!(family_virtual_root(missing_db), missing_db);
        let missing_sqlite = Path::new("/view/home/opencode.sqlite");
        assert_eq!(family_virtual_root(missing_sqlite), missing_sqlite);
        assert!(is_database_file(missing_db));
        assert!(!is_database_file(missing_sqlite));
        assert!(is_family_store_path(
            Path::new("/view/home"),
            Path::new("/view/home/sibling.db")
        ));
        assert!(!is_family_store_path(
            Path::new("/view/home"),
            Path::new("/view/home/sibling.sqlite")
        ));
        assert!(is_family_store_path(
            Path::new("/view/home"),
            Path::new("/view/home/storage/session/proj/s.json")
        ));
        for kind in ["session", "message", "part"] {
            assert!(is_family_store_path(
                Path::new("/view/home"),
                &Path::new("/view/home").join(kind).join("proj/s.json")
            ));
        }
        assert!(!is_family_store_path(
            Path::new("/view/home"),
            Path::new("/view/home/.claude/projects/-w/s.jsonl")
        ));
    }

    #[test]
    fn missing_open_code_db_root_does_not_widen_discovery_or_containment() {
        let home = TempDir::new().unwrap();
        let directory = home.path().join(".local/share/opencode");
        std::fs::create_dir_all(&directory).unwrap();
        create_streaming_database(
            &directory.join("sibling.db"),
            &[("only-sibling".to_string(), "answer".to_string())],
        );
        let missing = directory.join("custom.db");
        assert_eq!(family_virtual_root(&missing), missing);
        let connector = OpenCodeConnector::with_homes(Some(home.path().to_path_buf()));
        assert_eq!(
            connector
                .auxiliary_read_roots(std::slice::from_ref(&missing))
                .as_slice(),
            std::slice::from_ref(&missing)
        );
        let families = discover_opencode_families(std::slice::from_ref(&missing), false);
        assert_eq!(families.len(), 1);
        assert!(
            families[0].1.databases.is_empty(),
            "discovery must not widen a missing OPENCODE_DB path"
        );
    }

    #[test]
    fn streaming_scan_skips_unchanged_families() {
        let root = TempDir::new().unwrap();
        let database = root.path().join("opencode.db");
        create_streaming_database(&database, &[("one".to_string(), "a".to_string())]);
        let future = chrono::Utc::now().timestamp_millis() + 60_000;
        let summary = scan_opencode_roots_streaming(
            &[root.path().to_path_buf()],
            Some(future),
            false,
            &mut |_| panic!("an unchanged family must not be parsed"),
        )
        .unwrap();
        assert_eq!(summary.conversations, 0);
        assert!(summary.complete);
    }

    #[test]
    fn targeted_scan_emits_only_targeted_single_copy_and_selected_shared_sessions() {
        let root = TempDir::new().unwrap();
        let first = root.path().join("opencode.db");
        let second = root.path().join("opencode-local.db");
        create_streaming_database(
            &first,
            &[
                ("only-first".to_string(), "first alone".to_string()),
                ("shared".to_string(), "first copy".to_string()),
            ],
        );
        create_streaming_database(
            &second,
            &[
                ("only-second".to_string(), "second alone".to_string()),
                ("shared".to_string(), "second copy".to_string()),
            ],
        );
        let connector = OpenCodeConnector {
            storage_root: None,
            data_root: Some(root.path().to_path_buf()),
            fork_data_roots: Vec::new(),
            db_override: None,
            recover_orphans: false,
        };
        let roots = connector.default_roots();
        let mut emitted = Vec::new();
        let summary = connector
            .scan_paths_streaming(
                &roots,
                &HashSet::from([first.clone()]),
                &mut |conversation| {
                    emitted.push(conversation);
                    Ok(())
                },
            )
            .unwrap();
        assert!(summary.complete);
        assert_eq!(summary.conversations, 2);

        let mut ids: Vec<_> = emitted
            .iter()
            .map(|conversation| conversation.external_id.clone().unwrap())
            .collect();
        ids.sort();
        assert_eq!(ids, ["only-first", "shared"]);
        let shared = emitted
            .iter()
            .find(|conversation| conversation.external_id.as_deref() == Some("shared"))
            .unwrap();
        assert!(shared.full_text().contains("first copy"));
        assert!(shared.full_text().contains("second copy"));
        assert!(
            !emitted
                .iter()
                .any(|conversation| conversation.external_id.as_deref() == Some("only-second"))
        );

        // An unexpected target layout falls back to scanning every store.
        let mut fallback = Vec::new();
        let summary = connector
            .scan_paths_streaming(
                &roots,
                &HashSet::from([root.path().join("unexpected.json")]),
                &mut |conversation| {
                    fallback.push(conversation);
                    Ok(())
                },
            )
            .unwrap();
        assert!(summary.complete);
        assert_eq!(summary.conversations, 3);
        let mut fallback_ids: Vec<_> = fallback
            .iter()
            .map(|conversation| conversation.external_id.clone().unwrap())
            .collect();
        fallback_ids.sort();
        assert_eq!(fallback_ids, ["only-first", "only-second", "shared"]);

        let (_, inventory) = connector
            .scan_paths_streaming_tracked(
                &roots,
                &HashSet::from([root.path().join("unexpected.json")]),
                &HashMap::new(),
                &mut |_| Ok(()),
            )
            .unwrap();
        assert!(inventory.unwrap().full_scan);
    }

    #[test]
    fn targeted_scan_merges_shared_legacy_copy_and_skips_untouched_legacy_sessions() {
        let root = TempDir::new().unwrap();
        let storage = root.path().join("storage");
        create_opencode_tree(&storage);
        let database = root.path().join("changed.db");
        let connection = Connection::open(&database).unwrap();
        connection
            .execute_batch(
                r#"CREATE TABLE session (
                    id TEXT PRIMARY KEY, directory TEXT NOT NULL, title TEXT NOT NULL,
                    time_created INTEGER NOT NULL, time_updated INTEGER NOT NULL, model TEXT
                );
                CREATE TABLE session_message (
                    id TEXT PRIMARY KEY, session_id TEXT NOT NULL, type TEXT NOT NULL,
                    seq INTEGER NOT NULL, time_created INTEGER NOT NULL,
                    time_updated INTEGER NOT NULL, data TEXT NOT NULL
                );
                INSERT INTO session VALUES
                    ('sess1', '/tmp/db', 'DB copy', 1000, 2000, NULL),
                    ('db-only', '/tmp/db', 'DB only', 1000, 2000, NULL);
                INSERT INTO session_message VALUES
                    ('db-a1', 'sess1', 'assistant', 1, 2000, 2000,
                     '{"time":{"created":2000},"content":[{"type":"text","text":"changed DB content"}]}'),
                    ('db-a2', 'db-only', 'assistant', 1, 2000, 2000,
                     '{"time":{"created":2000},"content":[{"type":"text","text":"only database content"}]}');"#,
            )
            .unwrap();
        drop(connection);

        let connector = OpenCodeConnector {
            storage_root: None,
            data_root: Some(root.path().to_path_buf()),
            fork_data_roots: Vec::new(),
            db_override: None,
            recover_orphans: false,
        };
        let mut emitted = Vec::new();
        let summary = connector
            .scan_paths_streaming(
                &connector.default_roots(),
                &HashSet::from([database]),
                &mut |conversation| {
                    emitted.push(conversation);
                    Ok(())
                },
            )
            .unwrap();
        assert!(summary.complete);
        let mut ids: Vec<_> = emitted
            .iter()
            .map(|conversation| conversation.external_id.clone().unwrap())
            .collect();
        ids.sort();
        assert_eq!(ids, ["db-only", "sess1"]);
        let merged = emitted
            .iter()
            .find(|conversation| conversation.external_id.as_deref() == Some("sess1"))
            .unwrap();
        assert!(merged.full_text().contains("Sure, I can help!"));
        assert!(merged.full_text().contains("changed DB content"));
    }

    #[test]
    fn legacy_store_beside_database_is_not_targeted_by_database_receipt() {
        let root = TempDir::new().unwrap();
        // Legacy transcript trees sit directly beside the SQLite database in
        // the shared family directory.
        create_opencode_tree(root.path());
        let database = root.path().join("opencode.db");
        create_streaming_database(
            &database,
            &[("db-only".to_string(), "database".to_string())],
        );
        assert!(!is_legacy_store_targeted(root.path(), &database));
        assert!(is_legacy_store_targeted(
            root.path(),
            &root.path().join("session/proj1/sess1.json")
        ));
        let connector = OpenCodeConnector {
            storage_root: Some(SourceRoot::new(
                root.path().to_path_buf(),
                RootOrigin::Default,
            )),
            data_root: Some(root.path().to_path_buf()),
            fork_data_roots: Vec::new(),
            db_override: None,
            recover_orphans: false,
        };
        let mut emitted = Vec::new();
        let (summary, inventory) = connector
            .scan_paths_streaming_tracked(
                &connector.default_roots(),
                &HashSet::from([database]),
                &HashMap::new(),
                &mut |conversation| {
                    emitted.push(conversation);
                    Ok(())
                },
            )
            .unwrap();
        assert!(summary.complete);
        let ids: Vec<_> = emitted
            .iter()
            .map(|conversation| conversation.external_id.clone().unwrap())
            .collect();
        assert_eq!(ids, ["db-only"]);
        let inventory = inventory.unwrap();
        assert!(!inventory.contributed.contains_key(root.path()));
    }

    #[test]
    fn targeted_scan_streams_single_copy_survivors_without_batched_merge() {
        let root = TempDir::new().unwrap();
        let first = root.path().join("opencode.db");
        let second = root.path().join("opencode-local.db");
        create_streaming_database(&first, &[("target-only".to_string(), "target".to_string())]);
        create_streaming_database(
            &second,
            &[
                ("survivor".to_string(), "surviving copy".to_string()),
                ("untouched".to_string(), "untouched".to_string()),
            ],
        );
        let connector = OpenCodeConnector {
            storage_root: None,
            data_root: Some(root.path().to_path_buf()),
            fork_data_roots: Vec::new(),
            db_override: None,
            recover_orphans: false,
        };
        let roots = connector.default_roots();
        let mut previous = HashMap::new();
        previous.insert(first.clone(), HashSet::from(["survivor".to_string()]));
        BATCHED_DATABASE_SCANS.with(|count| count.set(0));
        let mut emitted = Vec::new();
        let (summary, inventory) = connector
            .scan_paths_streaming_tracked(
                &roots,
                &HashSet::from([first]),
                &previous,
                &mut |conversation| {
                    emitted.push(conversation);
                    Ok(())
                },
            )
            .unwrap();
        assert!(summary.complete);
        assert_eq!(
            BATCHED_DATABASE_SCANS.with(|count| count.get()),
            0,
            "single-copy survivors must be streamed without a batched merge scan"
        );
        let mut ids: Vec<_> = emitted
            .iter()
            .map(|conversation| conversation.external_id.clone().unwrap())
            .collect();
        ids.sort();
        assert_eq!(ids, ["survivor", "target-only"]);
        let survivor = emitted
            .iter()
            .find(|conversation| conversation.external_id.as_deref() == Some("survivor"))
            .unwrap();
        assert!(survivor.full_text().contains("surviving copy"));
        assert!(
            !emitted
                .iter()
                .any(|conversation| conversation.external_id.as_deref() == Some("untouched"))
        );
        let inventory = inventory.unwrap();
        assert!(
            inventory
                .contributed
                .get(&second)
                .is_some_and(|ids| ids.contains("survivor"))
        );
    }

    #[test]
    fn directory_named_like_database_is_not_a_database_file() {
        let root = TempDir::new().unwrap();
        let legacy_dir = root.path().join("storage.db");
        create_opencode_tree(&legacy_dir);
        assert!(!is_database_file(&legacy_dir));
        assert!(is_store_targeted(
            &legacy_dir,
            &legacy_dir.join("session/proj1/sess1.json")
        ));
        // Targeting the legacy store itself must not treat it as an
        // unbaselined sibling that forces a full scan.
        assert!(!targeted_store_needs_full_scan(
            std::slice::from_ref(&legacy_dir),
            &HashSet::from([legacy_dir.join("session/proj1/sess1.json")]),
            &|_| false,
        ));
    }

    #[test]
    fn targeted_scan_chunks_legacy_single_copy_survivors() {
        let root = TempDir::new().unwrap();
        let storage = root.path().join("storage");
        let ids: Vec<String> = (0..SHARED_SESSION_BATCH + 6)
            .map(|index| format!("legacy-survivor-{index:03}"))
            .collect();
        for id in &ids {
            let session_dir = storage.join("session/proj1");
            let message_dir = storage.join("message").join(id);
            let message_id = format!("{id}-m");
            let part_id = format!("{id}-p");
            let part_dir = storage.join("part").join(&message_id);
            fs::create_dir_all(&session_dir).unwrap();
            fs::create_dir_all(&message_dir).unwrap();
            fs::create_dir_all(&part_dir).unwrap();
            fs::write(
                session_dir.join(format!("{id}.json")),
                format!(
                    r#"{{"id":"{id}","projectID":"proj1","directory":"/tmp/legacy","title":"{id}","time":{{"created":1000,"updated":2000}}}}"#
                ),
            )
            .unwrap();
            fs::write(
                message_dir.join(format!("{message_id}.json")),
                format!(
                    r#"{{"id":"{message_id}","sessionID":"{id}","role":"assistant","time":{{"created":2000}},"model":{{"modelID":"gpt-legacy"}}}}"#
                ),
            )
            .unwrap();
            fs::write(
                part_dir.join(format!("{part_id}.json")),
                format!(
                    r#"{{"id":"{part_id}","messageID":"{message_id}","type":"text","text":"legacy survivor {id}"}}"#
                ),
            )
            .unwrap();
        }
        let database = root.path().join("trigger.db");
        create_streaming_database(
            &database,
            &[("target-only".to_string(), "target".to_string())],
        );
        let connector = OpenCodeConnector {
            storage_root: Some(SourceRoot::new(storage.clone(), RootOrigin::Default)),
            data_root: Some(root.path().to_path_buf()),
            fork_data_roots: Vec::new(),
            db_override: None,
            recover_orphans: false,
        };
        let roots = connector.default_roots();
        let mut previous = HashMap::new();
        previous.insert(database.clone(), ids.iter().cloned().collect());
        BATCHED_DATABASE_SCANS.with(|count| count.set(0));
        LEGACY_STORE_SCANS.with(|count| count.set(0));
        let mut emitted = Vec::new();
        let (summary, inventory) = connector
            .scan_paths_streaming_tracked(
                &roots,
                &HashSet::from([database]),
                &previous,
                &mut |conversation| {
                    emitted.push(conversation);
                    Ok(())
                },
            )
            .unwrap();
        assert!(summary.complete);
        assert_eq!(summary.conversations, ids.len() + 1);
        assert_eq!(
            LEGACY_STORE_SCANS.with(|count| count.get()),
            ids.len().div_ceil(SHARED_SESSION_BATCH),
            "legacy survivors are scanned in bounded batches"
        );
        assert_eq!(BATCHED_DATABASE_SCANS.with(|count| count.get()), 0);
        let inventory = inventory.unwrap();
        assert_eq!(
            inventory.contributed.get(&storage).map(HashSet::len),
            Some(ids.len())
        );
    }
}
