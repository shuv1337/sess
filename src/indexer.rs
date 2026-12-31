use std::cell::RefCell;
use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::{Context, Result};

use crate::connectors::source_home::{
    DigestCache, Normalized, SourceHomeConfig, SourceHomeContext, apply_source_digests,
    is_sqlite_store, warn_containment,
};
use crate::connectors::{Connector, ScanSummary, StoreSessionInventory, all_connectors};
use crate::connectors::{cursor, opencode, parse_database_source_path};
use crate::model::{Agent, Conversation};
use crate::receipts;
use crate::redaction::{
    REDACTOR_VERSION, RedactionCounts, RedactionMigrationReport, RedactionMigrationState, Redactor,
};
use crate::search::{SemanticIndex, TantivyIndex};
use crate::storage::sqlite::{
    HostScanState, MissingSource, StaleDeletionSummary, TANTIVY_DOC_VERSION_KEY,
    VerifiedReceiptDigest,
};
use crate::storage::{Storage, UpsertOutcome};

pub const REDACTION_MIGRATION_IN_PROGRESS_KEY: &str = "redaction_migration_in_progress";
pub const REDACTION_MIGRATION_STATE_KEY: &str = "redaction_migration_state";
const REDACTION_MIGRATION_BATCH_SIZE: usize = 250;

/// Index progress information
#[derive(Debug, Clone)]
pub struct IndexProgress {
    pub agent: Agent,
    pub files_scanned: usize,
    pub files_total: usize,
    pub conversations_indexed: usize,
}

/// Index statistics
#[derive(Debug, Clone, Default)]
pub struct IndexStats {
    pub conversations_indexed: usize,
    pub conversations_updated: usize,
    pub conversations_inserted: usize,
    pub messages_indexed: usize,
    pub files_scanned: usize,
    pub time_ms: u64,
    pub redactions: RedactionCounts,
}

/// Version of the Tantivy document format written by this binary.
///
/// Bump when the per-document field layout changes in a way that requires a
/// rebuild of derived documents (e.g. v2: missing workspaces are indexed as
/// an empty `workspace` term so project-scoped filters can match them; v3:
/// every document carries its conversation's `host`).
const TANTIVY_DOC_VERSION: &str = "3";
const SCAN_WATERMARK_SLACK_MS: i64 = 2_000;

#[derive(Debug, Clone, PartialEq, Eq)]
struct ConnectorScanPlan {
    since_ts: Option<i64>,
    root_fingerprint: String,
}

/// Main indexer that orchestrates scanning and indexing
pub struct Indexer {
    storage: Storage,
    tantivy: TantivyIndex,
    semantic: Option<SemanticIndex>,
    data_dir: PathBuf,
    redactor: Redactor,
    /// Host stamped on every conversation this indexer scans locally.
    host: String,
    /// Fault injection for crash-recovery tests.
    receipt_crash_before_tantivy_commit: bool,
    /// Fault injection: fail the next Tantivy rebuild before it writes.
    fail_next_tantivy_rebuild: bool,
    /// How receipt batches wait for files the receiver is still updating.
    receipt_settle: receipts::ReceiptSettle,
    /// Test hook run before each receipt verification pass.
    receipt_verify_hook: Option<ReceiptVerifyHook>,
}

impl Indexer {
    /// Create a new indexer
    pub fn new(data_dir: &PathBuf, enable_semantic: bool) -> Result<Self> {
        let redactor = Redactor::load_default()?;
        Self::new_with_redactor(data_dir.as_path(), enable_semantic, redactor)
    }

    pub fn new_with_redactor(
        data_dir: &Path,
        enable_semantic: bool,
        redactor: Redactor,
    ) -> Result<Self> {
        let db_path = data_dir.join("sess.db");
        let tantivy_path = data_dir.join("tantivy");

        let storage = Storage::new(&db_path)?;
        let host = storage.default_host()?;
        // Don't start writer here - only start it when actually indexing
        // This avoids holding an exclusive file lock when just reading
        let tantivy = TantivyIndex::open_or_create(&tantivy_path)?;

        let semantic = if enable_semantic {
            match SemanticIndex::new(data_dir) {
                Ok(idx) => {
                    tracing::info!("Semantic search enabled");
                    Some(idx)
                }
                Err(e) => {
                    tracing::warn!(
                        "Failed to initialize semantic search: {}. Use --no-semantic to suppress this warning.",
                        e
                    );
                    None
                }
            }
        } else {
            None
        };

        Ok(Self {
            storage,
            tantivy,
            semantic,
            data_dir: data_dir.to_path_buf(),
            redactor,
            host,
            receipt_crash_before_tantivy_commit: false,
            fail_next_tantivy_rebuild: false,
            receipt_settle: receipts::ReceiptSettle::default(),
            receipt_verify_hook: None,
        })
    }

    /// How long receipt batches wait for a file the archive receiver is
    /// still updating to gain its newer receipt.
    pub fn set_receipt_settle(&mut self, settle: receipts::ReceiptSettle) {
        self.receipt_settle = settle;
    }

    /// Test hook: run `hook` at each [`receipts::VerifyHookPoint`] of a
    /// receipt verification pass, where a concurrent receive could land.
    #[doc(hidden)]
    pub fn set_receipt_verify_hook(
        &mut self,
        hook: impl FnMut(receipts::VerifyHookPoint) + Send + 'static,
    ) {
        self.receipt_verify_hook = Some(Box::new(hook));
    }

    /// Test hook: make the next receipt batch stop after its SQLite writes and
    /// before its Tantivy commit, as a crash there would. Drop the indexer
    /// afterwards so its uncommitted Tantivy documents are discarded.
    #[doc(hidden)]
    pub fn inject_receipt_crash_before_tantivy_commit(&mut self) {
        self.receipt_crash_before_tantivy_commit = true;
    }

    /// Run a full index from scratch
    pub fn full_index(&mut self) -> Result<IndexStats> {
        if self.has_source_homes()? {
            return self.index_source_homes(true, None);
        }
        self.index_with_connectors(&all_connectors(), true)
    }

    /// Run an incremental index
    pub fn incremental_index(&mut self) -> Result<IndexStats> {
        if self.has_source_homes()? {
            return self.index_source_homes(false, None);
        }
        self.index_with_connectors(&all_connectors(), false)
    }

    /// Whether this data directory indexes configured source homes (other
    /// hosts' archived homes) instead of the local home.
    pub fn has_source_homes(&self) -> Result<bool> {
        Ok(!self.storage.source_homes()?.is_empty())
    }

    fn index_with_connectors(
        &mut self,
        connectors: &[Box<dyn Connector>],
        full: bool,
    ) -> Result<IndexStats> {
        let start = std::time::Instant::now();
        let mut stats = IndexStats::default();
        self.tantivy.start_writer()?;

        // The next incremental cursor is taken before any source is read, so
        // a write that lands after a connector's read is newer than it.
        let scan_started_at = chrono::Utc::now().timestamp_millis();
        let since_ts = Self::scan_since_ts_from(Some(&self.storage), full)?;
        if !full {
            tracing::info!("Incremental index since: {:?}", since_ts);
        }

        let detected_agents: HashSet<Agent> = connectors
            .iter()
            .filter(|c| c.detect())
            .map(|c| c.agent())
            .collect();
        let mut observed_root_fingerprints = HashMap::new();
        let mut completed_agents = HashSet::new();
        let mut changed_ids = Vec::new();
        let host = self.host.clone();

        let ingest = (|| -> Result<()> {
            for connector in connectors {
                let agent = connector.agent();
                if !detected_agents.contains(&agent) {
                    observed_root_fingerprints
                        .insert(agent, Self::discovered_root_fingerprint(&[]));
                    if full {
                        tracing::debug!("Agent {} not detected, skipping", agent);
                    }
                    continue;
                }

                let roots = connector.default_roots();
                let plan = if full {
                    tracing::info!("Scanning {} sessions...", agent);
                    ConnectorScanPlan {
                        since_ts: None,
                        root_fingerprint: Self::discovered_root_fingerprint(&roots),
                    }
                } else {
                    self.connector_scan_plan(connector.as_ref(), &roots, since_ts)?
                };
                observed_root_fingerprints.insert(agent, plan.root_fingerprint);

                // The recovery scan used to run before ingesting this
                // connector's rows. Keep its known-source lookup at that point.
                let last_id = if plan.since_ts.is_some() {
                    self.storage.last_conversation_id()?
                } else {
                    0
                };
                // These callbacks share a connection; each borrows it only
                // for the duration of a lookup or a conversation write.
                let storage = RefCell::new(&mut self.storage);
                let (summary, _, recovered_opencode) = Self::scan_connector(
                    connector.as_ref(),
                    &roots,
                    plan.since_ts,
                    &|path| {
                        storage.borrow().has_source_key_at(
                            &host,
                            agent,
                            &path.to_string_lossy(),
                            last_id,
                        )
                    },
                    &mut |mut conv| {
                        conv.host.clone_from(&host);
                        let mut storage = storage.borrow_mut();
                        if !full && !needs_redacted_reindex(&storage, &self.redactor, &conv)? {
                            return Ok(());
                        }
                        let redaction = self.redactor.redact_conversation(&mut conv);
                        stats.redactions.merge(&redaction.counts);
                        let outcome = storage.upsert_conversation(&conv)?;
                        if outcome.changed {
                            changed_ids.push(outcome.conversation_id);
                        }
                        Self::index_conversation(&mut self.tantivy, &conv, outcome, &mut stats)
                    },
                )?;
                if recovered_opencode {
                    storage.borrow().clear_opencode_store_sessions(&host)?;
                }
                stats.files_scanned += summary.conversations;
                if summary.complete {
                    completed_agents.insert(agent);
                } else {
                    tracing::warn!(
                        agent = agent.slug(),
                        "Connector scan was incomplete; migration cursor will be retried"
                    );
                }
            }
            Ok(())
        })();
        if let Err(error) = ingest {
            // SQLite already committed the successful upserts. Replay them
            // from SQLite in case the error happened while queuing a document.
            self.sync_interrupted_ingest(changed_ids)
                .with_context(|| format!("Could not synchronize index after: {error:#}"))?;
            return Err(error);
        }

        // Existence-based stale deletion (DB + Tantivy together).
        //
        // IMPORTANT: previously we built an "alive set" from the time-filtered
        // scan results and deleted any row not in it. Because connector scans
        // honor `since_ts`, that meant every agent whose files were unmodified
        // since the last scan had ALL of its rows wiped on the next
        // incremental run. See PLAN-stale-index.md Bug A.
        // An incomplete connector scan is not authoritative evidence that a
        // source disappeared, so only completed agents participate.
        let summary = self.delete_missing(connectors, &completed_agents)?;
        Self::log_stale_summary(if full { "full" } else { "incremental" }, &summary);

        // Commit changes
        self.tantivy.commit()?;
        for connector in connectors {
            let agent = connector.agent();
            let root_fingerprint = observed_root_fingerprints
                .get(&agent)
                .expect("every connector root set is observed before commit");
            if completed_agents.contains(&agent) || !detected_agents.contains(&agent) {
                if completed_agents.contains(&agent) {
                    self.record_connector_parser_revision(connector.as_ref())?;
                    self.record_connector_redactor_fingerprint(connector.as_ref())?;
                }
                self.record_connector_root_fingerprint(connector.as_ref(), root_fingerprint)?;
                // The per-host table mirrors the local cursor so every host
                // reports scan state the same way.
                self.storage.record_host_scan(
                    &self.host,
                    agent,
                    &HostScanState {
                        parser_revision: connector.parser_revision().map(str::to_string),
                        redactor_fingerprint: Some(self.redactor.fingerprint().to_string()),
                        root_fingerprint: Some(root_fingerprint.clone()),
                        last_scan_ts: Some(scan_started_at),
                        complete: true,
                    },
                )?;
            } else {
                self.mark_connector_scan_incomplete(connector.as_ref())?;
                self.storage.mark_host_scan_incomplete(&self.host, agent)?;
            }
        }

        // Update embeddings for changed conversations
        if self.semantic.is_some() && (full || stats.conversations_updated > 0) {
            self.index_embeddings()?;
        }

        // Update last scan timestamp
        if completed_agents.len() == detected_agents.len() {
            self.storage
                .set_meta("last_scan_ts", &scan_started_at.to_string())?;
        }

        stats.time_ms = start.elapsed().as_millis() as u64;

        if full {
            tracing::info!(
                "Full index complete: {} conversations, {} messages in {}ms",
                stats.conversations_indexed,
                stats.messages_indexed,
                stats.time_ms
            );
        } else {
            tracing::info!(
                "Incremental index complete: {} new, {} updated, {} messages in {}ms",
                stats.conversations_inserted,
                stats.conversations_updated,
                stats.messages_indexed,
                stats.time_ms
            );
        }

        Ok(stats)
    }

    /// Scan the configured source homes, or only `only_host`'s. Each host's
    /// rows, scan cursors, and stale cleanup are independent: an unavailable
    /// host is skipped and keeps every row.
    pub fn index_source_homes(
        &mut self,
        full: bool,
        only_host: Option<&str>,
    ) -> Result<IndexStats> {
        let start = std::time::Instant::now();
        let mut homes = self.storage.source_homes()?;
        if let Some(host) = only_host
            && !homes.iter().any(|home| home.host == host)
        {
            anyhow::bail!("No source home is configured for host {host}");
        }
        let mut stats = IndexStats::default();
        self.tantivy.start_writer()?;
        let scan_started_at = chrono::Utc::now().timestamp_millis();
        let mut changed_ids = Vec::new();
        let mut outcomes = Vec::new();
        let mut learned = Vec::new();
        let mut everything_complete = only_host.is_none();

        let ingest = (|| -> Result<()> {
            for config in homes
                .iter()
                .filter(|home| only_host.is_none_or(|host| host == home.host))
            {
                let context = match SourceHomeContext::open(config) {
                    Ok(context) => context,
                    Err(error) => {
                        everything_complete = false;
                        tracing::warn!(
                            host = config.host,
                            error = %format!("{error:#}"),
                            "Could not open source home; keeping its rows"
                        );
                        continue;
                    }
                };
                learned.push(context.to_config(config));
                if !context.is_available() {
                    everything_complete = false;
                    tracing::warn!(
                        host = context.host,
                        view = %context.view_root.display(),
                        "Source home is unavailable; keeping its rows"
                    );
                    continue;
                }
                let outcome =
                    self.scan_source_home(&context, full, &mut stats, &mut changed_ids)?;
                everything_complete &= outcome.incomplete.is_empty();
                outcomes.push(outcome);
            }
            Ok(())
        })();
        if let Err(error) = ingest {
            self.sync_interrupted_ingest(changed_ids)
                .with_context(|| format!("Could not synchronize index after: {error:#}"))?;
            return Err(error);
        }

        self.tantivy.commit()?;
        for outcome in &outcomes {
            for (agent, (parser_revision, root_fingerprint)) in &outcome.completed {
                self.storage.record_host_scan(
                    &outcome.host,
                    *agent,
                    &HostScanState {
                        parser_revision: parser_revision.clone(),
                        redactor_fingerprint: Some(self.redactor.fingerprint().to_string()),
                        root_fingerprint: Some(root_fingerprint.clone()),
                        last_scan_ts: Some(scan_started_at),
                        complete: true,
                    },
                )?;
            }
            for agent in &outcome.incomplete {
                self.storage
                    .mark_host_scan_incomplete(&outcome.host, *agent)?;
            }
        }
        let mut persist = false;
        for update in learned {
            if let Some(home) = homes.iter_mut().find(|home| home.host == update.host)
                && *home != update
            {
                *home = update;
                persist = true;
            }
        }
        if persist {
            self.storage.set_source_homes(&homes)?;
        }

        if self.semantic.is_some() && (full || stats.conversations_updated > 0) {
            self.index_embeddings()?;
        }
        if everything_complete {
            self.storage
                .set_meta("last_scan_ts", &scan_started_at.to_string())?;
        }
        stats.time_ms = start.elapsed().as_millis() as u64;
        tracing::info!(
            hosts = outcomes.len(),
            inserted = stats.conversations_inserted,
            updated = stats.conversations_updated,
            time_ms = stats.time_ms,
            "Source home index complete"
        );
        Ok(stats)
    }

    /// Scan every connector of one available source home.
    fn scan_source_home(
        &mut self,
        context: &SourceHomeContext,
        full: bool,
        stats: &mut IndexStats,
        changed_ids: &mut Vec<i64>,
    ) -> Result<HostScanOutcome> {
        let host = context.host.clone();
        let connectors = context.connectors();
        let mut outcome = HostScanOutcome {
            host: host.clone(),
            completed: HashMap::new(),
            incomplete: HashSet::new(),
        };
        let mut digests = DigestCache::default();
        // Only agents that were present and fully scanned may lose stale rows;
        // an agent missing from the view keeps everything it indexed.
        let mut scanned_completely = HashSet::new();

        for connector in &connectors {
            let agent = connector.agent();
            let roots = context.scan_roots(connector.as_ref());
            let root_fingerprint = Self::discovered_root_fingerprint(&roots);
            if !source_home_detects(context, connector.as_ref()) {
                outcome.completed.insert(
                    agent,
                    (
                        connector.parser_revision().map(str::to_string),
                        Self::discovered_root_fingerprint(&[]),
                    ),
                );
                continue;
            }
            let findings = context.audit_connector(connector.as_ref(), &roots, &roots);
            if !findings.is_empty() {
                for finding in &findings {
                    warn_containment(&host, Some(agent), finding);
                }
                outcome.incomplete.insert(agent);
                continue;
            }

            let since_ts =
                self.host_scan_since(&host, connector.as_ref(), &root_fingerprint, full)?;
            let last_id = if since_ts.is_some() {
                self.storage.last_conversation_id()?
            } else {
                0
            };
            let mut dropped = false;
            let storage = RefCell::new(&mut self.storage);
            let (summary, store_sessions, recovered_opencode) = Self::scan_connector(
                connector.as_ref(),
                &roots,
                since_ts,
                &|path| match context.logical_source_key(agent, path) {
                    Some(key) => storage
                        .borrow()
                        .has_source_key_at(&host, agent, &key, last_id),
                    // Never treat a path outside the view as missing.
                    None => Ok(true),
                },
                &mut |conv| {
                    let ingested = Self::ingest_source_home_conversation(
                        context,
                        &mut digests,
                        &self.redactor,
                        &mut storage.borrow_mut(),
                        &mut self.tantivy,
                        stats,
                        changed_ids,
                        if full {
                            UnchangedRows::Upsert
                        } else {
                            UnchangedRows::Skip
                        },
                        conv,
                    )?;
                    dropped |= !ingested;
                    Ok(())
                },
            )?;
            if recovered_opencode {
                // Inventory-free incremental recovery did not observe every
                // store copy; force a baseline rebuild before relying on
                // targeted receipt bookkeeping again.
                storage.borrow().clear_opencode_store_sessions(&host)?;
            }
            stats.files_scanned += summary.conversations;
            if summary.complete && !dropped {
                if let Some(inventory) = store_sessions
                    && inventory.complete
                {
                    let stores = logical_store_sessions(context, inventory.stores);
                    self.storage
                        .replace_opencode_store_sessions(&host, &stores)?;
                }
                scanned_completely.insert(agent);
                outcome.completed.insert(
                    agent,
                    (
                        connector.parser_revision().map(str::to_string),
                        root_fingerprint,
                    ),
                );
            } else {
                tracing::warn!(
                    host,
                    agent = agent.slug(),
                    "Source home scan was incomplete; it will be retried"
                );
                outcome.incomplete.insert(agent);
            }
        }

        let summary =
            self.delete_missing_for_source_home(context, &connectors, &scanned_completely)?;
        Self::log_stale_summary(&format!("source home {host}"), &summary);
        Ok(outcome)
    }

    /// Normalize, digest, redact, and store one conversation read from a
    /// source home. Returns `false` when it was refused (read outside the
    /// view, or its bytes could not be hashed), which leaves the scan
    /// incomplete.
    #[allow(clippy::too_many_arguments)]
    fn ingest_source_home_conversation(
        context: &SourceHomeContext,
        digests: &mut DigestCache,
        redactor: &Redactor,
        storage: &mut Storage,
        tantivy: &mut TantivyIndex,
        stats: &mut IndexStats,
        changed_ids: &mut Vec<i64>,
        unchanged: UnchangedRows,
        mut conv: Conversation,
    ) -> Result<bool> {
        let agent = conv.agent;
        match context.normalize(&mut conv) {
            Ok(Normalized::Keep) => {}
            Ok(Normalized::Superseded) => return Ok(true),
            Err(error) => {
                tracing::warn!(
                    host = context.host,
                    agent = agent.slug(),
                    error = %format!("{error:#}"),
                    "Refusing a conversation read from outside the source home view"
                );
                return Ok(false);
            }
        }
        // Digests join the fingerprint before redaction, so changed bytes
        // re-index even when size and mtime are unchanged.
        if let Err(error) = apply_source_digests(context, &mut conv, digests) {
            tracing::warn!(
                host = context.host,
                agent = agent.slug(),
                source_key = conv.source_key(),
                error = %format!("{error:#}"),
                "Could not hash a source file; it will be retried"
            );
            return Ok(false);
        }
        if unchanged == UnchangedRows::Skip && !needs_redacted_reindex(storage, redactor, &conv)? {
            return Ok(true);
        }
        let redaction = redactor.redact_conversation(&mut conv);
        stats.redactions.merge(&redaction.counts);
        let outcome = storage.upsert_conversation(&conv)?;
        let reindex = !outcome.changed && unchanged == UnchangedRows::Reindex;
        if outcome.changed || reindex {
            changed_ids.push(outcome.conversation_id);
        }
        if reindex {
            // SQLite may already hold this row from a batch whose Tantivy
            // commit never happened.
            tantivy.add_conversation(&conv, outcome.conversation_id)?;
        }
        Self::index_conversation(tantivy, &conv, outcome, stats)?;
        Ok(true)
    }

    /// Incremental cursor for one host's agent, or `None` for an unbounded scan.
    fn host_scan_since(
        &self,
        host: &str,
        connector: &dyn Connector,
        root_fingerprint: &str,
        full: bool,
    ) -> Result<Option<i64>> {
        if full {
            return Ok(None);
        }
        let Some(state) = self.storage.host_scan_state(host, connector.agent())? else {
            return Ok(None);
        };
        let current = state.complete
            && state.parser_revision.as_deref() == connector.parser_revision()
            && state.redactor_fingerprint.as_deref() == Some(self.redactor.fingerprint())
            && state.root_fingerprint.as_deref() == Some(root_fingerprint);
        Ok(current
            .then_some(state.last_scan_ts)
            .flatten()
            .map(|started_at| started_at.saturating_sub(SCAN_WATERMARK_SLACK_MS).max(0)))
    }

    /// Stale or moved-row cleanup for one source home, checking each stored
    /// logical key against the view. Archive mode keeps every row.
    fn delete_missing_for_source_home(
        &mut self,
        context: &SourceHomeContext,
        connectors: &[Box<dyn Connector>],
        completed_agents: &HashSet<Agent>,
    ) -> Result<StaleDeletionSummary> {
        if self.storage.archive_mode_enabled()? {
            return Ok(StaleDeletionSummary::default());
        }
        let exists = |agent: Agent, key: &Path| -> Result<bool> {
            let Some(path) = context.physical_source_path(key) else {
                return Ok(false);
            };
            if parse_database_source_path(&path, agent).is_some() {
                return Self::connector_source_exists(connectors, agent, &path);
            }
            if path.try_exists()? {
                return Ok(true);
            }
            if agent == Agent::Codex {
                let mut compressed = path.into_os_string();
                compressed.push(".zst");
                return Ok(Path::new(&compressed).try_exists()?);
            }
            Ok(false)
        };
        let summary = if stale_cleanup_enabled(&self.storage)? {
            self.storage
                .delete_missing_sources_with(&context.host, completed_agents, exists)?
        } else {
            self.storage
                .delete_moved_sources_with(&context.host, completed_agents, exists)?
        };
        if !summary.deleted_ids.is_empty() {
            self.tantivy.delete_conversations(&summary.deleted_ids)?;
        }
        Ok(summary)
    }

    /// Index the files named by `host`'s receipt log past its cursor, then
    /// advance the cursor only after SQLite and Tantivy both committed.
    /// Any refused, missing, changed, or unparsable file fails the batch and
    /// leaves the cursor where it was; replaying a batch is idempotent.
    pub fn index_receipts(
        &mut self,
        host: &str,
        receipts_path: &Path,
    ) -> Result<ReceiptIndexReport> {
        let start = std::time::Instant::now();
        let config: SourceHomeConfig = self
            .storage
            .source_homes()?
            .into_iter()
            .find(|home| home.host == host)
            .with_context(|| format!("No source home is configured for host {host}"))?;
        let mut context = SourceHomeContext::open(&config)?;
        if !context.is_available() {
            anyhow::bail!(
                "Source home for {host} is unavailable ({}); receipt cursor not advanced",
                context.view_root.display()
            );
        }
        let cursor = self.storage.receipt_cursor(host)?;
        let log = ReceiptLog {
            path: receipts_path,
            host,
        };
        let mut budget = receipts::SettleBudget::new(self.receipt_settle);
        // Digests of files already hashed, by identity, so a re-check does
        // not re-read an unchanged (possibly very large) store. The
        // persistent cache carries the same digests across runs.
        let mut known = HashMap::new();

        // Read the batch first, then load cached digests only for its paths.
        let mut batch = receipts::read_batch(receipts_path, host, cursor.as_ref())?;
        let mut loaded_cache_paths = HashSet::new();
        let mut verified_digests = HashMap::new();
        load_receipt_digest_cache(
            &self.storage,
            host,
            &batch,
            &mut loaded_cache_paths,
            &mut verified_digests,
        )?;

        // Verify every received file before parsing anything.
        let mut verified = verify_receipt_batch(
            &context,
            &log,
            &mut batch,
            &mut budget,
            &mut self.receipt_verify_hook,
            &mut known,
            &mut verified_digests,
            &mut loaded_cache_paths,
            &self.storage,
        )?;

        // A batch that began writing but never advanced the cursor may have
        // left rows in SQLite without Tantivy documents (a crash between the
        // two commits). Its replay re-adds unchanged rows to Tantivy.
        let interrupted_replay = self.storage.receipt_batch_in_flight(host)?;
        let unchanged = if interrupted_replay {
            UnchangedRows::Reindex
        } else {
            UnchangedRows::Skip
        };
        self.storage.mark_receipt_batch_in_flight(host)?;

        self.tantivy.start_writer()?;
        let mut stats = IndexStats::default();
        let mut changed_ids = Vec::new();
        let mut complete = true;
        let mut routed = HashSet::new();
        let mut paths: Vec<PathBuf> = Vec::new();
        let mut observed_store_sessions: Option<(StoreSessionInventory, bool, HashSet<PathBuf>)> =
            None;
        let mut opencode_membership: Option<HashMap<String, HashSet<String>>> = None;
        let mut opencode_store_baselines: Option<HashSet<String>> = None;
        let mut opencode_baseline_checked = false;
        let mut opencode_has_baseline = false;
        let mut opencode_force_full = false;
        let mut opencode_scanned = false;

        let ingest = (|| -> Result<()> {
            let mut pass = 0;
            loop {
                pass += 1;
                // Re-open roots and connectors for every pass, after receipt
                // verification, so roots that landed mid-batch are routed.
                context = SourceHomeContext::open(&config)?;
                if !context.is_available() {
                    anyhow::bail!(
                        "Source home for {host} is unavailable ({}); receipt cursor not advanced",
                        context.view_root.display()
                    );
                }
                let connectors = context.connectors();
                paths = verified.iter().map(|file| file.path.clone()).collect();
                let mut digests = DigestCache::default();
                for file in &verified {
                    digests.insert(file.logical_path.clone(), file.sha256.clone());
                }
                let mut guard = ReceiptGuard::new(&verified);
                complete = true;
                routed.clear();
                observed_store_sessions = None;
                for connector in &connectors {
                    let agent = connector.agent();
                    let roots = context.scan_roots(connector.as_ref());
                    let mut route = route_receipts(agent, &roots, &paths);
                    if agent == Agent::OpenCode
                        && (!route.routed.is_empty() || !route.targets.is_empty())
                    {
                        if !opencode_baseline_checked {
                            opencode_has_baseline =
                                self.storage.has_opencode_store_sessions(host)?;
                            let has_conversations =
                                self.storage.has_opencode_conversations(host)?;
                            opencode_force_full =
                                interrupted_replay || (!opencode_has_baseline && has_conversations);
                            opencode_baseline_checked = true;
                        }
                        // A retry pass replaces every earlier pass's observed
                        // inventory only when OpenCode actually scanned in an
                        // earlier pass; an unrelated connector's retry must
                        // not widen this scan.
                        if pass > 1 && opencode_scanned {
                            opencode_force_full = true;
                        }
                        if opencode_force_full {
                            route.rescan = true;
                        }
                    }
                    routed.extend(route.routed.iter().cloned());
                    if !route.rescan && route.targets.is_empty() {
                        continue;
                    }
                    let findings = if route.rescan {
                        context.audit_connector(connector.as_ref(), &roots, &roots)
                    } else {
                        context.audit_connector(connector.as_ref(), &route.also_read, &roots)
                    };
                    if !findings.is_empty() {
                        for finding in &findings {
                            warn_containment(host, Some(agent), finding);
                        }
                        complete = false;
                        continue;
                    }
                    // Only inspect sibling OpenCode stores for recovered
                    // receipts after containment has cleared every root.
                    if agent == Agent::OpenCode && !opencode_force_full && !route.targets.is_empty()
                    {
                        if opencode_store_baselines.is_none() {
                            opencode_store_baselines =
                                Some(self.storage.opencode_store_baselines(host)?);
                        }
                        let baselines = opencode_store_baselines.as_ref().expect("loaded above");
                        if opencode::targeted_store_needs_full_scan(
                            &roots,
                            &route.targets,
                            &|store| {
                                context
                                    .logical_path(store)
                                    .is_some_and(|logical| baselines.contains(&logical))
                            },
                        ) {
                            opencode_force_full = true;
                            route.rescan = true;
                        }
                    }
                    let previous: HashMap<PathBuf, HashSet<String>> = if route.rescan
                        || agent != Agent::OpenCode
                    {
                        HashMap::new()
                    } else {
                        if opencode_membership.is_none() {
                            opencode_membership = Some(self.storage.opencode_store_sessions(host)?);
                        }
                        let memberships = opencode_membership.as_ref().expect("loaded above");
                        memberships
                            .iter()
                            .filter_map(|(logical, ids)| {
                                let store = context.view_path(logical).ok()?;
                                route
                                    .targets
                                    .iter()
                                    .any(|target| opencode::is_store_targeted(&store, target))
                                    .then(|| (store, ids.clone()))
                            })
                            .collect()
                    };
                    let mut dropped = false;
                    let mut visit = |conv: Conversation| -> Result<()> {
                        // Nothing is written unless the receipted files it
                        // was read from are still the verified bytes.
                        if !guard.admit(&context, &log, &batch, &mut budget, &conv)? {
                            return Ok(());
                        }
                        let ingested = Self::ingest_source_home_conversation(
                            &context,
                            &mut digests,
                            &self.redactor,
                            &mut self.storage,
                            &mut self.tantivy,
                            &mut stats,
                            &mut changed_ids,
                            unchanged,
                            conv,
                        )?;
                        dropped |= !ingested;
                        Ok(())
                    };
                    let summary = if route.rescan {
                        let (summary, inventory) = connector
                            .scan_streaming_tracked(&roots, None, &mut visit)
                            .context("Receipt batch failed; receipt cursor not advanced")?;
                        if let Some(inventory) = inventory {
                            observed_store_sessions = Some((inventory, true, HashSet::new()));
                        }
                        summary
                    } else {
                        let (summary, inventory) = connector
                            .scan_paths_streaming_tracked(
                                &roots,
                                &route.targets,
                                &previous,
                                &mut visit,
                            )
                            .context("Receipt batch failed; receipt cursor not advanced")?;
                        if let Some(inventory) = inventory {
                            // Targeted scans update only their targeted stores;
                            // a fallback full scan replaces the host baseline.
                            let full_scan = inventory.full_scan;
                            observed_store_sessions =
                                Some((inventory, full_scan, route.targets.clone()));
                        }
                        summary
                    };
                    stats.files_scanned += summary.conversations;
                    if agent == Agent::OpenCode {
                        opencode_scanned = true;
                    }
                    if !summary.complete || dropped {
                        complete = false;
                    }
                }
                // Files changed after their last conversation was read (or
                // that yielded none) must still be accounted for.
                guard.settle(&log, &batch, &mut budget)?;

                if guard.replaced.is_empty() {
                    return Ok(());
                }
                let replaced: Vec<String> = guard.replaced.into_iter().collect();
                if pass >= budget.settle().max_passes {
                    anyhow::bail!(
                        "{} changed while its receipt batch was being indexed ({pass} passes); receipt cursor not advanced",
                        replaced.join(", ")
                    );
                }
                tracing::info!(
                    host,
                    pass,
                    files = replaced.join(", "),
                    "Verified receipt sources were replaced before indexing; verifying them again"
                );
                // The replacements' receipts extend this batch, and their
                // files are verified against them before the next pass.
                batch.extend(receipts::read_appended(receipts_path, host, &batch)?);
                load_receipt_digest_cache(
                    &self.storage,
                    host,
                    &batch,
                    &mut loaded_cache_paths,
                    &mut verified_digests,
                )?;
                verified = verify_receipt_batch(
                    &context,
                    &log,
                    &mut batch,
                    &mut budget,
                    &mut self.receipt_verify_hook,
                    &mut known,
                    &mut verified_digests,
                    &mut loaded_cache_paths,
                    &self.storage,
                )?;
            }
        })();
        if let Err(error) = ingest {
            self.sync_interrupted_ingest(changed_ids)
                .with_context(|| format!("Could not synchronize index after: {error:#}"))?;
            return Err(error);
        }
        if std::mem::take(&mut self.receipt_crash_before_tantivy_commit) {
            anyhow::bail!("Injected crash before the receipt batch's Tantivy commit");
        }
        self.tantivy.commit()?;

        let mut report = ReceiptIndexReport {
            receipts: batch.records.len(),
            files: paths.len(),
            unrouted: paths.iter().filter(|path| !routed.contains(*path)).count(),
            start_offset: batch.start_offset,
            end_offset: batch.end_offset,
            ..Default::default()
        };
        if !complete {
            anyhow::bail!(
                "Receipt batch for {host} was only partly indexed; receipt cursor not advanced"
            );
        }
        if let Some((inventory, replace_all, targets)) = observed_store_sessions
            && inventory.complete
        {
            let StoreSessionInventory {
                stores: observed_stores,
                contributed,
                ..
            } = inventory;
            let stores: HashMap<PathBuf, HashSet<String>> = observed_stores
                .into_iter()
                .filter(|(store, _)| {
                    replace_all
                        || targets
                            .iter()
                            .any(|target| opencode::is_store_targeted(store, target))
                })
                .collect();
            let stores = logical_store_sessions(&context, stores);
            if replace_all {
                self.storage
                    .replace_opencode_store_sessions(host, &stores)?;
            } else {
                self.storage.update_opencode_store_sessions(host, &stores)?;
                let contributed = logical_store_sessions(&context, contributed);
                self.storage
                    .add_opencode_store_sessions(host, &contributed)?;
            }
        }
        // The batch is durable in SQLite and Tantivy; only now may the
        // cursor move past it.
        self.storage.set_receipt_cursor(host, &batch.cursor())?;
        // Keep what roots.json taught, so `sess view --source` can map the
        // sender's paths after receipt-only indexing.
        let learned = context.to_config(&config);
        if learned != config {
            let mut homes = self.storage.source_homes()?;
            if let Some(home) = homes.iter_mut().find(|home| home.host == host) {
                *home = learned;
                self.storage.set_source_homes(&homes)?;
            }
        }

        if self.semantic.is_some() && stats.conversations_updated + stats.conversations_inserted > 0
        {
            self.index_embeddings()?;
        }
        stats.time_ms = start.elapsed().as_millis() as u64;
        report.stats = stats;
        Ok(report)
    }

    fn sync_interrupted_ingest(&mut self, mut changed_ids: Vec<i64>) -> Result<()> {
        if changed_ids.is_empty() {
            return Ok(());
        }
        self.tantivy.rollback()?;
        changed_ids.sort_unstable();
        changed_ids.dedup();
        for id in changed_ids {
            let conv = self
                .storage
                .get_conversation(id)?
                .with_context(|| format!("Indexed conversation {id} missing from SQLite"))?;
            self.tantivy.add_conversation(&conv, id)?;
        }
        self.tantivy.commit()
    }

    fn scan_connector(
        connector: &dyn Connector,
        roots: &[PathBuf],
        since_ts: Option<i64>,
        is_indexed: &dyn Fn(&Path) -> Result<bool>,
        visitor: &mut dyn FnMut(Conversation) -> Result<()>,
    ) -> Result<(ScanSummary, Option<StoreSessionInventory>, bool)> {
        let (mut summary, inventory) =
            connector.scan_streaming_tracked(roots, since_ts, visitor)?;
        let mut recovered_opencode_without_inventory = false;
        // A moved or newly discovered file can have an older mtime than the cursor.
        if since_ts.is_some() {
            let recovered =
                connector.scan_unindexed_sources_streaming(roots, since_ts, is_indexed, visitor)?;
            summary.complete &= recovered.complete;
            summary.conversations += recovered.conversations;
            recovered_opencode_without_inventory = connector.agent() == Agent::OpenCode
                && inventory.is_none()
                && recovered.conversations > 0;
        }
        Ok((summary, inventory, recovered_opencode_without_inventory))
    }

    /// Rebuild Tantivy index from SQLite (no rescan)
    pub fn rebuild(&mut self) -> Result<IndexStats> {
        let start = std::time::Instant::now();
        let mut stats = IndexStats::default();

        // Ensure writer is started for rebuilding
        self.tantivy.start_writer()?;

        // Stream one conversation at a time into the writer: collecting every
        // transcript first would hold the whole corpus in memory.
        let conversations = self.storage.get_all_conversations()?;
        self.tantivy.begin_rebuild()?;
        let mut rebuilt = 0;
        let streamed = (|| -> Result<()> {
            for row in conversations {
                if let Some(conv) = self.storage.get_conversation(row.id)? {
                    self.tantivy.add_row(&row, &conv.full_text())?;
                    rebuilt += 1;
                }
            }
            if std::mem::take(&mut self.fail_next_tantivy_rebuild) {
                anyhow::bail!("injected Tantivy rebuild failure");
            }
            Ok(())
        })();
        if let Err(error) = streamed {
            // Never leave the queued delete-all behind for a later commit.
            if let Err(rollback) = self.tantivy.rollback() {
                tracing::warn!(error = %format!("{rollback:#}"), "Could not roll back rebuild");
            }
            return Err(error);
        }
        self.tantivy.commit()?;
        self.mark_tantivy_docs_current()?;

        // Rebuild embeddings
        if self.semantic.is_some() {
            self.index_embeddings()?;
        }

        stats.conversations_indexed = rebuilt;
        stats.time_ms = start.elapsed().as_millis() as u64;

        tracing::info!(
            "Rebuild complete: {} conversations in {}ms",
            stats.conversations_indexed,
            stats.time_ms
        );

        Ok(stats)
    }

    /// Index a single conversation
    fn index_conversation(
        tantivy: &mut TantivyIndex,
        conv: &Conversation,
        outcome: UpsertOutcome,
        stats: &mut IndexStats,
    ) -> Result<()> {
        if outcome.changed {
            tantivy.add_conversation(conv, outcome.conversation_id)?;

            stats.messages_indexed += conv.messages.len();

            if outcome.inserted {
                stats.conversations_inserted += 1;
            } else {
                stats.conversations_updated += 1;
            }
        }

        stats.conversations_indexed += 1;

        Ok(())
    }

    /// Index embeddings for all conversations
    fn index_embeddings(&mut self) -> Result<()> {
        if let Some(ref semantic) = self.semantic {
            tracing::info!("Indexing embeddings...");

            let conversations = self.storage.get_all_conversations()?;

            for row in conversations {
                // Check if embedding already exists
                if self.storage.get_embedding(row.id)?.is_some() {
                    continue;
                }

                if let Some(conv) = self.storage.get_conversation(row.id)? {
                    let text = conv.full_text();
                    match semantic.embed(&text) {
                        Ok(embedding) => {
                            self.storage.store_embedding(row.id, &embedding)?;
                        }
                        Err(e) => {
                            tracing::warn!("Failed to embed conversation {}: {}", row.id, e);
                        }
                    }
                }
            }
        }

        Ok(())
    }

    /// Get storage reference
    pub fn storage(&self) -> &Storage {
        &self.storage
    }

    /// Get mutable storage reference
    pub fn storage_mut(&mut self) -> &mut Storage {
        &mut self.storage
    }

    /// Get Tantivy reference
    pub fn tantivy(&self) -> &TantivyIndex {
        &self.tantivy
    }

    /// Get semantic index reference
    pub fn semantic(&self) -> Option<&SemanticIndex> {
        self.semantic.as_ref()
    }

    pub fn redactor(&self) -> &Redactor {
        &self.redactor
    }

    /// Redact stored rows that can no longer be reconstructed from source,
    /// then rebuild every derived search document before recording completion.
    pub fn migrate_redaction(&mut self) -> Result<RedactionMigrationReport> {
        use crate::storage::sqlite::{
            StoredConversationTextUpdate, StoredMessageTextUpdate, StoredUsageTextUpdate,
        };

        // Tantivy's writer lock serializes this command with every index/rebuild
        // writer before SQLite text can change.
        self.tantivy.start_writer()?;
        let was_current = self.redaction_migration_is_current().unwrap_or(false);
        self.storage.set_redaction_migration_markers(None)?;
        let outcome = (|| -> Result<RedactionMigrationReport> {
            if !was_current {
                self.storage.delete_all_embeddings()?;
            }
            let mut report = RedactionMigrationReport::default();
            let mut after_id = 0;

            loop {
                let batch = self
                    .storage
                    .stored_text_batch_after(after_id, REDACTION_MIGRATION_BATCH_SIZE)?;
                if batch.is_empty() {
                    break;
                }
                after_id = batch.last().expect("non-empty batch").id;
                let mut updates = Vec::new();

                for conversation in batch {
                    report.conversations_scanned += 1;
                    let redacted_title = conversation
                        .title
                        .as_deref()
                        .map(|title| self.redactor.redact(title));
                    if let Some(redacted) = &redacted_title {
                        report.counts.merge(&redacted.counts);
                    }
                    let title_changed = redacted_title.as_ref().is_some_and(|redacted| {
                        Some(redacted.text.as_str()) != conversation.title.as_deref()
                    });

                    let mut message_updates = Vec::new();
                    for message in conversation.messages {
                        let redacted = self.redactor.redact(&message.content);
                        report.counts.merge(&redacted.counts);
                        if redacted.text != message.content {
                            report.messages_changed += 1;
                            message_updates.push(StoredMessageTextUpdate {
                                id: message.id,
                                content: redacted.text,
                            });
                        }
                    }

                    let mut usage_updates = Vec::new();
                    for usage in conversation.usage {
                        let redacted_task = usage
                            .task
                            .as_deref()
                            .map(|value| self.redactor.redact(value));
                        let redacted_url = usage
                            .billing_base_url
                            .as_deref()
                            .map(|value| self.redactor.redact(value));
                        if let Some(redacted) = &redacted_task {
                            report.counts.merge(&redacted.counts);
                        }
                        if let Some(redacted) = &redacted_url {
                            report.counts.merge(&redacted.counts);
                        }
                        let task = redacted_task.map(|value| value.text);
                        let billing_base_url = redacted_url.map(|value| value.text);
                        if task != usage.task || billing_base_url != usage.billing_base_url {
                            usage_updates.push(StoredUsageTextUpdate {
                                id: usage.id,
                                task,
                                billing_base_url,
                            });
                        }
                    }

                    if title_changed {
                        report.titles_changed += 1;
                    }
                    if title_changed || !message_updates.is_empty() || !usage_updates.is_empty() {
                        report.conversations_changed += 1;
                        updates.push(StoredConversationTextUpdate {
                            id: conversation.id,
                            title: redacted_title.map(|redacted| redacted.text),
                            title_changed,
                            messages: message_updates,
                            usage: usage_updates,
                        });
                    }
                }

                self.storage.apply_stored_text_updates(&updates)?;
            }

            self.rebuild()?;
            report.rebuilt_tantivy = true;
            let state = RedactionMigrationState {
                version: REDACTOR_VERSION,
                fingerprint: self.redactor.fingerprint().to_string(),
                completed_at: chrono::Utc::now().timestamp_millis(),
            };
            self.storage
                .set_redaction_migration_markers(Some(&serde_json::to_string(&state)?))?;
            Ok(report)
        })();
        if outcome.is_err() {
            let _ = self
                .storage
                .delete_meta(REDACTION_MIGRATION_IN_PROGRESS_KEY);
        }
        outcome
    }

    pub fn redaction_migration_state(&self) -> Result<Option<RedactionMigrationState>> {
        self.storage
            .get_meta(REDACTION_MIGRATION_STATE_KEY)?
            .map(|value| {
                serde_json::from_str(&value).context("Invalid persisted redaction migration state")
            })
            .transpose()
    }

    pub fn redaction_migration_is_current(&self) -> Result<bool> {
        Ok(self.redaction_migration_state()?.is_some_and(|state| {
            state.version == REDACTOR_VERSION && state.fingerprint == self.redactor.fingerprint()
        }))
    }

    /// Check if we need to auto-index on startup
    pub fn needs_initial_index(&self) -> Result<bool> {
        let stats = self.storage.stats()?;
        Ok(stats.total_conversations == 0)
    }

    /// Whether Tantivy documents were written by an older doc format and need
    /// a one-time rebuild from SQLite (no source rescan).
    pub fn needs_tantivy_doc_upgrade(&self) -> Result<bool> {
        let recorded = self.storage.get_meta(TANTIVY_DOC_VERSION_KEY)?;
        Ok(recorded.as_deref() != Some(TANTIVY_DOC_VERSION))
    }

    /// Record that every Tantivy document now uses the current doc format.
    ///
    /// Call only after a write path that rewrote all documents (rebuild, or
    /// an initial index into an empty database).
    pub fn mark_tantivy_docs_current(&self) -> Result<()> {
        self.storage
            .set_meta(TANTIVY_DOC_VERSION_KEY, TANTIVY_DOC_VERSION)
    }

    /// Age of the last completed scan, if any, measured from when it started
    /// reading sources.
    ///
    /// Returns `None` if no scan has ever been recorded. A future timestamp
    /// (clock skew) is clamped to zero duration so callers do not treat clock
    /// drift as freshness.
    pub fn last_scan_age(&self) -> Result<Option<Duration>> {
        let Some(raw) = self.storage.get_meta("last_scan_ts")? else {
            return Ok(None);
        };
        let Ok(ts) = raw.parse::<i64>() else {
            return Ok(None);
        };
        let now = chrono::Utc::now().timestamp_millis();
        let diff_ms = now.saturating_sub(ts);
        if diff_ms < 0 {
            tracing::warn!("last_scan_ts is in the future; clamping age to zero");
            return Ok(Some(Duration::ZERO));
        }
        Ok(Some(Duration::from_millis(diff_ms as u64)))
    }

    /// Whether the index should be refreshed under `max_age` policy.
    pub fn should_refresh(&self, max_age: Duration) -> Result<bool> {
        match self.last_scan_age()? {
            None => Ok(true),
            Some(age) => Ok(age > max_age),
        }
    }

    /// Whether a detected connector needs an unbounded migration scan because
    /// its parser revision or discovered source roots changed.
    pub fn needs_connector_rescan(&self) -> Result<bool> {
        let homes = self.storage.source_homes()?;
        if !homes.is_empty() {
            for config in &homes {
                let Ok(context) = SourceHomeContext::open(config) else {
                    continue;
                };
                if !context.is_available() {
                    continue;
                }
                for connector in context.connectors() {
                    if !source_home_detects(&context, connector.as_ref()) {
                        continue;
                    }
                    let roots = context.scan_roots(connector.as_ref());
                    let fingerprint = Self::discovered_root_fingerprint(&roots);
                    if self
                        .host_scan_since(&context.host, connector.as_ref(), &fingerprint, false)?
                        .is_none()
                    {
                        return Ok(true);
                    }
                }
            }
            return Ok(false);
        }
        for connector in all_connectors()
            .into_iter()
            .filter(|connector| connector.detect())
        {
            let roots = connector.default_roots();
            let plan = self.connector_scan_plan(connector.as_ref(), &roots, Some(0))?;
            if plan.since_ts.is_none() {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Open only the existing SQLite source of truth, read-only, and preview an
    /// index run without constructing Tantivy or semantic state. A missing
    /// database is treated as an empty index and is not created.
    pub fn index_dry_run_from(data_dir: &Path, full: bool) -> Result<IndexDryRunReport> {
        let db_path = data_dir.join("sess.db");
        let storage = Storage::open_read_only(&db_path)?;
        if let Some(storage) = &storage
            && !storage.source_homes()?.is_empty()
        {
            anyhow::bail!("--dry-run does not support source homes yet");
        }
        let redactor = Redactor::load_default()?;
        Self::index_dry_run_with_connectors(storage.as_ref(), &all_connectors(), &redactor, full)
    }

    fn index_dry_run_with_connectors(
        storage: Option<&Storage>,
        connectors: &[Box<dyn Connector>],
        redactor: &Redactor,
        full: bool,
    ) -> Result<IndexDryRunReport> {
        let mut report = IndexDryRunReport::default();
        let host = match storage {
            Some(storage) => storage.default_host()?,
            None => crate::model::default_host(),
        };

        let since_ts = Self::scan_since_ts_from(storage, full)?;

        let detected_agents: HashSet<Agent> = connectors
            .iter()
            .filter(|c| c.detect())
            .map(|c| c.agent())
            .collect();
        let mut completed_agents = HashSet::new();

        for connector in connectors {
            if !detected_agents.contains(&connector.agent()) {
                continue;
            }
            let roots = connector.default_roots();
            let scan_since_ts = if full {
                None
            } else {
                Self::connector_scan_plan_from(
                    storage,
                    connector.as_ref(),
                    &roots,
                    since_ts,
                    redactor.fingerprint(),
                )?
                .since_ts
            };
            let (summary, _, _) = Self::scan_connector(
                connector.as_ref(),
                &roots,
                scan_since_ts,
                &|path| {
                    storage.map_or(Ok(false), |storage| {
                        storage.has_source_key(&host, connector.agent(), &path.to_string_lossy())
                    })
                },
                &mut |mut conv| {
                    conv.host.clone_from(&host);
                    let source_key = conv.source_key();
                    let needs_reindex = storage.map_or(Ok(true), |storage| {
                        needs_redacted_reindex(storage, redactor, &conv)
                    })?;
                    if needs_reindex {
                        let redaction = redactor.redact_conversation(&mut conv);
                        report.redactions.merge(&redaction.counts);
                        let already_present = storage.map_or(Ok(false), |storage| {
                            storage.has_source_key(&conv.host, conv.agent, &source_key)
                        })?;
                        if already_present {
                            report.would_update += 1;
                        } else {
                            report.would_insert += 1;
                        }
                    }
                    Ok(())
                },
            )?;
            if summary.complete {
                completed_agents.insert(connector.agent());
            }
            *report
                .would_scan_by_agent
                .entry(connector.agent())
                .or_insert(0) += summary.conversations;
        }

        // Stale deletion preview (read-only).
        report.stale_cleanup_enabled = match storage {
            Some(storage) => stale_cleanup_enabled(storage)?,
            None => false,
        };
        report.archive_mode = match storage {
            Some(storage) => storage.archive_mode_enabled()?,
            None => false,
        };
        if let Some(storage) = storage
            && !report.archive_mode
        {
            let exists =
                |agent, path: &Path| Self::connector_source_exists(connectors, agent, path);
            let (would_delete, uncertain) = if report.stale_cleanup_enabled {
                storage.classify_missing_sources(&host, &completed_agents, exists)?
            } else {
                storage.classify_moved_sources(&host, &completed_agents, exists)?
            };
            report.would_delete = would_delete;
            report.uncertain_paths = uncertain;
        }

        Ok(report)
    }

    fn scan_since_ts_from(storage: Option<&Storage>, full: bool) -> Result<Option<i64>> {
        if full {
            return Ok(None);
        }
        Ok(storage
            .map(|storage| storage.get_meta("last_scan_ts"))
            .transpose()?
            .flatten()
            .and_then(|value| value.parse::<i64>().ok())
            // File mtimes come from the kernel's coarse clock and some
            // filesystems store whole seconds, so a write just after the last
            // scan started can carry an earlier mtime. The slack re-checks
            // those sources; unchanged fingerprints skip them.
            .map(|started_at| started_at.saturating_sub(SCAN_WATERMARK_SLACK_MS).max(0)))
    }

    fn connector_scan_plan(
        &self,
        connector: &dyn Connector,
        roots: &[PathBuf],
        since_ts: Option<i64>,
    ) -> Result<ConnectorScanPlan> {
        Self::connector_scan_plan_from(
            Some(&self.storage),
            connector,
            roots,
            since_ts,
            self.redactor.fingerprint(),
        )
    }

    fn connector_scan_plan_from(
        storage: Option<&Storage>,
        connector: &dyn Connector,
        roots: &[PathBuf],
        since_ts: Option<i64>,
        redactor_fingerprint: &str,
    ) -> Result<ConnectorScanPlan> {
        let mut requires_unbounded_scan = false;

        if let Some(revision) = connector.parser_revision() {
            let key = format!("connector_parser_revision_{}", connector.agent().slug());
            let indexed_revision = storage
                .map(|storage| storage.get_meta(&key))
                .transpose()?
                .flatten();
            if indexed_revision.as_deref() != Some(revision) {
                tracing::info!(
                    agent = connector.agent().slug(),
                    parser_revision = revision,
                    previous_revision = indexed_revision.as_deref().unwrap_or("none"),
                    "Connector parser revision changed; performing full source rescan"
                );
                requires_unbounded_scan = true;
            }
        }

        let key = format!(
            "connector_redactor_fingerprint_{}",
            connector.agent().slug()
        );
        let indexed_redactor_fingerprint = storage
            .map(|storage| storage.get_meta(&key))
            .transpose()?
            .flatten();
        if indexed_redactor_fingerprint.as_deref() != Some(redactor_fingerprint) {
            tracing::info!(
                agent = connector.agent().slug(),
                redactor_fingerprint,
                previous_redactor_fingerprint =
                    indexed_redactor_fingerprint.as_deref().unwrap_or("none"),
                "Redactor changed; performing full source rescan"
            );
            requires_unbounded_scan = true;
        }

        let root_fingerprint = Self::discovered_root_fingerprint(roots);
        let key = format!("connector_root_fingerprint_{}", connector.agent().slug());
        let indexed_root_fingerprint = storage
            .map(|storage| storage.get_meta(&key))
            .transpose()?
            .flatten();
        if indexed_root_fingerprint.as_deref() != Some(root_fingerprint.as_str()) {
            tracing::info!(
                agent = connector.agent().slug(),
                root_fingerprint,
                previous_root_fingerprint = indexed_root_fingerprint.as_deref().unwrap_or("none"),
                "Connector discovered root set changed; performing full source rescan"
            );
            requires_unbounded_scan = true;
        }

        Ok(ConnectorScanPlan {
            since_ts: if requires_unbounded_scan {
                None
            } else {
                since_ts
            },
            root_fingerprint,
        })
    }

    fn record_connector_parser_revision(&self, connector: &dyn Connector) -> Result<()> {
        let Some(revision) = connector.parser_revision() else {
            return Ok(());
        };

        let key = format!("connector_parser_revision_{}", connector.agent().slug());
        self.storage.set_meta(&key, revision)
    }

    fn record_connector_redactor_fingerprint(&self, connector: &dyn Connector) -> Result<()> {
        let key = format!(
            "connector_redactor_fingerprint_{}",
            connector.agent().slug()
        );
        self.storage.set_meta(&key, self.redactor.fingerprint())
    }

    fn discovered_root_fingerprint(roots: &[PathBuf]) -> String {
        // Only hash roots that currently exist. A configured/default root that
        // appears later then changes the cursor and gets one unbounded scan,
        // even when the files it contains predate the global last_scan_ts.
        let mut discovered_roots: Vec<Vec<u8>> = roots
            .iter()
            .filter(|root| root.exists())
            .map(|root| root.canonicalize().unwrap_or_else(|_| root.clone()))
            .map(|root| root.as_os_str().as_encoded_bytes().to_vec())
            .collect();
        discovered_roots.sort();
        discovered_roots.dedup();

        let mut hasher = blake3::Hasher::new();
        hasher.update(b"sess-connector-roots-v1\0");
        for root in discovered_roots {
            hasher.update(&(root.len() as u64).to_le_bytes());
            hasher.update(&root);
        }
        format!("v1:{}", hasher.finalize().to_hex())
    }

    fn record_connector_root_fingerprint(
        &self,
        connector: &dyn Connector,
        fingerprint: &str,
    ) -> Result<()> {
        let key = format!("connector_root_fingerprint_{}", connector.agent().slug());
        self.storage.set_meta(&key, fingerprint)
    }

    fn mark_connector_scan_incomplete(&self, connector: &dyn Connector) -> Result<()> {
        let key = format!("connector_root_fingerprint_{}", connector.agent().slug());
        self.storage.set_meta(&key, "__incomplete__")
    }

    fn connector_source_exists(
        connectors: &[Box<dyn Connector>],
        agent: Agent,
        path: &Path,
    ) -> Result<bool> {
        let connector = connectors
            .iter()
            .find(|connector| connector.agent() == agent)
            .ok_or_else(|| anyhow::anyhow!("No connector registered for {}", agent))?;
        connector.source_exists(path)
    }

    fn delete_missing(
        &mut self,
        connectors: &[Box<dyn Connector>],
        completed_agents: &HashSet<Agent>,
    ) -> Result<StaleDeletionSummary> {
        // An archive index keeps every row it was given.
        if self.storage.archive_mode_enabled()? {
            return Ok(StaleDeletionSummary::default());
        }
        let exists = |agent, path: &Path| Self::connector_source_exists(connectors, agent, path);
        let summary = if stale_cleanup_enabled(&self.storage)? {
            self.storage
                .delete_missing_sources_with(&self.host, completed_agents, exists)?
        } else {
            self.storage
                .delete_moved_sources_with(&self.host, completed_agents, exists)?
        };
        if !summary.deleted_ids.is_empty() {
            self.tantivy.delete_conversations(&summary.deleted_ids)?;
        }
        Ok(summary)
    }

    fn log_stale_summary(kind: &str, summary: &StaleDeletionSummary) {
        if !summary.deleted_ids.is_empty() {
            tracing::info!(
                "{} index: deleted {} stale conversations (DB + Tantivy)",
                kind,
                summary.deleted_ids.len()
            );
        }
        if !summary.uncertain_paths.is_empty() {
            tracing::warn!(
                "{} index: kept {} rows with uncertain source paths (see warnings above)",
                kind,
                summary.uncertain_paths.len()
            );
        }
    }
}

/// What a source-home ingest does with a row whose fingerprint is unchanged.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum UnchangedRows {
    /// Skip it before upserting.
    Skip,
    /// Upsert it (a no-op for SQLite) and leave Tantivy alone.
    Upsert,
    /// Upsert it and rewrite its Tantivy document.
    Reindex,
}

/// Scan result of one source home, recorded after Tantivy commits.
struct HostScanOutcome {
    host: String,
    /// Completed agents with their parser revision and root fingerprint.
    completed: HashMap<Agent, (Option<String>, String)>,
    incomplete: HashSet<Agent>,
}

/// What `sess index --host <host> --paths-from <receipts>` did.
#[derive(Debug, Default)]
pub struct ReceiptIndexReport {
    /// Receipt lines read past the cursor.
    pub receipts: usize,
    /// Distinct files they named.
    pub files: usize,
    /// Files no connector reads (archive-only stores, root metadata).
    pub unrouted: usize,
    pub start_offset: i64,
    pub end_offset: i64,
    pub stats: IndexStats,
}

/// Which work a receipt batch asks of one connector.
#[derive(Debug, Default)]
struct ReceiptRoute {
    /// Files to parse on their own.
    targets: HashSet<PathBuf>,
    /// Rescan every root: the connector's conversations span shared stores
    /// whose copies compete (OpenCode families, Antigravity products) or
    /// metadata that touches many conversations (Cursor chat metadata).
    rescan: bool,
    /// Receipt paths this connector owns.
    routed: Vec<PathBuf>,
    /// Paths the targeted parse also reads, to check before reading.
    also_read: Vec<PathBuf>,
}

fn route_receipts(agent: Agent, roots: &[PathBuf], paths: &[PathBuf]) -> ReceiptRoute {
    let mut route = ReceiptRoute::default();
    let is_jsonl = |path: &Path| path.extension().is_some_and(|ext| ext == "jsonl");
    for path in paths {
        let Some(root) = roots.iter().find(|root| path.starts_with(root)) else {
            // Cursor chat metadata sits beside its projects root.
            if agent == Agent::Cursor
                && roots
                    .iter()
                    .any(|root| path.starts_with(cursor::chats_dir_for(root)))
            {
                route.routed.push(path.clone());
                if path.file_name().is_some_and(|name| name == "meta.json") {
                    route.rescan = true;
                }
            } else if agent == Agent::OpenCode
                && roots.iter().any(|root| {
                    let virtual_root = opencode::family_virtual_root(root);
                    path.starts_with(&virtual_root)
                        && opencode::is_family_store_path(&virtual_root, path)
                })
            {
                // A file-valued or `storage` OpenCode root widens to its
                // parent family directory; only actual OpenCode stores there
                // belong to it.
                route.routed.push(path.clone());
                route.targets.insert(path.clone());
                route.also_read.push(path.clone());
            }
            continue;
        };
        route.routed.push(path.clone());
        match agent {
            Agent::Antigravity => {
                // `conversations/*.db` stores are archived but not indexed.
                let archive_only = path
                    .strip_prefix(root)
                    .is_ok_and(|rel| rel.starts_with("conversations"));
                route.rescan |= !archive_only;
            }
            Agent::OpenCode => {
                // OpenCode target scanning picks just the received stores,
                // but shared sessions may be merged with copies in peer
                // stores, so containment still covers every OpenCode root.
                route.targets.insert(path.clone());
                route.also_read.push(path.clone());
            }
            Agent::Cursor => {
                let chat_dir = if is_jsonl(path) {
                    route.targets.insert(path.clone());
                    path.parent().map(Path::to_path_buf)
                } else if path
                    .parent()
                    .and_then(Path::file_name)
                    .is_some_and(|name| name == cursor::COMPACTION_DIR)
                {
                    // A compaction segment belongs to its chat's transcript.
                    let chat_dir = path.parent().and_then(Path::parent);
                    if let Some(entries) = chat_dir.and_then(|dir| std::fs::read_dir(dir).ok()) {
                        route.targets.extend(
                            entries
                                .flatten()
                                .map(|entry| entry.path())
                                .filter(|path| is_jsonl(path)),
                        );
                    }
                    chat_dir.map(Path::to_path_buf)
                } else {
                    None
                };
                if let Some(chat_dir) = chat_dir {
                    route.also_read.push(chat_dir);
                    route.also_read.push(cursor::chats_dir_for(root));
                }
            }
            _ => {
                route.targets.insert(path.clone());
                route.also_read.push(path.clone());
            }
        }
    }
    if agent == Agent::OpenCode && !route.routed.is_empty() {
        route.also_read.extend(roots.iter().cloned());
    }
    route
}

/// Re-key a physical store inventory by archive-relative logical path.
fn logical_store_sessions(
    context: &SourceHomeContext,
    stores: HashMap<PathBuf, HashSet<String>>,
) -> HashMap<String, HashSet<String>> {
    stores
        .into_iter()
        .filter_map(|(store, ids)| context.logical_path(&store).map(|logical| (logical, ids)))
        .collect()
}

/// Whether `conv`, read but not yet redacted, differs from its stored row.
///
/// The stored fingerprint is the redacted one, which depends only on the
/// source fingerprint and the redactor, so unchanged conversations are
/// skipped without redacting (or copying) their transcripts.
fn needs_redacted_reindex(
    storage: &Storage,
    redactor: &Redactor,
    conv: &Conversation,
) -> Result<bool> {
    storage.needs_reindex(
        &conv.host,
        conv.agent,
        &conv.source_key(),
        &redactor.source_fingerprint(&conv.source_fingerprint),
    )
}

/// Whether a source home holds any of this connector's sources.
fn source_home_detects(context: &SourceHomeContext, connector: &dyn Connector) -> bool {
    connector.detect()
        || context
            .extra_roots_for(connector.agent())
            .iter()
            .any(|root| root.exists())
}

type ReceiptVerifyHook = Box<dyn FnMut(receipts::VerifyHookPoint) + Send>;

/// A received file whose bytes matched its latest receipt.
struct VerifiedReceipt {
    path: PathBuf,
    logical_path: String,
    sha256: String,
    /// The file as it was when hashed; any later write or replacement
    /// changes it.
    identity: receipts::FileIdentity,
    sqlite: bool,
}

/// The receipt log a batch is read from.
struct ReceiptLog<'a> {
    path: &'a Path,
    host: &'a str,
}

impl ReceiptLog<'_> {
    /// Wait, within `budget`, for a receipt for `logical_path` appended after
    /// `batch`: the receive that changed the file has landed.
    fn wait_for_newer(
        &self,
        batch: &receipts::ReceiptBatch,
        logical_path: &str,
        budget: &mut receipts::SettleBudget,
    ) -> Result<bool> {
        budget.wait_for(|| {
            Ok(receipts::read_appended(self.path, self.host, batch)?
                .records
                .iter()
                .any(|record| record.logical_path == logical_path))
        })
    }
}

/// Load persistent verified digests for any logical paths in `batch` not
/// loaded yet into `verified_digests`.
fn load_receipt_digest_cache(
    storage: &Storage,
    host: &str,
    batch: &receipts::ReceiptBatch,
    loaded_paths: &mut HashSet<String>,
    verified_digests: &mut HashMap<String, VerifiedReceiptDigest>,
) -> Result<()> {
    let mut missing = Vec::new();
    for record in batch.latest_by_path() {
        if loaded_paths.insert(record.logical_path.clone()) {
            missing.push(record.logical_path.clone());
        }
    }
    if !missing.is_empty() {
        verified_digests.extend(storage.verified_receipt_digests_for(host, &missing)?);
    }
    Ok(())
}

/// Verify that every file `batch` names matches its latest receipt.
///
/// A file that does not match may be mid-receive: the receiver updates a
/// file before it hashes it and appends the newer receipt. After a mismatch
/// the batch is extended with the lines appended since (once there are
/// any) and every file is checked against its now-latest receipt. A file
/// still unmatched when the batch's wait budget or re-checks run out fails
/// the batch closed. A log replaced or truncated meanwhile fails it too.
#[allow(clippy::too_many_arguments)]
fn verify_receipt_batch(
    context: &SourceHomeContext,
    log: &ReceiptLog,
    batch: &mut receipts::ReceiptBatch,
    budget: &mut receipts::SettleBudget,
    hook: &mut Option<ReceiptVerifyHook>,
    known: &mut HashMap<PathBuf, (receipts::FileIdentity, String)>,
    verified_digests: &mut HashMap<String, VerifiedReceiptDigest>,
    loaded_cache_paths: &mut HashSet<String>,
    storage: &Storage,
) -> Result<Vec<VerifiedReceipt>> {
    let host = log.host;
    let mut pending_digests: Vec<(String, receipts::FileIdentity, String)> = Vec::new();
    'verify: loop {
        load_receipt_digest_cache(storage, host, batch, loaded_cache_paths, verified_digests)?;
        if let Some(hook) = hook.as_mut() {
            hook(receipts::VerifyHookPoint::BeforeHashing);
        }
        let mut verified = Vec::new();
        for record in batch.latest_by_path() {
            let path = context.view_path(&record.logical_path)?;
            if let Err(error) = context.check_contained(&path) {
                warn_containment(host, None, &error);
                anyhow::bail!(
                    "Receipt for {} cannot be read: {error}; receipt cursor not advanced",
                    record.logical_path
                );
            }
            let unreadable = || {
                format!(
                    "Receipt source {} is missing or unreadable; receipt cursor not advanced",
                    record.logical_path
                )
            };
            let logical_path = context
                .logical_path(&path)
                .unwrap_or_else(|| record.logical_path.clone());
            let current = receipts::FileIdentity::of_path(&path).with_context(unreadable)?;
            let known_hit = known
                .get(&path)
                .filter(|(identity, _)| *identity == current)
                .cloned();
            let persistent_hit = verified_digests
                .get(&logical_path)
                .filter(|cached| {
                    cached.sha256 == record.sha256 && cached.matches_identity(&current)
                })
                .map(|cached| cached.sha256.clone());
            let (actual, identity) = match known_hit {
                Some((identity, sha256)) => (sha256, Some(identity)),
                None => match persistent_hit {
                    Some(sha256) => (sha256, Some(current)),
                    None => {
                        let (sha256, identity) =
                            receipts::sha256_stable(&path).with_context(unreadable)?;
                        if let Some(identity) = identity {
                            known.insert(path.clone(), (identity, sha256.clone()));
                        }
                        (sha256, identity)
                    }
                },
            };
            if let Some(identity) = identity.filter(|_| actual == record.sha256) {
                let already_cached = verified_digests.get(&logical_path).is_some_and(|cached| {
                    cached.sha256 == actual && cached.matches_identity(&identity)
                });
                if !already_cached {
                    verified_digests.insert(
                        logical_path.clone(),
                        VerifiedReceiptDigest::from_identity(&identity, actual.clone()),
                    );
                    pending_digests.push((logical_path.clone(), identity, actual.clone()));
                }
                verified.push(VerifiedReceipt {
                    sqlite: is_sqlite_store(&path),
                    path,
                    logical_path,
                    sha256: actual,
                    identity,
                });
                continue;
            }

            let changed = |why: String| {
                anyhow::anyhow!(
                    "{} changed since its receipt (sha256 {actual}, receipt {}){why}; receipt cursor not advanced",
                    record.logical_path,
                    record.sha256
                )
            };
            if !budget.take_mismatch() {
                return Err(changed(format!(
                    " after {} re-checks against newer receipts",
                    budget.settle().max_mismatches
                )));
            }
            tracing::info!(
                host,
                logical_path = record.logical_path,
                sha256 = actual,
                receipt = record.sha256,
                stable = identity.is_some(),
                "Receipt source differs from its receipt; waiting for a newer receipt"
            );
            let mut appended = None;
            let arrived = budget.wait_for(|| {
                let lines = receipts::read_appended(log.path, host, batch)?;
                let any = !lines.records.is_empty();
                appended = Some(lines);
                Ok(any)
            })?;
            if !arrived {
                return Err(changed(format!(
                    " and no newer receipt arrived within the {:?} wait budget",
                    budget.settle().wait
                )));
            }
            batch.extend(appended.expect("a newer line arrived"));
            continue 'verify;
        }
        if let Some(hook) = hook.as_mut() {
            hook(receipts::VerifyHookPoint::Verified);
        }
        storage.upsert_verified_receipt_digests(host, &pending_digests)?;
        return Ok(verified);
    }
}

/// One pass's check that conversations are written only from verified bytes.
///
/// Before a conversation is written, every receipted file it was read from
/// must still have the identity it had when its digest was verified:
/// otherwise the parse may have read bytes no receipt vouches for.
/// - A raw file replaced since is not written this pass; the batch is
///   extended and verified again for another pass.
/// - A SQLite store is rewritten in place by every receive, and rescanning
///   it again would only race the next one. Its conversations are written
///   when a newer receipt for it has been appended past the batch, which
///   then stays queued: the next batch verifies the store against it. With
///   no such receipt within the wait budget the batch fails closed.
struct ReceiptGuard {
    /// Verified files by logical path: view path, identity, SQLite.
    files: HashMap<String, (PathBuf, receipts::FileIdentity, bool)>,
    /// SQLite stores a newer receipt accounts for.
    superseded: HashSet<String>,
    /// Raw files replaced since verification.
    replaced: std::collections::BTreeSet<String>,
}

impl ReceiptGuard {
    fn new(verified: &[VerifiedReceipt]) -> Self {
        Self {
            files: verified
                .iter()
                .map(|file| {
                    (
                        file.logical_path.clone(),
                        (file.path.clone(), file.identity, file.sqlite),
                    )
                })
                .collect(),
            superseded: HashSet::new(),
            replaced: Default::default(),
        }
    }

    /// Whether `conv` may be written.
    fn admit(
        &mut self,
        context: &SourceHomeContext,
        log: &ReceiptLog,
        batch: &receipts::ReceiptBatch,
        budget: &mut receipts::SettleBudget,
        conv: &Conversation,
    ) -> Result<bool> {
        let mut admit = true;
        for file in &conv.source_files {
            let Some(logical_path) = context.logical_path(&file.path) else {
                continue;
            };
            let Some((path, identity, sqlite)) = self.files.get(&logical_path) else {
                continue;
            };
            if receipts::FileIdentity::of_path(path).ok() == Some(*identity)
                || self.superseded.contains(&logical_path)
            {
                continue;
            }
            if !sqlite {
                self.replaced.insert(logical_path);
                admit = false;
                continue;
            }
            self.store_superseded(log, batch, budget, &logical_path)?;
        }
        Ok(admit)
    }

    /// After parsing, check every verified file once more: a parse can
    /// read a replaced file without yielding a conversation (an emptied
    /// transcript), which `admit` never sees. A replaced raw file takes
    /// another pass; a rewritten store needs a newer receipt.
    fn settle(
        &mut self,
        log: &ReceiptLog,
        batch: &receipts::ReceiptBatch,
        budget: &mut receipts::SettleBudget,
    ) -> Result<()> {
        let changed: Vec<(String, bool)> = self
            .files
            .iter()
            .filter(|(logical_path, (path, identity, _))| {
                !self.superseded.contains(*logical_path)
                    && receipts::FileIdentity::of_path(path).ok() != Some(*identity)
            })
            .map(|(logical_path, (_, _, sqlite))| (logical_path.clone(), *sqlite))
            .collect();
        for (logical_path, sqlite) in changed {
            if sqlite {
                self.store_superseded(log, batch, budget, &logical_path)?;
            } else {
                self.replaced.insert(logical_path);
            }
        }
        Ok(())
    }

    fn store_superseded(
        &mut self,
        log: &ReceiptLog,
        batch: &receipts::ReceiptBatch,
        budget: &mut receipts::SettleBudget,
        logical_path: &str,
    ) -> Result<()> {
        if !log.wait_for_newer(batch, logical_path, budget)? {
            anyhow::bail!(
                "{logical_path} changed since its receipt was verified and no newer receipt arrived within the {:?} wait budget; receipt cursor not advanced",
                budget.settle().wait
            );
        }
        tracing::info!(
            host = log.host,
            logical_path,
            "Receipt source was received again while indexing; its newer receipt stays queued"
        );
        self.superseded.insert(logical_path.to_string());
        Ok(())
    }
}

/// Dry-run preview for `sess index --dry-run`.
#[derive(Debug, Default)]
pub struct IndexDryRunReport {
    pub would_scan_by_agent: std::collections::HashMap<Agent, usize>,
    pub would_insert: usize,
    pub would_update: usize,
    pub would_delete: Vec<MissingSource>,
    pub uncertain_paths: Vec<(i64, PathBuf, String)>,
    pub stale_cleanup_enabled: bool,
    pub archive_mode: bool,
    pub redactions: RedactionCounts,
}

/// Data-dir setting: delete indexed conversations whose source file or row
/// has disappeared. Off by default, because harnesses delete their own old
/// transcripts (e.g. Claude Code after 30 days) and the index is often the
/// last copy. Enable with `sess config --stale-cleanup on`.
pub const STALE_CLEANUP_KEY: &str = "stale_cleanup";

pub fn stale_cleanup_enabled(storage: &Storage) -> Result<bool> {
    Ok(
        storage.get_meta(STALE_CLEANUP_KEY)?.as_deref() == Some("on")
            && !storage.archive_mode_enabled()?,
    )
}

/// Read-only preview for `sess redact --migrate --dry-run`.
pub fn redaction_dry_run_from(data_dir: &Path) -> Result<RedactionMigrationReport> {
    let redactor = Redactor::load_default()?;
    let Some(storage) = Storage::open_read_only(&data_dir.join("sess.db"))? else {
        return Ok(RedactionMigrationReport::default());
    };
    let mut report = RedactionMigrationReport::default();
    let mut after_id = 0;

    loop {
        let batch = storage.stored_text_batch_after(after_id, REDACTION_MIGRATION_BATCH_SIZE)?;
        if batch.is_empty() {
            break;
        }
        after_id = batch.last().expect("non-empty batch").id;
        for conversation in batch {
            report.conversations_scanned += 1;
            let mut changed = false;
            if let Some(title) = conversation.title {
                let redacted = redactor.redact(&title);
                report.counts.merge(&redacted.counts);
                if redacted.text != title {
                    report.titles_changed += 1;
                    changed = true;
                }
            }
            for message in conversation.messages {
                let redacted = redactor.redact(&message.content);
                report.counts.merge(&redacted.counts);
                if redacted.text != message.content {
                    report.messages_changed += 1;
                    changed = true;
                }
            }
            for usage in conversation.usage {
                for value in [usage.task, usage.billing_base_url].into_iter().flatten() {
                    let redacted = redactor.redact(&value);
                    report.counts.merge(&redacted.counts);
                    if redacted.text != value {
                        changed = true;
                    }
                }
            }
            if changed {
                report.conversations_changed += 1;
            }
        }
    }

    Ok(report)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::connectors::{ConnectorScan, SourceInventory};
    use crate::model::{Message, Role};
    use tempfile::TempDir;

    #[test]
    fn failed_redaction_migration_clears_progress_and_state() {
        let temp = TempDir::new().unwrap();
        let data_dir = temp.path().to_path_buf();
        let mut indexer = Indexer::new(&data_dir, false).unwrap();
        indexer.migrate_redaction().unwrap();
        assert!(
            indexer
                .storage()
                .get_meta(REDACTION_MIGRATION_STATE_KEY)
                .unwrap()
                .is_some()
        );
        let db = rusqlite::Connection::open(data_dir.join("sess.db")).unwrap();
        db.execute_batch("PRAGMA foreign_keys=OFF; DROP TABLE conversations;")
            .unwrap();
        assert!(indexer.migrate_redaction().is_err());
        assert!(
            indexer
                .storage()
                .get_meta(REDACTION_MIGRATION_STATE_KEY)
                .unwrap()
                .is_none()
        );
        assert!(
            indexer
                .storage()
                .get_meta(REDACTION_MIGRATION_IN_PROGRESS_KEY)
                .unwrap()
                .is_none()
        );
    }

    const PLANTED_SECRET: &str = "plantedresumesecret123";

    fn redaction_test_indexer(data_dir: &Path) -> Indexer {
        Indexer::new_with_redactor(data_dir, false, Redactor::without_extra_patterns().unwrap())
            .unwrap()
    }

    /// Seed source-less rows whose unredacted secret sits in SQLite and Tantivy.
    fn seed_unredacted_rows(indexer: &mut Indexer, range: std::ops::Range<usize>) -> Vec<i64> {
        seed_rows_with_content(
            indexer,
            range,
            &format!("deploy with API_KEY={PLANTED_SECRET}"),
        )
    }

    fn seed_rows_with_content(
        indexer: &mut Indexer,
        range: std::ops::Range<usize>,
        content: &str,
    ) -> Vec<i64> {
        indexer.tantivy.start_writer().unwrap();
        let mut ids = Vec::new();
        for i in range {
            let conversation = Conversation {
                agent: Agent::Codex,
                external_id: Some(format!("redaction-resume-{i}")),
                title: Some(format!("retired row {i}")),
                workspace: None,
                source_path: PathBuf::from(format!("/retired/redaction-resume-{i}.jsonl")),
                source_files: vec![],
                source_fingerprint: format!("retired-{i}"),
                started_at: None,
                ended_at: None,
                messages: vec![Message {
                    idx: 0,
                    role: Role::User,
                    content: content.to_string(),
                    timestamp: None,
                    model: None,
                }],
                usage: vec![],
                metadata: Default::default(),
                links: vec![],
                host: crate::model::default_host(),
                logical_source_key: None,
                source_digests: Vec::new(),
            };
            let outcome = indexer.storage.upsert_conversation(&conversation).unwrap();
            indexer
                .tantivy
                .add_conversation(&conversation, outcome.conversation_id)
                .unwrap();
            ids.push(outcome.conversation_id);
        }
        indexer.tantivy.commit().unwrap();
        ids
    }

    fn raw_secret_rows(data_dir: &Path) -> i64 {
        rusqlite::Connection::open(data_dir.join("sess.db"))
            .unwrap()
            .query_row(
                "SELECT COUNT(*) FROM messages WHERE content LIKE ?",
                [format!("%{PLANTED_SECRET}%")],
                |row| row.get(0),
            )
            .unwrap()
    }

    fn tantivy_secret_hits(indexer: &Indexer) -> usize {
        indexer.tantivy().reload_reader().unwrap();
        let query = crate::search::query::SearchQuery {
            text: PLANTED_SECRET.to_string(),
            limit: 10_000,
            ..Default::default()
        };
        crate::search::query::execute(&query, indexer.tantivy())
            .unwrap()
            .hits
            .len()
    }

    fn redaction_meta(indexer: &Indexer) -> (Option<String>, Option<String>) {
        (
            indexer
                .storage()
                .get_meta(REDACTION_MIGRATION_STATE_KEY)
                .unwrap(),
            indexer
                .storage()
                .get_meta(REDACTION_MIGRATION_IN_PROGRESS_KEY)
                .unwrap(),
        )
    }

    #[test]
    fn failed_tantivy_rebuild_does_not_record_redaction_migration_state() {
        let temp = TempDir::new().unwrap();
        let data_dir = temp.path();
        let mut indexer = redaction_test_indexer(data_dir);
        indexer.migrate_redaction().unwrap();
        assert!(indexer.redaction_migration_is_current().unwrap());

        seed_unredacted_rows(&mut indexer, 0..3);
        indexer.fail_next_tantivy_rebuild = true;
        let error = indexer.migrate_redaction().unwrap_err();
        assert!(format!("{error:#}").contains("injected Tantivy rebuild failure"));

        // SQLite text is already redacted, but Tantivy still serves the stale
        // secret, so neither the old nor a new completion state may survive.
        assert_eq!(raw_secret_rows(data_dir), 0);
        assert_eq!(tantivy_secret_hits(&indexer), 3);
        assert_eq!(redaction_meta(&indexer), (None, None));
        assert!(!indexer.redaction_migration_is_current().unwrap());

        let report = indexer.migrate_redaction().unwrap();
        assert!(report.rebuilt_tantivy);
        assert_eq!(report.conversations_changed, 0);
        assert_eq!(tantivy_secret_hits(&indexer), 0);
        assert!(indexer.redaction_migration_is_current().unwrap());
    }

    #[test]
    fn migration_redacts_fallback_literals_left_by_v5_markers() {
        let temp = TempDir::new().unwrap();
        let data_dir = temp.path();
        let mut indexer = redaction_test_indexer(data_dir);
        // Version 5 redacted the reference but stored the fallback literal,
        // spaced (`ref || 'x'`) or compact (`ref||'x'`, whose `||` the bare
        // value swallowed).
        seed_rows_with_content(
            &mut indexer,
            0..2,
            &format!("token = ***REDACTED:credential*** || '{PLANTED_SECRET}'"),
        );
        seed_rows_with_content(
            &mut indexer,
            2..4,
            &format!("token=***REDACTED:credential***'{PLANTED_SECRET}'"),
        );
        assert_eq!(raw_secret_rows(data_dir), 4);
        assert_eq!(tantivy_secret_hits(&indexer), 4);

        let report = indexer.migrate_redaction().unwrap();
        assert_eq!(report.messages_changed, 4);
        assert_eq!(report.counts.by_type.get("credential"), Some(&4));
        assert_eq!(raw_secret_rows(data_dir), 0);
        assert_eq!(tantivy_secret_hits(&indexer), 0);
        assert!(indexer.redaction_migration_is_current().unwrap());
        let stored: Vec<String> = rusqlite::Connection::open(data_dir.join("sess.db"))
            .unwrap()
            .prepare("SELECT content FROM messages ORDER BY id")
            .unwrap()
            .query_map([], |row| row.get(0))
            .unwrap()
            .collect::<std::result::Result<_, _>>()
            .unwrap();
        assert_eq!(
            stored,
            [
                "token = ***REDACTED:credential*** || '***REDACTED:credential***'",
                "token = ***REDACTED:credential*** || '***REDACTED:credential***'",
                "token=***REDACTED:credential***'***REDACTED:credential***'",
                "token=***REDACTED:credential***'***REDACTED:credential***'",
            ]
        );
    }

    #[test]
    fn interrupted_redaction_migration_batch_resumes_to_completion() {
        let temp = TempDir::new().unwrap();
        let data_dir = temp.path();
        let total = REDACTION_MIGRATION_BATCH_SIZE + 50;
        let mut indexer = redaction_test_indexer(data_dir);
        let ids = seed_unredacted_rows(&mut indexer, 0..total);
        let first_batch_last_id = ids[REDACTION_MIGRATION_BATCH_SIZE - 1];

        // Abort the second batch's transaction, as a crash mid-batch would.
        let db = rusqlite::Connection::open(data_dir.join("sess.db")).unwrap();
        db.execute_batch(&format!(
            "CREATE TRIGGER interrupt_redaction BEFORE UPDATE OF content ON messages
             WHEN NEW.conversation_id > {first_batch_last_id}
             BEGIN SELECT RAISE(ABORT, 'simulated crash mid-batch'); END;"
        ))
        .unwrap();
        assert!(indexer.migrate_redaction().is_err());
        // A killed process never reaches the error cleanup, so restore the
        // in-progress marker it would have left behind.
        indexer
            .storage()
            .set_redaction_migration_markers(None)
            .unwrap();
        drop(indexer);
        db.execute_batch("DROP TRIGGER interrupt_redaction;")
            .unwrap();

        // The committed first batch stays redacted; the aborted one rolled back.
        assert_eq!(raw_secret_rows(data_dir), 50);
        let mut indexer = redaction_test_indexer(data_dir);
        assert_eq!(redaction_meta(&indexer), (None, Some("1".to_string())));
        assert!(!indexer.redaction_migration_is_current().unwrap());
        assert_eq!(tantivy_secret_hits(&indexer), total);

        let report = indexer.migrate_redaction().unwrap();
        assert_eq!(report.conversations_scanned, total);
        assert_eq!(report.conversations_changed, 50);
        assert_eq!(report.messages_changed, 50);
        assert!(report.rebuilt_tantivy);
        assert_eq!(raw_secret_rows(data_dir), 0);
        assert_eq!(tantivy_secret_hits(&indexer), 0);
        let (state, in_progress) = redaction_meta(&indexer);
        assert!(state.is_some());
        assert_eq!(in_progress, None);
        assert!(indexer.redaction_migration_is_current().unwrap());
    }

    struct StreamingConnector {
        root: PathBuf,
        rows: &'static [(&'static str, &'static str)],
        recover: bool,
    }

    impl StreamingConnector {
        fn conversation(&self, name: &str, body: &str) -> Conversation {
            assert_ne!(
                name, "must-not-visit",
                "scan continued after the visitor failed"
            );
            Conversation {
                agent: self.agent(),
                external_id: Some(name.into()),
                title: None,
                workspace: None,
                source_path: self.root.join(name),
                source_files: vec![],
                source_fingerprint: body.into(),
                started_at: None,
                ended_at: None,
                messages: vec![Message {
                    idx: 0,
                    role: Role::User,
                    content: body.into(),
                    timestamp: None,
                    model: None,
                }],
                usage: vec![],
                metadata: Default::default(),
                links: vec![],
                host: crate::model::default_host(),
                logical_source_key: None,
                source_digests: Vec::new(),
            }
        }
    }

    impl Connector for StreamingConnector {
        fn agent(&self) -> Agent {
            Agent::Codex
        }

        fn detect(&self) -> bool {
            true
        }

        fn default_roots(&self) -> Vec<PathBuf> {
            vec![self.root.clone()]
        }

        fn scan(&self, _: &[PathBuf], _: Option<i64>) -> Result<ConnectorScan> {
            panic!("the streaming connector must not be materialized")
        }

        fn scan_streaming(
            &self,
            _: &[PathBuf],
            since_ts: Option<i64>,
            visitor: &mut dyn FnMut(Conversation) -> Result<()>,
        ) -> Result<ScanSummary> {
            assert_eq!(since_ts.is_some(), self.recover);
            for (name, body) in self.rows {
                visitor(self.conversation(name, body))?;
            }
            Ok(ScanSummary {
                conversations: self.rows.len(),
                complete: true,
            })
        }

        fn scan_unindexed_sources_streaming(
            &self,
            _: &[PathBuf],
            since_ts: Option<i64>,
            is_indexed: &dyn Fn(&Path) -> Result<bool>,
            visitor: &mut dyn FnMut(Conversation) -> Result<()>,
        ) -> Result<ScanSummary> {
            assert!(since_ts.is_some());
            assert!(is_indexed(&self.root.join("original"))?);
            assert!(!is_indexed(&self.root.join("new"))?);
            visitor(self.conversation("recovered", "older import"))?;
            Ok(ScanSummary {
                conversations: 1,
                complete: false,
            })
        }

        fn inventory(&self, _: &[PathBuf]) -> Result<SourceInventory> {
            unreachable!()
        }
    }

    fn tantivy_listing(dir: &Path) -> Vec<(String, Vec<u8>)> {
        let mut files = std::fs::read_dir(dir.join("tantivy"))
            .unwrap()
            .map(|entry| {
                let entry = entry.unwrap();
                let name = entry.file_name().to_string_lossy().into_owned();
                let contents = if name.ends_with(".json") {
                    std::fs::read(entry.path()).unwrap()
                } else {
                    Vec::new()
                };
                (name, contents)
            })
            .filter(|(name, _)| !name.ends_with(".lock"))
            .collect::<Vec<_>>();
        files.sort();
        files
    }

    #[test]
    fn unchanged_incremental_run_skips_redaction_and_tantivy_commit() {
        let dir = TempDir::new().unwrap();
        let connectors = |rows| -> [Box<dyn Connector>; 1] {
            [Box::new(StreamingConnector {
                root: dir.path().to_path_buf(),
                rows,
                recover: false,
            })]
        };
        let rows: &'static [(&str, &str)] = &[
            ("original", "DB_PASSWORD=fixture-secret-123456"),
            ("second", "plain"),
        ];
        let mut indexer = Indexer::new(&dir.path().to_path_buf(), false).unwrap();
        let stats = indexer
            .index_with_connectors(&connectors(rows), true)
            .unwrap();
        assert_eq!(stats.conversations_inserted, 2);
        assert_eq!(stats.redactions.by_type.get("credential"), Some(&1));
        drop(indexer);
        let before = tantivy_listing(dir.path());

        // An unbounded incremental rescan that finds nothing new.
        let mut indexer = Indexer::new(&dir.path().to_path_buf(), false).unwrap();
        indexer.storage.delete_meta("last_scan_ts").unwrap();
        let stats = indexer
            .index_with_connectors(&connectors(rows), false)
            .unwrap();
        assert_eq!(stats.files_scanned, 2);
        assert_eq!(
            (stats.conversations_inserted, stats.conversations_updated),
            (0, 0)
        );
        assert!(
            stats.redactions.by_type.is_empty(),
            "unchanged conversations must not be redacted: {:?}",
            stats.redactions.by_type
        );
        assert!(!indexer.tantivy.has_pending_changes());
        drop(indexer);
        assert_eq!(
            tantivy_listing(dir.path()),
            before,
            "a run that changed nothing must not touch the Tantivy index"
        );

        // A changed conversation is still redacted, and the fingerprint the
        // skip check predicts is the one stored for it.
        let changed: &'static [(&str, &str)] = &[
            ("original", "API_KEY=sk-fixture-abcdefghijklmnop0123"),
            ("second", "plain"),
        ];
        let mut indexer = Indexer::new(&dir.path().to_path_buf(), false).unwrap();
        indexer.storage.delete_meta("last_scan_ts").unwrap();
        let stats = indexer
            .index_with_connectors(&connectors(changed), false)
            .unwrap();
        assert_eq!(stats.conversations_updated, 1);
        assert!(!stats.redactions.by_type.is_empty());
        let stored = indexer
            .storage
            .get_conversation(1)
            .unwrap()
            .expect("first conversation");
        assert!(
            !stored
                .full_text()
                .contains("sk-fixture-abcdefghijklmnop0123")
        );
        indexer.storage.delete_meta("last_scan_ts").unwrap();
        let stats = indexer
            .index_with_connectors(&connectors(changed), false)
            .unwrap();
        assert_eq!(
            (stats.conversations_inserted, stats.conversations_updated),
            (0, 0)
        );
        assert_eq!(indexer.tantivy.doc_count().unwrap(), 2);
    }

    #[test]
    fn full_incremental_and_dry_run_use_streaming_and_recovery() {
        let dir = TempDir::new().unwrap();
        let mut indexer = Indexer::new(&dir.path().to_path_buf(), false).unwrap();
        let mut connectors: [Box<dyn Connector>; 1] = [Box::new(StreamingConnector {
            root: dir.path().to_path_buf(),
            rows: &[("original", "before"), ("second", "unchanged")],
            recover: false,
        })];
        let preview =
            Indexer::index_dry_run_with_connectors(None, &connectors, &indexer.redactor, true)
                .unwrap();
        assert_eq!(preview.would_insert, 2);
        assert!(indexer.needs_initial_index().unwrap());

        let stats = indexer.index_with_connectors(&connectors, true).unwrap();
        assert_eq!(stats.files_scanned, 2);
        assert_eq!(stats.conversations_inserted, 2);
        assert_eq!(indexer.tantivy.doc_count().unwrap(), 2);

        indexer.storage.set_meta("last_scan_ts", "123").unwrap();
        indexer.storage.set_meta(STALE_CLEANUP_KEY, "on").unwrap();
        connectors[0] = Box::new(StreamingConnector {
            root: dir.path().to_path_buf(),
            rows: &[
                ("original", "after"),
                ("second", "unchanged"),
                ("new", "DB_PASSWORD=fixture-secret-123456"),
            ],
            recover: true,
        });
        let preview = Indexer::index_dry_run_with_connectors(
            Some(&indexer.storage),
            &connectors,
            &indexer.redactor,
            false,
        )
        .unwrap();
        assert_eq!(preview.would_scan_by_agent[&Agent::Codex], 4);
        assert_eq!((preview.would_insert, preview.would_update), (2, 1));
        assert!(preview.would_delete.is_empty());
        assert_eq!(indexer.storage.stats().unwrap().total_conversations, 2);

        let stats = indexer.index_with_connectors(&connectors, false).unwrap();
        assert_eq!(stats.files_scanned, 4);
        assert_eq!(stats.conversations_indexed, 3);
        assert_eq!(
            (stats.conversations_inserted, stats.conversations_updated),
            (2, 1)
        );
        assert_eq!(stats.redactions.by_type, preview.redactions.by_type);
        assert_eq!(stats.redactions.by_type.get("credential"), Some(&1));
        assert_eq!(indexer.storage.stats().unwrap().total_conversations, 4);
        assert_eq!(indexer.tantivy.doc_count().unwrap(), 4);
        assert_eq!(
            indexer.storage.get_meta("last_scan_ts").unwrap().as_deref(),
            Some("123")
        );
    }

    #[test]
    fn visitor_write_error_preserves_the_committed_prefix_in_both_stores() {
        let dir = TempDir::new().unwrap();
        let mut indexer = Indexer::new(&dir.path().to_path_buf(), false).unwrap();
        let db = rusqlite::Connection::open(dir.path().join("sess.db")).unwrap();
        db.execute_batch(
            "CREATE TRIGGER reject_message BEFORE INSERT ON messages
             WHEN NEW.content = 'blocked visitor'
             BEGIN SELECT RAISE(ABORT, 'test visitor failure'); END;",
        )
        .unwrap();
        let mut connectors: [Box<dyn Connector>; 1] = [Box::new(StreamingConnector {
            root: dir.path().to_path_buf(),
            rows: &[
                ("original", "searchable prefix"),
                ("blocked", "blocked visitor"),
                ("must-not-visit", "unexpected conversation"),
            ],
            recover: false,
        })];
        let error = indexer
            .index_with_connectors(&connectors, true)
            .unwrap_err();
        assert!(format!("{error:#}").contains("test visitor failure"));
        assert_eq!(indexer.storage.stats().unwrap().total_conversations, 1);
        assert_eq!(indexer.tantivy.doc_count().unwrap(), 1);
        assert_eq!(indexer.storage.get_meta("last_scan_ts").unwrap(), None);

        db.execute_batch("DROP TRIGGER reject_message").unwrap();
        connectors[0] = Box::new(StreamingConnector {
            root: dir.path().to_path_buf(),
            rows: &[
                ("original", "searchable prefix"),
                ("blocked", "blocked visitor"),
            ],
            recover: false,
        });
        let stats = indexer.index_with_connectors(&connectors, false).unwrap();
        assert_eq!(stats.conversations_inserted, 1);
        assert_eq!(indexer.storage.stats().unwrap().total_conversations, 2);
        assert_eq!(indexer.tantivy.doc_count().unwrap(), 2);
    }

    /// Antigravity, plus a summary commit that lands right after each read.
    struct CommitAfterRead {
        inner: crate::connectors::antigravity::AntigravityConnector,
        root: PathBuf,
        pending: std::sync::Mutex<Vec<&'static str>>,
    }

    impl Connector for CommitAfterRead {
        fn agent(&self) -> Agent {
            self.inner.agent()
        }

        fn detect(&self) -> bool {
            true
        }

        fn default_roots(&self) -> Vec<PathBuf> {
            vec![self.root.clone()]
        }

        fn scan(&self, roots: &[PathBuf], since_ts: Option<i64>) -> Result<ConnectorScan> {
            let scan = self.inner.scan(roots, since_ts)?;
            if let Some(id) = self.pending.lock().unwrap().pop() {
                insert_antigravity_summary(&self.root, id);
            }
            Ok(scan)
        }

        fn parser_revision(&self) -> Option<&'static str> {
            self.inner.parser_revision()
        }

        fn source_exists(&self, path: &Path) -> Result<bool> {
            self.inner.source_exists(path)
        }

        fn inventory(&self, roots: &[PathBuf]) -> Result<SourceInventory> {
            self.inner.inventory(roots)
        }
    }

    fn insert_antigravity_summary(root: &Path, id: &str) {
        let db = rusqlite::Connection::open(root.join("conversation_summaries.db")).unwrap();
        db.pragma_update(None, "journal_mode", "WAL").unwrap();
        db.execute_batch(
            "CREATE TABLE IF NOT EXISTS conversation_summaries (
                conversation_id text PRIMARY KEY, title text NOT NULL DEFAULT '',
                preview text NOT NULL DEFAULT '', workspace_uris text NOT NULL,
                parent_conversation_id text NOT NULL DEFAULT '',
                last_modified_time datetime NOT NULL, last_user_input_time datetime NOT NULL)",
        )
        .unwrap();
        db.execute(
            "INSERT INTO conversation_summaries
             (conversation_id, title, last_modified_time, workspace_uris, last_user_input_time)
             VALUES (?1, ?1, '', '[]', '')",
            [id],
        )
        .unwrap();
    }

    #[test]
    fn writes_landing_after_a_connector_read_are_indexed_next_run() {
        let dir = TempDir::new().unwrap();
        let root = dir.path().join("antigravity");
        std::fs::create_dir_all(&root).unwrap();
        insert_antigravity_summary(&root, "early");
        let mut indexer = Indexer::new(&dir.path().join("data"), false).unwrap();
        let connectors: [Box<dyn Connector>; 1] = [Box::new(CommitAfterRead {
            inner: crate::connectors::antigravity::AntigravityConnector::with_homes(None, None),
            root: root.clone(),
            pending: std::sync::Mutex::new(vec!["late"]),
        })];

        let before = chrono::Utc::now().timestamp_millis();
        indexer.index_with_connectors(&connectors, false).unwrap();
        let cursor: i64 = indexer
            .storage
            .get_meta("last_scan_ts")
            .unwrap()
            .unwrap()
            .parse()
            .unwrap();
        let after = chrono::Utc::now().timestamp_millis();
        assert!((before..=after).contains(&cursor));
        assert!(!indexer.should_refresh(Duration::from_secs(2)).unwrap());
        assert_eq!(indexer.storage.stats().unwrap().total_conversations, 1);

        // The commit landed after the read, so it is newer than the cursor.
        let stats = indexer.index_with_connectors(&connectors, false).unwrap();
        assert_eq!(stats.conversations_inserted, 1);
        assert_eq!(indexer.storage.stats().unwrap().total_conversations, 2);
    }

    #[cfg(unix)]
    #[test]
    fn claude_root_spellings_keep_one_row_per_transcript() {
        use crate::connectors::claude_code::ClaudeCodeConnector;

        let dir = TempDir::new().unwrap();
        let home = dir.path().join("home");
        let real = dir.path().join("claude-real");
        let alias = dir.path().join("claude-alias");
        let project = real.join("projects/-repo");
        std::fs::create_dir_all(project.join("s1/subagents")).unwrap();
        std::fs::create_dir_all(&home).unwrap();
        for (path, text) in [
            (project.join("s1.jsonl"), "parent"),
            (project.join("s1/subagents/agent-a.jsonl"), "subagent"),
        ] {
            std::fs::write(
                path,
                format!(
                    r#"{{"type":"user","sessionId":"s1","message":{{"role":"user","content":"{text}"}}}}"#
                ),
            )
            .unwrap();
        }
        std::os::unix::fs::symlink(&real, &alias).unwrap();
        let real = real.canonicalize().unwrap();
        let mut indexer = Indexer::new(&dir.path().join("data"), false).unwrap();

        // Rows from the previous parser revision used the walked spelling.
        for mut conv in ClaudeCodeConnector::with_homes(None, None, None)
            .scan(&[real.join("projects")], None)
            .unwrap()
        {
            conv.source_path = alias.join(conv.source_path.strip_prefix(&real).unwrap());
            indexer.storage.upsert_conversation(&conv).unwrap();
        }
        assert_eq!(indexer.storage.stats().unwrap().total_conversations, 2);

        for config_dir in [&alias, &real, &alias] {
            let connectors: [Box<dyn Connector>; 1] = [Box::new(ClaudeCodeConnector::with_homes(
                Some(home.clone()),
                None,
                Some(config_dir.clone()),
            ))];
            indexer.index_with_connectors(&connectors, false).unwrap();
            let mut paths: Vec<_> = indexer
                .storage
                .get_all_conversations()
                .unwrap()
                .into_iter()
                .map(|row| PathBuf::from(row.source_path))
                .collect();
            paths.sort();
            assert_eq!(
                paths,
                [
                    real.join("projects/-repo/s1/subagents/agent-a.jsonl"),
                    real.join("projects/-repo/s1.jsonl"),
                ],
                "CLAUDE_CONFIG_DIR={}",
                config_dir.display()
            );
        }
        assert!(!stale_cleanup_enabled(&indexer.storage).unwrap());
    }

    #[test]
    fn test_indexer_creation() {
        let temp_dir = TempDir::new().unwrap();
        let indexer = Indexer::new(&temp_dir.path().to_path_buf(), false);
        assert!(indexer.is_ok());
    }

    #[test]
    fn test_indexer_creation_without_semantic() {
        let temp_dir = TempDir::new().unwrap();
        let indexer = Indexer::new(&temp_dir.path().to_path_buf(), false).unwrap();
        assert!(indexer.semantic().is_none());
    }

    #[test]
    fn test_connector_parser_revision_forces_one_full_rescan() {
        let temp_dir = TempDir::new().unwrap();
        let indexer = Indexer::new(&temp_dir.path().to_path_buf(), false).unwrap();
        let connector = crate::connectors::codex::CodexConnector::with_homes(None, None);
        let roots = vec![temp_dir.path().join("codex")];
        std::fs::create_dir_all(&roots[0]).unwrap();
        let root_fingerprint = Indexer::discovered_root_fingerprint(&roots);
        indexer
            .record_connector_root_fingerprint(&connector, &root_fingerprint)
            .unwrap();

        assert_eq!(
            indexer
                .connector_scan_plan(&connector, &roots, Some(1234))
                .unwrap(),
            ConnectorScanPlan {
                since_ts: None,
                root_fingerprint: root_fingerprint.clone(),
            }
        );

        indexer
            .record_connector_parser_revision(&connector)
            .unwrap();
        indexer
            .record_connector_redactor_fingerprint(&connector)
            .unwrap();
        assert_eq!(
            indexer
                .connector_scan_plan(&connector, &roots, Some(1234))
                .unwrap(),
            ConnectorScanPlan {
                since_ts: Some(1234),
                root_fingerprint,
            }
        );
    }

    #[test]
    fn full_dry_run_ignores_incremental_cursor() {
        let temp_dir = TempDir::new().unwrap();
        let indexer = Indexer::new(&temp_dir.path().to_path_buf(), false).unwrap();
        indexer
            .storage
            .set_meta("last_scan_ts", "123456789")
            .unwrap();

        assert_eq!(
            Indexer::scan_since_ts_from(Some(&indexer.storage), false).unwrap(),
            Some(123456789 - SCAN_WATERMARK_SLACK_MS)
        );
        assert_eq!(
            Indexer::scan_since_ts_from(Some(&indexer.storage), true).unwrap(),
            None
        );
        indexer.storage.set_meta("last_scan_ts", "123").unwrap();
        assert_eq!(
            Indexer::scan_since_ts_from(Some(&indexer.storage), false).unwrap(),
            Some(0)
        );
    }

    #[test]
    fn test_unchanged_connector_roots_keep_incremental_since_timestamp() {
        let temp_dir = TempDir::new().unwrap();
        let indexer = Indexer::new(&temp_dir.path().to_path_buf(), false).unwrap();
        let connector = crate::connectors::pi_agent::PiAgentConnector::with_homes(None, None);
        let roots = vec![temp_dir.path().join("pi-agent")];
        std::fs::create_dir_all(&roots[0]).unwrap();

        let first_plan = indexer
            .connector_scan_plan(&connector, &roots, Some(1234))
            .unwrap();
        assert_eq!(first_plan.since_ts, None);
        indexer
            .record_connector_root_fingerprint(&connector, &first_plan.root_fingerprint)
            .unwrap();
        indexer
            .record_connector_parser_revision(&connector)
            .unwrap();
        indexer
            .record_connector_redactor_fingerprint(&connector)
            .unwrap();

        let unchanged_plan = indexer
            .connector_scan_plan(&connector, &roots, Some(1234))
            .unwrap();
        assert_eq!(unchanged_plan.since_ts, Some(1234));
        assert_eq!(unchanged_plan.root_fingerprint, first_plan.root_fingerprint);
    }

    #[test]
    fn test_incomplete_connector_scan_retries_without_time_bound() {
        let temp_dir = TempDir::new().unwrap();
        let indexer = Indexer::new(&temp_dir.path().to_path_buf(), false).unwrap();
        let connector = crate::connectors::pi_agent::PiAgentConnector::with_homes(None, None);
        let roots = vec![temp_dir.path().join("pi-agent")];
        std::fs::create_dir_all(&roots[0]).unwrap();
        let root_fingerprint = Indexer::discovered_root_fingerprint(&roots);
        indexer
            .record_connector_root_fingerprint(&connector, &root_fingerprint)
            .unwrap();
        indexer
            .record_connector_parser_revision(&connector)
            .unwrap();
        indexer
            .record_connector_redactor_fingerprint(&connector)
            .unwrap();

        assert_eq!(
            indexer
                .connector_scan_plan(&connector, &roots, Some(1234))
                .unwrap()
                .since_ts,
            Some(1234)
        );

        indexer.mark_connector_scan_incomplete(&connector).unwrap();
        let retry = indexer
            .connector_scan_plan(&connector, &roots, Some(1234))
            .unwrap();
        assert_eq!(retry.since_ts, None);
        assert_eq!(retry.root_fingerprint, root_fingerprint);
    }

    #[test]
    fn test_changed_connector_roots_force_unbounded_scan() {
        let temp_dir = TempDir::new().unwrap();
        let indexer = Indexer::new(&temp_dir.path().to_path_buf(), false).unwrap();
        let connector = crate::connectors::pi_agent::PiAgentConnector::with_homes(None, None);
        let first_root = temp_dir.path().join("pi-agent");
        let additional_root = temp_dir.path().join("fleet-agent");
        std::fs::create_dir_all(&first_root).unwrap();
        std::fs::create_dir_all(&additional_root).unwrap();

        let initial_fingerprint =
            Indexer::discovered_root_fingerprint(std::slice::from_ref(&first_root));
        indexer
            .record_connector_root_fingerprint(&connector, &initial_fingerprint)
            .unwrap();

        let changed_plan = indexer
            .connector_scan_plan(&connector, &[first_root, additional_root], Some(1234))
            .unwrap();
        assert_eq!(changed_plan.since_ts, None);
        assert_ne!(changed_plan.root_fingerprint, initial_fingerprint);
    }

    #[test]
    fn changed_extra_patterns_force_unbounded_connector_rescan() {
        let temp_dir = TempDir::new().unwrap();
        let data_dir = temp_dir.path().join("data");
        let patterns = temp_dir.path().join("redaction-patterns.txt");
        std::fs::write(&patterns, "internal_id\tACME-[0-9]{6}\n").unwrap();
        let connector = crate::connectors::pi_agent::PiAgentConnector::with_homes(None, None);
        let roots = vec![temp_dir.path().join("pi-agent")];
        std::fs::create_dir_all(&roots[0]).unwrap();

        let first_redactor = Redactor::from_optional_file(Some(&patterns)).unwrap();
        let first_fingerprint = first_redactor.fingerprint().to_string();
        let first = Indexer::new_with_redactor(&data_dir, false, first_redactor).unwrap();
        let root_fingerprint = Indexer::discovered_root_fingerprint(&roots);
        first
            .record_connector_root_fingerprint(&connector, &root_fingerprint)
            .unwrap();
        first.record_connector_parser_revision(&connector).unwrap();
        first
            .record_connector_redactor_fingerprint(&connector)
            .unwrap();
        assert_eq!(
            first
                .connector_scan_plan(&connector, &roots, Some(1234))
                .unwrap()
                .since_ts,
            Some(1234)
        );
        drop(first);

        std::fs::write(&patterns, "internal_id\tACME-[0-9]{7}\n").unwrap();
        let second_redactor = Redactor::from_optional_file(Some(&patterns)).unwrap();
        assert_ne!(second_redactor.fingerprint(), first_fingerprint);
        let second = Indexer::new_with_redactor(&data_dir, false, second_redactor).unwrap();
        assert_eq!(
            second
                .connector_scan_plan(&connector, &roots, Some(1234))
                .unwrap()
                .since_ts,
            None
        );
    }

    #[test]
    fn test_late_discovered_connector_root_forces_unbounded_scan() {
        let temp_dir = TempDir::new().unwrap();
        let indexer = Indexer::new(&temp_dir.path().to_path_buf(), false).unwrap();
        let connector = crate::connectors::pi_agent::PiAgentConnector::with_homes(None, None);
        let first_root = temp_dir.path().join("pi-agent");
        let late_root = temp_dir.path().join("later-fleet-agent");
        std::fs::create_dir_all(&first_root).unwrap();
        let configured_roots = vec![first_root, late_root.clone()];

        let before_discovery = Indexer::discovered_root_fingerprint(&configured_roots);
        indexer
            .record_connector_root_fingerprint(&connector, &before_discovery)
            .unwrap();
        std::fs::create_dir_all(late_root).unwrap();

        let discovered_plan = indexer
            .connector_scan_plan(&connector, &configured_roots, Some(1234))
            .unwrap();
        assert_eq!(discovered_plan.since_ts, None);
        assert_ne!(discovered_plan.root_fingerprint, before_discovery);
    }

    #[test]
    fn test_indexer_needs_initial_index() {
        let temp_dir = TempDir::new().unwrap();
        let indexer = Indexer::new(&temp_dir.path().to_path_buf(), false).unwrap();
        // Fresh database should need initial index
        assert!(indexer.needs_initial_index().unwrap());
    }

    #[test]
    fn test_indexer_storage_access() {
        let temp_dir = TempDir::new().unwrap();
        let indexer = Indexer::new(&temp_dir.path().to_path_buf(), false).unwrap();

        let stats = indexer.storage().stats().unwrap();
        assert_eq!(stats.total_conversations, 0);
    }

    #[test]
    fn test_indexer_tantivy_access() {
        let temp_dir = TempDir::new().unwrap();
        let indexer = Indexer::new(&temp_dir.path().to_path_buf(), false).unwrap();

        let count = indexer.tantivy().doc_count().unwrap();
        assert_eq!(count, 0);
    }

    #[test]
    fn indexer_prepares_redacted_title_messages_and_fingerprint() {
        let temp_dir = TempDir::new().unwrap();
        let indexer = Indexer::new(&temp_dir.path().to_path_buf(), false).unwrap();
        let original_fingerprint = "raw-source-fingerprint";
        let conversation = crate::model::Conversation {
            agent: Agent::Codex,
            external_id: Some("redaction-boundary".to_string()),
            title: Some("Use sk-proj-abcdefghijklmnopqrstuvwxyz012345".to_string()),
            workspace: None,
            source_path: temp_dir.path().join("fixture.jsonl"),
            source_files: Vec::new(),
            source_fingerprint: original_fingerprint.to_string(),
            started_at: None,
            ended_at: None,
            messages: vec![crate::model::Message {
                idx: 0,
                role: crate::model::Role::User,
                content: "PASSWORD=correct-horse-battery-staple".to_string(),
                timestamp: None,
                model: None,
            }],
            usage: vec![crate::model::UsageRecord {
                metadata: crate::model::UsageMetadata {
                    task: Some("--token fixture-task-secret-123".to_string()),
                    billing_base_url: Some(
                        "https://user:fixture-url-secret-123@example.invalid".to_string(),
                    ),
                    ..Default::default()
                },
                ..Default::default()
            }],
            metadata: Default::default(),
            links: vec![],
            host: crate::model::default_host(),
            logical_source_key: None,
            source_digests: Vec::new(),
        };

        let mut prepared = conversation;
        let redaction = indexer.redactor.redact_conversation(&mut prepared);
        assert_eq!(redaction.counts.by_type.get("openai_api_key"), Some(&1));
        assert_eq!(redaction.counts.by_type.get("credential"), Some(&2));
        assert_eq!(
            prepared.title.as_deref(),
            Some("Use ***REDACTED:openai_api_key***")
        );
        assert_eq!(
            prepared.messages[0].content,
            "PASSWORD=***REDACTED:credential***"
        );
        assert_eq!(
            prepared.usage[0].metadata.task.as_deref(),
            Some("--token ***REDACTED:credential***")
        );
        assert_eq!(
            prepared.usage[0].metadata.billing_base_url.as_deref(),
            Some("https://user:***REDACTED:url_password***@example.invalid")
        );
        assert_ne!(prepared.source_fingerprint, original_fingerprint);
        assert_eq!(
            prepared.source_fingerprint,
            indexer.redactor.source_fingerprint(original_fingerprint)
        );
    }

    #[test]
    fn test_indexer_creates_data_dir() {
        let temp_dir = TempDir::new().unwrap();
        let data_dir = temp_dir.path().join("nested").join("data");

        let indexer = Indexer::new(&data_dir, false).unwrap();
        assert!(data_dir.join("sess.db").exists());
        assert!(data_dir.join("tantivy").exists());
    }

    #[test]
    fn missing_sources_are_kept_unless_stale_cleanup_is_on() {
        let temp_dir = TempDir::new().unwrap();
        let mut indexer = Indexer::new(&temp_dir.path().to_path_buf(), false).unwrap();
        indexer.tantivy.start_writer().unwrap();
        let missing = temp_dir.path().join("pruned-by-harness.jsonl");
        let conv = crate::model::Conversation {
            agent: Agent::ClaudeCode,
            external_id: Some("gone".to_string()),
            title: Some("Gone".to_string()),
            workspace: None,
            source_path: missing.clone(),
            source_files: Vec::new(),
            source_fingerprint: "fp".to_string(),
            started_at: Some(1000),
            ended_at: Some(2000),
            messages: vec![crate::model::Message {
                idx: 0,
                role: crate::model::Role::User,
                content: "keep me".to_string(),
                timestamp: Some(1000),
                model: None,
            }],
            usage: vec![],
            metadata: Default::default(),
            links: vec![],
            host: crate::model::default_host(),
            logical_source_key: None,
            source_digests: Vec::new(),
        };
        index_conversation(&mut indexer, &conv, &mut IndexStats::default()).unwrap();
        indexer.tantivy.commit().unwrap();

        let connectors: Vec<Box<dyn Connector>> = vec![Box::new(
            crate::connectors::claude_code::ClaudeCodeConnector::with_homes(None, None, None),
        )];
        let completed = HashSet::from([Agent::ClaudeCode]);
        assert!(!stale_cleanup_enabled(&indexer.storage).unwrap());
        let summary = indexer.delete_missing(&connectors, &completed).unwrap();
        assert!(summary.deleted_ids.is_empty());
        assert!(indexer.storage.has_source_path(&missing).unwrap());

        indexer.storage.set_meta(STALE_CLEANUP_KEY, "on").unwrap();
        let summary = indexer.delete_missing(&connectors, &completed).unwrap();
        assert_eq!(summary.deleted_ids.len(), 1);
    }

    #[test]
    fn local_scans_stamp_the_default_host_and_stay_on_it() {
        let dir = TempDir::new().unwrap();
        let data_dir = dir.path().join("data");
        Storage::new(&data_dir.join("sess.db"))
            .unwrap()
            .set_default_host("shuvdev")
            .unwrap();
        let mut indexer = Indexer::new(&data_dir, false).unwrap();
        let mut other_host = crate::model::Conversation {
            host: "shuvbot".into(),
            ..StreamingConnector {
                root: dir.path().to_path_buf(),
                rows: &[],
                recover: false,
            }
            .conversation("original", "from shuvbot")
        };
        other_host.source_fingerprint = "shuvbot-fp".into();
        let other_id = indexer
            .storage
            .upsert_conversation(&other_host)
            .unwrap()
            .conversation_id;

        let connectors: [Box<dyn Connector>; 1] = [Box::new(StreamingConnector {
            root: dir.path().to_path_buf(),
            rows: &[("original", "before")],
            recover: false,
        })];
        indexer.index_with_connectors(&connectors, true).unwrap();
        indexer.index_with_connectors(&connectors, true).unwrap();
        let rows = indexer.storage.get_all_conversations().unwrap();
        assert_eq!(
            rows.iter()
                .map(|row| (row.id, row.host.as_str()))
                .collect::<Vec<_>>(),
            [(other_id, "shuvbot"), (other_id + 1, "shuvdev")]
        );
        let hits = crate::search::query::execute(
            &crate::search::SearchQuery {
                host_filter: Some("shuvdev".into()),
                ..Default::default()
            },
            &indexer.tantivy,
        )
        .unwrap()
        .hits;
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].host, "shuvdev");

        // Stale cleanup on this host never touches another host's rows.
        indexer.storage.set_meta(STALE_CLEANUP_KEY, "on").unwrap();
        let summary = indexer
            .delete_missing(&connectors, &HashSet::from([Agent::Codex]))
            .unwrap();
        assert_eq!(summary.deleted_ids, [other_id + 1]);
        assert!(
            indexer
                .storage
                .get_conversation(other_id)
                .unwrap()
                .is_some()
        );
    }

    #[test]
    fn archive_mode_keeps_rows_whose_sources_disappeared() {
        let temp_dir = TempDir::new().unwrap();
        let mut indexer = Indexer::new(&temp_dir.path().to_path_buf(), false).unwrap();
        indexer.tantivy.start_writer().unwrap();
        let mut conv = StreamingConnector {
            root: temp_dir.path().to_path_buf(),
            rows: &[],
            recover: false,
        }
        .conversation("pruned", "keep me");
        conv.agent = Agent::ClaudeCode;
        index_conversation(&mut indexer, &conv, &mut IndexStats::default()).unwrap();
        indexer.tantivy.commit().unwrap();
        indexer.storage.set_meta(STALE_CLEANUP_KEY, "on").unwrap();
        indexer
            .storage
            .set_meta(crate::storage::sqlite::ARCHIVE_MODE_KEY, "on")
            .unwrap();
        assert!(!stale_cleanup_enabled(&indexer.storage).unwrap());

        let connectors: Vec<Box<dyn Connector>> = vec![Box::new(
            crate::connectors::claude_code::ClaudeCodeConnector::with_homes(None, None, None),
        )];
        let completed = HashSet::from([Agent::ClaudeCode]);
        let preview = Indexer::index_dry_run_with_connectors(
            Some(&indexer.storage),
            &[],
            &indexer.redactor,
            false,
        )
        .unwrap();
        assert!(preview.archive_mode && preview.would_delete.is_empty());
        let summary = indexer.delete_missing(&connectors, &completed).unwrap();
        assert!(summary.deleted_ids.is_empty());
        assert_eq!(indexer.storage.stats().unwrap().total_conversations, 1);

        indexer
            .storage
            .set_meta(crate::storage::sqlite::ARCHIVE_MODE_KEY, "off")
            .unwrap();
        let summary = indexer.delete_missing(&connectors, &completed).unwrap();
        assert_eq!(summary.deleted_ids.len(), 1);
    }

    #[test]
    fn test_index_conversation_direct() {
        let temp_dir = TempDir::new().unwrap();
        let mut indexer = Indexer::new(&temp_dir.path().to_path_buf(), false).unwrap();

        // Start writer for indexing
        indexer.tantivy.start_writer().unwrap();

        let conv = crate::model::Conversation {
            agent: Agent::ClaudeCode,
            external_id: Some("test".to_string()),
            title: Some("Test".to_string()),
            workspace: Some(std::path::PathBuf::from("/test")),
            source_path: std::path::PathBuf::from("/test/session.jsonl"),
            source_files: vec![crate::model::SourceFile {
                path: std::path::PathBuf::from("/test/session.jsonl"),
                mtime: 1000,
                size: 100,
            }],
            source_fingerprint: "fp123".to_string(),
            started_at: Some(1000),
            ended_at: Some(2000),
            messages: vec![crate::model::Message {
                idx: 0,
                role: crate::model::Role::User,
                content: "Hello".to_string(),
                timestamp: Some(1000),
                model: None,
            }],
            usage: vec![],
            metadata: Default::default(),
            links: vec![],
            host: crate::model::default_host(),
            logical_source_key: None,
            source_digests: Vec::new(),
        };

        let mut stats = IndexStats::default();
        index_conversation(&mut indexer, &conv, &mut stats).unwrap();
        indexer.tantivy.commit().unwrap();

        assert_eq!(stats.conversations_indexed, 1);
        assert_eq!(stats.conversations_inserted, 1);
        assert_eq!(stats.messages_indexed, 1);

        // Verify in Tantivy
        assert_eq!(indexer.tantivy().doc_count().unwrap(), 1);

        // Verify in SQLite
        let db_stats = indexer.storage().stats().unwrap();
        assert_eq!(db_stats.total_conversations, 1);
    }

    #[test]
    fn test_index_conversation_idempotent() {
        let temp_dir = TempDir::new().unwrap();
        let mut indexer = Indexer::new(&temp_dir.path().to_path_buf(), false).unwrap();

        // Start writer for indexing
        indexer.tantivy.start_writer().unwrap();

        let conv = crate::model::Conversation {
            agent: Agent::Codex,
            external_id: None,
            title: Some("Idempotent Test".to_string()),
            workspace: None,
            source_path: std::path::PathBuf::from("/test/idem.jsonl"),
            source_files: vec![crate::model::SourceFile {
                path: std::path::PathBuf::from("/test/idem.jsonl"),
                mtime: 1000,
                size: 50,
            }],
            source_fingerprint: "idem_fp".to_string(),
            started_at: Some(1000),
            ended_at: None,
            messages: vec![crate::model::Message {
                idx: 0,
                role: crate::model::Role::User,
                content: "Test".to_string(),
                timestamp: None,
                model: None,
            }],
            usage: vec![],
            metadata: Default::default(),
            links: vec![],
            host: crate::model::default_host(),
            logical_source_key: None,
            source_digests: Vec::new(),
        };

        // Index twice with same fingerprint
        let mut stats1 = IndexStats::default();
        index_conversation(&mut indexer, &conv, &mut stats1).unwrap();
        indexer.tantivy.commit().unwrap();

        let mut stats2 = IndexStats::default();
        index_conversation(&mut indexer, &conv, &mut stats2).unwrap();
        indexer.tantivy.commit().unwrap();

        // Second time should not change (same fingerprint)
        assert_eq!(stats2.conversations_updated, 0);
        assert_eq!(stats2.conversations_inserted, 0);

        // Still only 1 doc in Tantivy
        assert_eq!(indexer.tantivy().doc_count().unwrap(), 1);
        let id = indexer.storage().get_all_conversations().unwrap()[0].id;
        indexer.migrate_redaction().unwrap();
        indexer.storage().store_embedding(id, &[0.25, 0.5]).unwrap();
        indexer.migrate_redaction().unwrap();
        assert_eq!(
            indexer.storage().get_embedding(id).unwrap().unwrap(),
            vec![0.25, 0.5]
        );
        assert!(indexer.redaction_migration_is_current().unwrap());
        let key = REDACTION_MIGRATION_IN_PROGRESS_KEY;
        assert!(indexer.storage().get_meta(key).unwrap().is_none());
    }

    #[test]
    fn failed_rebuild_rolls_back_its_queued_delete_all() {
        let dir = TempDir::new().unwrap();
        let mut indexer = Indexer::new(&dir.path().to_path_buf(), false).unwrap();
        let connectors: [Box<dyn Connector>; 1] = [Box::new(StreamingConnector {
            root: dir.path().to_path_buf(),
            rows: &[("kept", "rebuild keeps me")],
            recover: false,
        })];
        indexer.index_with_connectors(&connectors, true).unwrap();
        assert_eq!(indexer.tantivy.doc_count().unwrap(), 1);

        // Reading a conversation's messages fails partway through the rebuild.
        rusqlite::Connection::open(dir.path().join("sess.db"))
            .unwrap()
            .execute_batch("ALTER TABLE messages RENAME TO messages_unavailable")
            .unwrap();
        assert!(indexer.rebuild().is_err());
        assert!(!indexer.tantivy.has_pending_changes());

        // A later commit must not publish the abandoned delete-all.
        indexer.tantivy.delete_conversations(&[i64::MAX]).unwrap();
        indexer.tantivy.commit().unwrap();
        assert_eq!(indexer.tantivy.doc_count().unwrap(), 1);
    }

    #[test]
    fn test_rebuild_empty() {
        let temp_dir = TempDir::new().unwrap();
        let mut indexer = Indexer::new(&temp_dir.path().to_path_buf(), false).unwrap();

        let stats = indexer.rebuild().unwrap();
        assert_eq!(stats.conversations_indexed, 0);
    }

    #[test]
    fn opencode_route_does_not_widen_missing_db_root() {
        let root = PathBuf::from("/view/home/opencode.db");
        let sibling = PathBuf::from("/view/home/sibling.db");
        let route = route_receipts(
            Agent::OpenCode,
            std::slice::from_ref(&root),
            std::slice::from_ref(&sibling),
        );
        assert!(route.routed.is_empty());
        assert!(route.targets.is_empty());
        assert!(!route.rescan);
    }

    fn index_conversation(
        indexer: &mut Indexer,
        conv: &Conversation,
        stats: &mut IndexStats,
    ) -> Result<()> {
        let outcome = indexer.storage.upsert_conversation(conv)?;
        Indexer::index_conversation(&mut indexer.tantivy, conv, outcome, stats)
    }
}
