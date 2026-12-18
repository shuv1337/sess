use std::path::PathBuf;
use std::sync::Arc;

use anyhow::{Context, Result};
use clap::Parser;

mod cli;
mod connectors;
mod indexer;
mod model;
mod receipts;
mod redaction;
mod scope;
mod search;
mod sources;
mod storage;
mod tui;
mod usage;

use cli::{AgentInfoOutput, Cli, Commands, DEFAULT_MAX_AGE, SearchOutput, StatsOutput};
use indexer::Indexer;

fn effective_max_age(flags: &GlobalFlags) -> std::time::Duration {
    flags.max_age.unwrap_or(DEFAULT_MAX_AGE)
}

/// Run an auto-refresh if the index is stale.
///
/// `--no-auto-index` suppresses both initial and freshness refresh.
/// `--no-refresh` suppresses only age-based refresh; initial (empty DB) still runs.
fn maybe_auto_refresh(flags: &GlobalFlags, indexer: &mut Indexer) -> Result<()> {
    if flags.no_auto_index {
        return Ok(());
    }
    if indexer.needs_initial_index()? {
        eprintln!("No existing index found. Running initial index...");
        indexer.full_index()?;
        // A fresh index only contains documents written by this binary.
        indexer.mark_tantivy_docs_current()?;
        return Ok(());
    }
    let rescanned = indexer.needs_connector_rescan()?;
    if rescanned {
        eprintln!("Connector data model changed. Refreshing source records...");
        indexer.incremental_index()?;
    }
    upgrade_tantivy_docs(indexer)?;
    if rescanned || flags.no_refresh {
        return Ok(());
    }
    let max_age = effective_max_age(flags);
    if indexer.should_refresh(max_age)? {
        eprintln!(
            "Index is stale (>{:?}); running incremental refresh...",
            max_age
        );
        indexer.incremental_index()?;
    }
    Ok(())
}

/// Rebuild Tantivy from SQLite once when its documents use an older format.
fn upgrade_tantivy_docs(indexer: &mut Indexer) -> Result<()> {
    if indexer.needs_tantivy_doc_upgrade()? {
        eprintln!("Search index document format changed. Rebuilding from local data (one-time)...");
        indexer.rebuild()?;
    }
    Ok(())
}

fn main() {
    // Initialize tracing
    tracing_subscriber::fmt()
        .with_env_filter("sess=info,warn")
        .with_writer(std::io::stderr)
        .init();

    if let Err(e) = run() {
        eprintln!("Error: {:#}", e);
        std::process::exit(1);
    }
}

/// Subset of CLI flags shared across subcommand arms after destructuring.
struct GlobalFlags {
    no_auto_index: bool,
    no_refresh: bool,
    no_semantic: bool,
    max_age: Option<std::time::Duration>,
}

impl GlobalFlags {
    fn from_cli(cli: &Cli) -> Self {
        Self {
            no_auto_index: cli.no_auto_index,
            no_refresh: cli.no_refresh,
            no_semantic: cli.no_semantic,
            max_age: cli.max_age,
        }
    }
}

fn run() -> Result<()> {
    let cli = Cli::parse();
    let flags = GlobalFlags::from_cli(&cli);

    // Project scope: default to the repository containing the cwd; global
    // when outside a repo or with `-g/--all`.
    let project_scope = scope::resolve_current(cli.all);

    // Determine data directory
    let data_dir = cli
        .data_dir
        .clone()
        .or_else(|| dirs::data_local_dir().map(|d| d.join("sess")))
        .context("Could not determine data directory. Use --data-dir or set SESS_DATA_DIR.")?;

    // An index preview is the one command with a filesystem read-only
    // contract. All other commands retain the normal create-on-first-use
    // behavior for the sess data directory.
    if !matches!(
        &cli.command,
        Some(
            Commands::Index { dry_run: true, .. }
                | Commands::Redact { dry_run: true, .. }
                | Commands::Sources { .. }
        )
    ) {
        std::fs::create_dir_all(&data_dir)?;
    }

    match cli.command {
        None => {
            // Default: launch TUI
            let mut indexer = Indexer::new(&data_dir, !flags.no_semantic)?;

            maybe_auto_refresh(&flags, &mut indexer)?;

            // Get references for TUI
            let tantivy = Arc::new(indexer.tantivy().clone());
            let refresh_cfg = tui::RefreshConfig {
                data_dir: data_dir.clone(),
                enable_semantic: !flags.no_semantic,
                max_age: effective_max_age(&flags),
                interval: std::time::Duration::from_secs(5 * 60),
                enabled: !flags.no_auto_index && !flags.no_refresh,
            };
            let storage = indexer.storage();

            // Run TUI
            tui::run_app(storage, &tantivy, refresh_cfg, project_scope)?;
        }
        Some(Commands::Search {
            query,
            agent,
            workspace,
            host,
            since,
            until,
            limit,
            offset,
            no_group,
            ranking,
            semantic,
            rrf_k,
            json,
        }) => {
            let agent_filter = agent.as_deref().map(str::parse).transpose()?;
            if let Some(host) = host.as_deref() {
                model::validate_host(host)?;
            }
            let mut indexer = Indexer::new(&data_dir, !flags.no_semantic && semantic)?;

            maybe_auto_refresh(&flags, &mut indexer)?;

            // Explicit --workspace overrides implicit project scope.
            let scope_roots = if workspace.is_none() {
                project_scope.as_ref().map(|s| s.roots.clone())
            } else {
                None
            };

            // Build search query
            let search_query = search::SearchQuery {
                text: query.clone(),
                agent_filter,
                workspace_filter: workspace,
                scope_roots: scope_roots.clone(),
                host_filter: host.clone(),
                since: since.and_then(|s| cli::parse_date(&s).ok()),
                until: until.and_then(|u| cli::parse_until_date(&u).ok()),
                limit,
                offset,
                ranking: ranking.into(),
                rrf_k,
            };

            let mut semantic_results = Vec::new();
            if let Some(semantic_idx) = indexer.semantic() {
                let mut embeddings = indexer.storage().get_all_embeddings()?;
                // Filter before taking the nearest neighbours, so out-of-scope
                // conversations cannot crowd in-scope ones out of the top 50.
                if scope_roots.is_some() || host.is_some() {
                    let allowed = indexer
                        .storage()
                        .scoped_conversation_ids(scope_roots.as_deref(), host.as_deref())?;
                    embeddings.retain(|(id, _)| allowed.contains(id));
                }
                if !embeddings.is_empty() {
                    semantic_results = semantic_idx.search(&query, &embeddings, 50)?;
                }
            }

            let results = search::query::execute_ranked(
                &search_query,
                indexer.tantivy(),
                (!no_group).then(|| indexer.storage()),
                &semantic_results,
            )?;

            if json {
                let output = SearchOutput::from_results(results, &query);
                println!("{}", serde_json::to_string_pretty(&output)?);
            } else {
                // Human-friendly output
                println!("Query: {}", query);
                if let Some(ref scope) = project_scope
                    && scope_roots.is_some()
                {
                    println!("Scope: {} (use -g/--all for everything)", scope.describe());
                }
                if let Some(ref host) = host {
                    println!("Host: {host}");
                }
                println!(
                    "Found {} keyword matches before grouping in {}ms",
                    results.total_hits, results.query_time_ms
                );
                println!();

                for (i, hit) in results.hits.iter().enumerate() {
                    let title = hit.title.clone().unwrap_or_else(|| "Untitled".to_string());
                    let date = hit
                        .created_at
                        .map(|ts| {
                            chrono::DateTime::from_timestamp_millis(ts)
                                .map(|dt| dt.format("%Y-%m-%d").to_string())
                                .unwrap_or_default()
                        })
                        .unwrap_or_default();

                    println!("{}. [{}] {} - {}", i + 1, hit.agent.icon(), title, date);
                    if let Some(label) = hit.match_label() {
                        println!("   {label}");
                    }
                    if hit.host == model::DEFAULT_HOST {
                        println!("   {}", hit.source_path);
                    } else {
                        println!("   {}:{}", hit.host, hit.source_path);
                    }
                    if !hit.preview.is_empty() {
                        let preview = if hit.preview.len() > 100 {
                            format!("{}...", &hit.preview[..100])
                        } else {
                            hit.preview.clone()
                        };
                        println!("   {}", preview);
                    }
                    println!();
                }
            }
        }
        Some(Commands::Index {
            full,
            rebuild,
            dry_run,
            source_home,
            backing_root,
            host,
            paths_from,
        }) => {
            let source_home = parse_host_dirs(&source_home)?;
            let backing_root = parse_host_dirs(&backing_root)?;
            if let Some(host) = host.as_deref() {
                model::validate_host(host)?;
            }
            if dry_run && (!source_home.is_empty() || !backing_root.is_empty() || host.is_some()) {
                anyhow::bail!("--dry-run does not support source homes yet");
            }
            if dry_run {
                let kind = if full { "full" } else { "incremental" };
                println!("Running dry-run {kind} index (no writes)...");
                let report = Indexer::index_dry_run_from(&data_dir, full)?;
                let total_scanned: usize = report.would_scan_by_agent.values().sum();
                println!("Would scan: {} files", total_scanned);
                for (agent, count) in &report.would_scan_by_agent {
                    println!("  {}: {}", agent.display_name(), count);
                }
                print_redaction_counts(&report.redactions);
                println!("Would insert: {}", report.would_insert);
                println!("Would update: {}", report.would_update);
                if report.archive_mode {
                    println!("Would delete: 0 (archive mode keeps every session)");
                } else if report.stale_cleanup_enabled {
                    println!("Would delete: {}", report.would_delete.len());
                } else {
                    println!(
                        "Would delete: {} (moved sessions only; stale cleanup is off)",
                        report.would_delete.len()
                    );
                }
                for m in &report.would_delete {
                    println!(
                        "  - [{}] id={} {}",
                        m.agent.slug(),
                        m.id,
                        m.source_path.display()
                    );
                }
                if !report.uncertain_paths.is_empty() {
                    println!(
                        "Uncertain (kept): {} rows could not be verified",
                        report.uncertain_paths.len()
                    );
                    for (id, p, e) in &report.uncertain_paths {
                        println!("  ? id={} {} ({})", id, p.display(), e);
                    }
                }
                return Ok(());
            }

            let mut indexer = Indexer::new(&data_dir, !flags.no_semantic)?;
            if !source_home.is_empty() || !backing_root.is_empty() {
                let storage = indexer.storage();
                let mut homes = storage.source_homes()?;
                connectors::source_home::merge_source_homes(
                    &mut homes,
                    &source_home,
                    &backing_root,
                )?;
                storage.set_source_homes(&homes)?;
            }

            if let (Some(host), Some(receipts)) = (host.as_deref(), paths_from.as_deref()) {
                println!(
                    "Indexing receipts for {host} from {}...",
                    receipts.display()
                );
                let report = indexer.index_receipts(host, receipts)?;
                upgrade_tantivy_docs(&mut indexer)?;
                println!(
                    "Read {} receipts ({} files, {} not indexed by any connector); bytes {}..{}",
                    report.receipts,
                    report.files,
                    report.unrouted,
                    report.start_offset,
                    report.end_offset
                );
                println!(
                    "Indexed {} conversations ({} new, {} updated) with {} messages in {}ms",
                    report.stats.conversations_indexed,
                    report.stats.conversations_inserted,
                    report.stats.conversations_updated,
                    report.stats.messages_indexed,
                    report.stats.time_ms
                );
                print_redaction_counts(&report.stats.redactions);
                return Ok(());
            }

            let stats = if rebuild {
                println!("Rebuilding index from SQLite...");
                indexer.rebuild()?
            } else if let Some(host) = host.as_deref() {
                println!("Indexing source home {host}...");
                indexer.index_source_homes(full, Some(host))?
            } else if full {
                println!("Running full index...");
                indexer.full_index()?
            } else {
                println!("Running incremental index...");
                indexer.incremental_index()?
            };
            if !rebuild {
                upgrade_tantivy_docs(&mut indexer)?;
            }

            println!(
                "Indexed {} conversations ({} new, {} updated) with {} messages in {}ms",
                stats.conversations_indexed,
                stats.conversations_inserted,
                stats.conversations_updated,
                stats.messages_indexed,
                stats.time_ms
            );
            print_redaction_counts(&stats.redactions);
        }
        Some(Commands::Redact {
            migrate: _,
            dry_run,
        }) => {
            let report = if dry_run {
                indexer::redaction_dry_run_from(&data_dir)?
            } else {
                let mut indexer = Indexer::new(&data_dir, !flags.no_semantic)?;
                indexer.migrate_redaction()?
            };
            if dry_run {
                println!(
                    "Scanned {} conversations; {} conversations, {} titles, and {} messages would change",
                    report.conversations_scanned,
                    report.conversations_changed,
                    report.titles_changed,
                    report.messages_changed,
                );
            } else {
                println!(
                    "Migrated {} conversations; changed {} conversations, {} titles, and {} messages",
                    report.conversations_scanned,
                    report.conversations_changed,
                    report.titles_changed,
                    report.messages_changed,
                );
            }
            print_redaction_counts(&report.counts);
            if report.rebuilt_tantivy {
                println!("Rebuilt Tantivy from redacted SQLite data.");
            } else if dry_run {
                println!("Dry run: no SQLite, Tantivy, embedding, or migration-state writes.");
            }
        }
        Some(Commands::Stats { host, json }) => {
            let _ = &flags;
            if let Some(host) = host.as_deref() {
                model::validate_host(host)?;
            }
            let indexer = Indexer::new(&data_dir, false)?;
            let stats = indexer.storage().stats_scoped(
                project_scope.as_ref().map(|s| s.roots.as_slice()),
                host.as_deref(),
            )?;

            if json {
                let mut output = StatsOutput::from_storage_stats(stats);
                output.scope = project_scope.as_ref().map(|s| s.describe());
                output.host = host;
                let state = indexer.redaction_migration_state()?;
                output.redaction = cli::RedactionStatusOutput {
                    current: indexer.redaction_migration_is_current()?,
                    version: redaction::REDACTOR_VERSION,
                    fingerprint: indexer.redactor().fingerprint().to_string(),
                    completed_at: state.and_then(|state| {
                        chrono::DateTime::from_timestamp_millis(state.completed_at)
                            .map(|date| date.with_timezone(&chrono::Local).to_rfc3339())
                    }),
                };
                println!("{}", serde_json::to_string_pretty(&output)?);
            } else {
                println!("Storage Statistics");
                println!("==================");
                println!();
                if let Some(ref scope) = project_scope {
                    println!("Scope: {} (use -g/--all for everything)", scope.describe());
                    println!();
                }
                if let Some(ref host) = host {
                    println!("Host: {host}");
                    println!();
                }
                println!("Total Conversations: {}", stats.total_conversations);
                println!("Total Messages: {}", stats.total_messages);
                println!("Database Size: {} bytes", stats.db_size_bytes);
                if let Some(last_indexed) = stats.last_indexed_at {
                    let date = chrono::DateTime::from_timestamp_millis(last_indexed)
                        .map(|dt| dt.to_rfc3339())
                        .unwrap_or_default();
                    println!("Last Indexed: {}", date);
                }
                let state = indexer.redaction_migration_state()?;
                println!(
                    "Redaction Migration: {}",
                    if indexer.redaction_migration_is_current()? {
                        "current"
                    } else {
                        "required"
                    }
                );
                if let Some(state) = state
                    && let Some(date) = chrono::DateTime::from_timestamp_millis(state.completed_at)
                {
                    println!(
                        "Redaction Completed: {}",
                        date.with_timezone(&chrono::Local)
                            .format("%Y-%m-%d %H:%M:%S %Z")
                    );
                }
                println!();
                println!("By Agent:");
                for (agent, agent_stats) in &stats.by_agent {
                    println!(
                        "  {}: {} conversations, {} messages",
                        agent.display_name(),
                        agent_stats.conversations,
                        agent_stats.messages
                    );
                }
                if stats.by_host.len() > 1 || host.is_some() {
                    println!();
                    println!("By Host:");
                    let mut hosts: Vec<_> = stats.by_host.iter().collect();
                    hosts.sort_by(|a, b| a.0.cmp(b.0));
                    for (host, host_stats) in hosts {
                        println!(
                            "  {}: {} conversations, {} messages",
                            host, host_stats.conversations, host_stats.messages
                        );
                    }
                }
            }
        }
        Some(Commands::Usage {
            agent,
            provider,
            model,
            variant,
            task,
            workspace,
            host,
            exclude_synthetic,
            estimate_list_costs,
            since,
            until,
            bucket,
            top,
            json,
            html,
        }) => {
            // Usage analytics only reads normalized SQLite data. Avoid loading
            // the semantic model/ONNX runtime while retaining the same
            // connector-rescan and freshness behavior below.
            for host in &host {
                model::validate_host(host)?;
            }
            let mut indexer = Indexer::new(&data_dir, false)?;
            maybe_auto_refresh(&flags, &mut indexer)?;

            let agents = agent
                .into_iter()
                .map(|value| value.parse::<model::Agent>())
                .collect::<Result<Vec<_>>>()?;
            let since = since.as_deref().map(cli::parse_date).transpose()?;
            let until = until.as_deref().map(cli::parse_until_date).transpose()?;
            if let (Some(since), Some(until)) = (since, until)
                && since > until
            {
                anyhow::bail!("--since must not be later than --until");
            }
            let scope_roots = if workspace.is_none() {
                project_scope.as_ref().map(|s| s.roots.clone())
            } else {
                None
            };
            let filters = usage::UsageFilters {
                agents,
                providers: provider,
                models: model,
                workspace,
                scope_roots,
                hosts: host.clone(),
                variants: variant,
                tasks: task,
                exclude_synthetic,
                estimate_list_costs,
                since,
                until,
                bucket: bucket.into(),
            };
            let dataset = if host.is_empty() {
                indexer.storage().usage_dataset()?
            } else {
                indexer.storage().usage_dataset_for_hosts(&host)?
            };
            let mut report = usage::build_report(&dataset, &filters);

            if json {
                // Offender rankings can list every session in the corpus;
                // their full cardinality stays in `total_offending_*`.
                report.cache_health.truncate_offenders(top);
                println!("{}", serde_json::to_string_pretty(&report)?);
            } else if let Some(path) = html {
                let document = usage::render_html(&report, top);
                usage::write_html(&path, &document)?;
                println!("Wrote usage report to {}", path.display());
            } else {
                print!("{}", usage::render_terminal(&report, top));
            }
        }
        Some(Commands::Sources {
            json,
            exclude_agent,
        }) => {
            let excluded = exclude_agent
                .iter()
                .map(|agent| agent.parse::<model::Agent>())
                .collect::<Result<Vec<_>>>()?;
            let report = sources::collect(&connectors::all_connectors(), &excluded);
            if json {
                println!("{}", serde_json::to_string_pretty(&report)?);
            } else {
                sources::print_summary(&report);
            }
        }

        Some(Commands::Config {
            stale_cleanup,
            archive_mode,
            default_host,
            source_home,
            backing_root,
            remove_source_home,
            json,
        }) => {
            let source_home = parse_host_dirs(&source_home)?;
            let backing_root = parse_host_dirs(&backing_root)?;
            let mut storage = storage::Storage::new(&data_dir.join("sess.db"))?;
            if !source_home.is_empty() || !backing_root.is_empty() || !remove_source_home.is_empty()
            {
                let mut homes = storage.source_homes()?;
                for host in &remove_source_home {
                    if !homes.iter().any(|home| &home.host == host) {
                        anyhow::bail!("No source home is configured for host {host}");
                    }
                    homes.retain(|home| &home.host != host);
                }
                connectors::source_home::merge_source_homes(
                    &mut homes,
                    &source_home,
                    &backing_root,
                )?;
                storage.set_source_homes(&homes)?;
            }
            let outcome = storage.apply_config(&storage::sqlite::ConfigUpdate {
                archive_mode: archive_mode.map(|toggle| toggle == cli::Toggle::On),
                stale_cleanup: stale_cleanup.map(|toggle| toggle == cli::Toggle::On),
                default_host: default_host.as_deref(),
            })?;
            if outcome.stale_cleanup_forced_off {
                eprintln!("stale_cleanup turned off because archive_mode is on");
            }
            if let Some(host) = default_host.as_deref()
                && outcome.previous_host != host
            {
                eprintln!(
                    "default_host changed from {} to {host}; relabelled {} conversations",
                    outcome.previous_host, outcome.relabelled
                );
            }
            if outcome.relabelled > 0 && data_dir.join("tantivy").exists() {
                // Search documents store each conversation's host; rebuild
                // now so `--no-auto-index` searches see the new label.
                eprintln!("Rebuilding search index for the new host label...");
                Indexer::new(&data_dir, false)?.rebuild()?;
            }
            let stale = indexer::stale_cleanup_enabled(&storage)?;
            let archive = storage.archive_mode_enabled()?;
            let host = storage.default_host()?;
            let homes = storage.source_homes()?;
            let on_off = |enabled: bool| if enabled { "on" } else { "off" };
            if json {
                println!(
                    "{}",
                    serde_json::json!({
                        "data_dir": data_dir,
                        "stale_cleanup": on_off(stale),
                        "archive_mode": on_off(archive),
                        "default_host": host,
                        "source_homes": homes,
                    })
                );
            } else {
                println!("data_dir: {}", data_dir.display());
                println!("stale_cleanup: {}", on_off(stale));
                println!("archive_mode: {}", on_off(archive));
                println!("default_host: {host}");
                for home in &homes {
                    println!("source_home: {}={}", home.host, home.view_dir.display());
                    for root in &home.backing_roots {
                        println!("  backing_root: {}", root.display());
                    }
                }
            }
        }

        Some(Commands::Agents { json }) => {
            use connectors::Connector;

            let connectors = connectors::all_connectors();

            if json {
                let agents: Vec<AgentInfoOutput> = connectors
                    .iter()
                    .map(|c| AgentInfoOutput {
                        slug: c.agent().slug().to_string(),
                        name: c.agent().display_name().to_string(),
                        detected: c.detect(),
                    })
                    .collect();
                println!("{}", serde_json::to_string_pretty(&agents)?);
            } else {
                println!("Detected Agents");
                println!("===============");
                println!();
                for connector in connectors {
                    let detected = connector.detect();
                    let status = if detected { "✓" } else { "✗" };
                    println!(
                        "{} {} - {}",
                        status,
                        connector.agent().display_name(),
                        if detected { "detected" } else { "not detected" }
                    );
                }
            }
        }
        Some(Commands::View {
            path_or_id,
            host,
            source,
            json,
        }) => {
            if let Some(host) = host.as_deref() {
                model::validate_host(host)?;
            }
            let indexer = Indexer::new(&data_dir, false)?;
            let storage = indexer.storage();
            let requested = source.clone().or(path_or_id.clone()).unwrap_or_default();

            let conversation = match (source, path_or_id.as_deref().map(str::parse::<i64>)) {
                (None, Some(Ok(id))) => storage
                    .get_conversation(id)?
                    .filter(|conv| host.as_deref().is_none_or(|host| host == conv.host)),
                (Some(source), _) => {
                    let host = match host {
                        Some(host) => host,
                        None => storage.default_host()?,
                    };
                    // A source home's rows are keyed relative to its archive;
                    // accept the sender's original absolute path too.
                    let candidates = storage
                        .source_homes()?
                        .into_iter()
                        .find(|home| home.host == host)
                        .map(|home| home.source_candidates(&source))
                        .unwrap_or_else(|| vec![source]);
                    storage.get_conversation_by_host_and_source(&host, &candidates)?
                }
                (None, _) => {
                    let matches = storage.conversation_ids_by_source(
                        host.as_deref(),
                        std::slice::from_ref(&requested),
                    )?;
                    let mut hosts: Vec<_> = matches.iter().map(|(_, host)| host.as_str()).collect();
                    hosts.sort_unstable();
                    hosts.dedup();
                    if hosts.len() > 1 {
                        anyhow::bail!(
                            "{requested} is indexed on several hosts ({}); pass --host",
                            hosts.join(", ")
                        );
                    }
                    match matches.first() {
                        Some((id, _)) => storage.get_conversation(*id)?,
                        None => None,
                    }
                }
            };

            match conversation {
                Some(conv) => {
                    if json {
                        println!("{}", serde_json::to_string_pretty(&conv)?);
                    } else {
                        println!("Conversation");
                        println!("============");
                        println!();
                        println!("Agent: {}", conv.agent.display_name());
                        println!("Host: {}", conv.host);
                        if let Some(ref title) = conv.title {
                            println!("Title: {}", title);
                        }
                        if let Some(ref workspace) = conv.workspace {
                            println!("Workspace: {}", workspace.display());
                        }
                        println!("Source: {}", conv.source_path.display());
                        if let Some(started) = conv.started_at {
                            let date = chrono::DateTime::from_timestamp_millis(started)
                                .map(|dt| dt.to_rfc3339())
                                .unwrap_or_default();
                            println!("Started: {}", date);
                        }
                        println!();
                        println!("Messages ({}):", conv.messages.len());
                        for msg in &conv.messages {
                            let role_color = match msg.role {
                                model::Role::User => "cyan",
                                model::Role::Assistant => "green",
                                model::Role::Tool => "yellow",
                                model::Role::System => "gray",
                            };
                            println!("\n[{}] {:?}", role_color, msg.role);
                            println!("{}", msg.content);
                            if let Some(ref model) = msg.model {
                                println!("  (model: {})", model);
                            }
                        }
                    }
                }
                None => {
                    eprintln!("Conversation not found: {}", requested);
                    std::process::exit(1);
                }
            }
        }
    }

    Ok(())
}

fn parse_host_dirs(values: &[String]) -> Result<Vec<(String, PathBuf)>> {
    values
        .iter()
        .map(|value| connectors::source_home::parse_host_dir(value))
        .collect()
}

fn print_redaction_counts(counts: &redaction::RedactionCounts) {
    println!("Redactions by type:");
    if counts.by_type.is_empty() {
        println!("  none: 0");
    } else {
        for (kind, count) in &counts.by_type {
            println!("  {kind}: {count}");
        }
    }
}
