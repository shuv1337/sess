use std::path::PathBuf;
use std::sync::Arc;

use anyhow::{Context, Result};
use clap::Parser;

mod cli;
mod connectors;
mod indexer;
mod model;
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
    if indexer.needs_connector_rescan()? {
        eprintln!("Connector data model changed. Refreshing source records...");
        indexer.incremental_index()?;
        return Ok(());
    }
    if indexer.needs_tantivy_doc_upgrade()? {
        eprintln!("Search index document format changed. Rebuilding from local data (one-time)...");
        indexer.rebuild()?;
    }
    if flags.no_refresh {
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
            since,
            until,
            limit,
            offset,
            ranking,
            semantic,
            rrf_k,
            json,
        }) => {
            let mut indexer = Indexer::new(&data_dir, !flags.no_semantic && semantic)?;

            maybe_auto_refresh(&flags, &mut indexer)?;

            // Explicit --workspace overrides implicit project scope.
            let scope_roots = if workspace.is_none() {
                project_scope.as_ref().map(|s| s.roots.clone())
            } else {
                None
            };

            // Build search query
            let mut search_query = search::SearchQuery {
                text: query.clone(),
                agent_filter: agent.as_ref().and_then(|a| a.parse().ok()),
                workspace_filter: workspace,
                scope_roots: scope_roots.clone(),
                since: since.and_then(|s| cli::parse_date(&s).ok()),
                until: until.and_then(|u| cli::parse_until_date(&u).ok()),
                limit,
                offset,
                ranking: ranking.into(),
                rrf_k,
            };

            // Execute keyword search
            let mut keyword_results = search::query::execute(&search_query, indexer.tantivy())?;

            // Execute semantic search if enabled
            if semantic && indexer.semantic().is_some() {
                if let Some(semantic_idx) = indexer.semantic() {
                    // Get all embeddings from storage
                    let embeddings = indexer.storage().get_all_embeddings()?;

                    if !embeddings.is_empty() {
                        let mut semantic_results = semantic_idx.search(&query, &embeddings, 50)?;

                        // Semantic hits are unscoped conversation ids; drop
                        // out-of-scope ones before fusion so they cannot leak
                        // back into a project-scoped result set.
                        if let Some(ref roots) = scope_roots {
                            let allowed = indexer.storage().scoped_conversation_ids(roots)?;
                            semantic_results.retain(|(id, _)| allowed.contains(id));
                        }

                        // Merge using RRF
                        keyword_results.hits = search::query::rrf_fusion(
                            &keyword_results.hits,
                            &semantic_results,
                            rrf_k,
                            limit,
                        );
                    }
                }
            }

            if json {
                let output = SearchOutput::from_results(keyword_results, &query);
                println!("{}", serde_json::to_string_pretty(&output)?);
            } else {
                // Human-friendly output
                println!("Query: {}", query);
                if let Some(ref scope) = project_scope
                    && scope_roots.is_some()
                {
                    println!("Scope: {} (use -g/--all for everything)", scope.describe());
                }
                println!(
                    "Found {} results in {}ms",
                    keyword_results.total_hits, keyword_results.query_time_ms
                );
                println!();

                for (i, hit) in keyword_results.hits.iter().enumerate() {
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
                    println!("   {}", hit.source_path);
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
        }) => {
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
                if report.stale_cleanup_enabled {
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

            let stats = if rebuild {
                println!("Rebuilding index from SQLite...");
                indexer.rebuild()?
            } else if full {
                println!("Running full index...");
                indexer.full_index()?
            } else {
                println!("Running incremental index...");
                indexer.incremental_index()?
            };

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
        Some(Commands::Stats { json }) => {
            let _ = &flags;
            let indexer = Indexer::new(&data_dir, false)?;
            let stats = indexer
                .storage()
                .stats_scoped(project_scope.as_ref().map(|s| s.roots.as_slice()))?;

            if json {
                let mut output = StatsOutput::from_storage_stats(stats);
                output.scope = project_scope.as_ref().map(|s| s.describe());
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
            }
        }
        Some(Commands::Usage {
            agent,
            provider,
            model,
            variant,
            task,
            workspace,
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
                variants: variant,
                tasks: task,
                exclude_synthetic,
                estimate_list_costs,
                since,
                until,
                bucket: bucket.into(),
            };
            let dataset = indexer.storage().usage_dataset()?;
            let report = usage::build_report(&dataset, &filters);

            if json {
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
            json,
        }) => {
            let storage = storage::Storage::new(&data_dir.join("sess.db"))?;
            if let Some(value) = stale_cleanup {
                let value = match value {
                    cli::Toggle::On => "on",
                    cli::Toggle::Off => "off",
                };
                storage.set_meta(indexer::STALE_CLEANUP_KEY, value)?;
            }
            let enabled = indexer::stale_cleanup_enabled(&storage)?;
            if json {
                println!(
                    "{}",
                    serde_json::json!({
                        "data_dir": data_dir,
                        "stale_cleanup": if enabled { "on" } else { "off" },
                    })
                );
            } else {
                println!("data_dir: {}", data_dir.display());
                println!("stale_cleanup: {}", if enabled { "on" } else { "off" });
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
        Some(Commands::View { path_or_id, json }) => {
            let indexer = Indexer::new(&data_dir, false)?;

            // Try to parse as ID first
            let conversation = if let Ok(id) = path_or_id.parse::<i64>() {
                indexer.storage().get_conversation(id)?
            } else {
                // Try to find by source path
                let all = indexer.storage().get_all_conversations()?;
                let found = all.into_iter().find(|r| r.source_path == path_or_id);
                match found {
                    Some(row) => indexer.storage().get_conversation(row.id)?,
                    None => None,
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
                    eprintln!("Conversation not found: {}", path_or_id);
                    std::process::exit(1);
                }
            }
        }
    }

    Ok(())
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
