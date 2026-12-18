use std::path::PathBuf;
use std::time::Duration;

use chrono::TimeZone;
use clap::{Parser, Subcommand, ValueEnum};
use serde::Serialize;

use crate::search::RankingMode;
use crate::usage::UsageBucket;

/// Default freshness threshold for auto-refresh.
pub const DEFAULT_MAX_AGE: Duration = Duration::from_secs(15 * 60);

/// Parse `--max-age` values using humantime (e.g. "5m", "1h", "2h30m").
pub fn parse_max_age(s: &str) -> Result<Duration, String> {
    humantime::parse_duration(s).map_err(|e| format!("invalid duration '{}': {}", s, e))
}

/// Session search for coding agents
#[derive(Parser, Debug)]
#[command(name = "sess")]
#[command(about = "Search across your coding agent sessions")]
#[command(version)]
pub struct Cli {
    #[command(subcommand)]
    pub command: Option<Commands>,

    /// Ignore project scope and operate on all sessions.
    ///
    /// By default, running sess inside a git/jj repository scopes search,
    /// stats, usage, and the TUI to sessions whose workspace is in that
    /// repository (across all harnesses).
    #[arg(short = 'g', long = "all", visible_alias = "global", global = true)]
    pub all: bool,

    /// Skip auto-indexing on startup
    #[arg(long, global = true)]
    pub no_auto_index: bool,

    /// Data directory
    #[arg(long, global = true)]
    pub data_dir: Option<PathBuf>,

    /// Disable semantic search
    #[arg(long, global = true)]
    pub no_semantic: bool,

    /// Suppress age-based auto-refresh on `search`, `usage`, and TUI launch.
    ///
    /// Explicit `sess index` is unaffected. Implied by `--no-auto-index`.
    #[arg(long, global = true)]
    pub no_refresh: bool,

    /// Max acceptable index staleness before auto-refresh kicks in.
    ///
    /// Examples: `5m`, `1h`, `2h30m`. Default: 15m.
    #[arg(long, global = true, value_name = "DURATION", value_parser = parse_max_age)]
    pub max_age: Option<Duration>,
}

#[derive(Subcommand, Debug)]
pub enum Commands {
    /// Search for sessions
    Search {
        /// Search query
        query: String,

        /// Filter by agent
        #[arg(short, long, value_name = "AGENT")]
        agent: Option<String>,

        /// Filter by workspace
        #[arg(short, long, value_name = "PATH")]
        workspace: Option<String>,

        /// Only conversations from this host (applied before ranking and --limit)
        #[arg(long, value_name = "HOST")]
        host: Option<String>,

        /// Filter by start date (ISO date, "7d", "30d", "today")
        #[arg(long, value_name = "DATE")]
        since: Option<String>,

        /// Filter by end date
        #[arg(long, value_name = "DATE")]
        until: Option<String>,

        /// Number of results
        #[arg(short, long, default_value = "20")]
        limit: usize,

        /// Result offset for pagination
        #[arg(long, default_value = "0")]
        offset: usize,

        /// Keep linked s2code and provider hits separate
        #[arg(long)]
        no_group: bool,

        /// Ranking mode
        #[arg(short, long, value_enum, default_value = "recent")]
        ranking: RankingModeArg,

        /// Enable semantic search (hybrid mode)
        #[arg(long)]
        semantic: bool,

        /// RRF constant for hybrid ranking
        #[arg(long, default_value = "60")]
        rrf_k: u32,

        /// Output as JSON (total_hits counts ungrouped keyword matches)
        #[arg(long)]
        json: bool,
    },

    /// Run indexing
    Index {
        /// Full reindex from scratch
        #[arg(long, conflicts_with = "rebuild")]
        full: bool,

        /// Rebuild from SQLite (no rescan)
        #[arg(long, conflicts_with = "full")]
        rebuild: bool,

        /// Show what would change without writing to SQLite or Tantivy.
        #[arg(long, conflicts_with = "rebuild")]
        dry_run: bool,

        /// Index another host's archived home instead of this machine's
        /// (repeatable, saved in the data directory). DIR is the host's view
        /// directory, holding `home/`, optional `ext/<id>/`, and
        /// `.sess-meta/roots.json`.
        #[arg(long = "source-home", value_name = "HOST=DIR")]
        source_home: Vec<String>,

        /// A directory a source home's view may link into, e.g. the host's raw
        /// archive or SQLite replica (repeatable, saved). Reads that resolve
        /// anywhere else are refused.
        #[arg(long = "backing-root", value_name = "HOST=DIR")]
        backing_root: Vec<String>,

        /// Only index this configured source home
        #[arg(long, value_name = "HOST", conflicts_with = "rebuild")]
        host: Option<String>,

        /// Index only the files named in this `sess-receipt.v1` receipt log
        /// past the host's saved cursor; the cursor advances only after
        /// everything is committed
        #[arg(
            long,
            value_name = "RECEIPTS_JSONL",
            requires = "host",
            conflicts_with_all = ["full", "rebuild", "dry_run"]
        )]
        paths_from: Option<PathBuf>,
    },

    /// Redact secrets already stored in the index
    Redact {
        /// Rewrite SQLite and rebuild derived search data
        #[arg(long, required = true)]
        migrate: bool,

        /// Report matches by type without writing anything
        #[arg(long, requires = "migrate")]
        dry_run: bool,
    },

    /// Show index statistics
    Stats {
        /// Only count conversations from this host
        #[arg(long, value_name = "HOST")]
        host: Option<String>,

        /// Output as JSON
        #[arg(long)]
        json: bool,
    },

    /// Summarize provider, model, harness, token, and cost usage
    Usage {
        /// Filter by harness (repeat for multiple values)
        #[arg(short, long, visible_alias = "harness", value_name = "AGENT")]
        agent: Vec<String>,

        /// Filter by provider (repeat for multiple values)
        #[arg(short, long, value_name = "PROVIDER")]
        provider: Vec<String>,

        /// Filter by model (repeat for multiple values)
        #[arg(short, long, value_name = "MODEL")]
        model: Vec<String>,

        /// Filter by model variant / reasoning effort (repeatable)
        #[arg(long, value_name = "VARIANT")]
        variant: Vec<String>,

        /// Filter by source task such as approval or compression (repeatable)
        #[arg(long, value_name = "TASK")]
        task: Vec<String>,

        /// Filter by exact workspace path
        #[arg(short, long, value_name = "PATH")]
        workspace: Option<String>,

        /// Filter by host (repeat for multiple values)
        #[arg(long, value_name = "HOST")]
        host: Vec<String>,

        /// Exclude synthetic, test, and faux-provider transcript records
        #[arg(long, visible_alias = "organic")]
        exclude_synthetic: bool,

        /// Add a versioned public-list estimate for exact supported model routes
        #[arg(long)]
        estimate_list_costs: bool,

        /// Filter by start date (ISO date, "7d", "30d", "today")
        #[arg(long, value_name = "DATE")]
        since: Option<String>,

        /// Filter by end date
        #[arg(long, value_name = "DATE")]
        until: Option<String>,

        /// Timeline bucket size
        #[arg(long, value_enum, default_value = "auto")]
        bucket: UsageBucketArg,

        /// Top attributed rows per breakdown (Unknown stays visible). JSON keeps
        /// every breakdown and trend row complete; only the cache-offender
        /// rankings are bounded, with their full counts reported
        #[arg(long, default_value = "10")]
        top: usize,

        /// Output the renderer-independent report as JSON
        #[arg(long, conflicts_with = "html")]
        json: bool,

        /// Write a standalone HTML report
        #[arg(long, value_name = "PATH", conflicts_with = "json")]
        html: Option<PathBuf>,
    },

    /// List every transcript file and database sess would read, without
    /// parsing or touching the index (used to build archive transfer lists)
    Sources {
        /// Output as JSON
        #[arg(long)]
        json: bool,

        /// Leave out an agent (repeatable), e.g. `--exclude-agent hermes`
        #[arg(long = "exclude-agent", value_name = "AGENT")]
        exclude_agent: Vec<String>,
    },

    /// Show or change settings stored in the data directory
    Config {
        /// Delete indexed conversations whose source has disappeared
        /// (default: off, so the index keeps sessions harnesses have pruned)
        #[arg(long, value_enum, value_name = "on|off")]
        stale_cleanup: Option<Toggle>,

        /// Treat this data directory as an archive index: never delete rows
        /// because a source disappeared (turning it on turns stale cleanup off)
        #[arg(long, value_enum, value_name = "on|off")]
        archive_mode: Option<Toggle>,

        /// Host label stamped on sessions this data directory scans locally
        /// (default: local). Rows already labelled with the previous default
        /// host are relabelled.
        #[arg(long, value_name = "HOST")]
        default_host: Option<String>,

        /// Index another host's archived home instead of this machine's
        /// (repeatable). See `sess index --source-home`.
        #[arg(long = "source-home", value_name = "HOST=DIR")]
        source_home: Vec<String>,

        /// A directory a source home's view may link into (repeatable)
        #[arg(long = "backing-root", value_name = "HOST=DIR")]
        backing_root: Vec<String>,

        /// Stop indexing a source home; its indexed sessions are kept
        #[arg(long = "remove-source-home", value_name = "HOST")]
        remove_source_home: Vec<String>,

        /// Output as JSON
        #[arg(long)]
        json: bool,
    },

    /// List detected agents
    Agents {
        /// Output as JSON
        #[arg(long)]
        json: bool,
    },

    /// View a specific conversation
    View {
        /// Source path or conversation ID
        #[arg(required_unless_present = "source", conflicts_with = "source")]
        path_or_id: Option<String>,

        /// Only match a conversation from this host
        #[arg(long, value_name = "HOST")]
        host: Option<String>,

        /// Source key or source path to look up (on --host, or the default host)
        #[arg(long, value_name = "PATH")]
        source: Option<String>,

        /// Output as JSON
        #[arg(long)]
        json: bool,
    },
}

#[derive(Debug, Clone, Copy, ValueEnum)]
pub enum RankingModeArg {
    Recent,
    Balanced,
    Relevance,
    Newest,
    Oldest,
}

impl From<RankingModeArg> for RankingMode {
    fn from(arg: RankingModeArg) -> Self {
        match arg {
            RankingModeArg::Recent => RankingMode::RecentHeavy,
            RankingModeArg::Balanced => RankingMode::Balanced,
            RankingModeArg::Relevance => RankingMode::Relevance,
            RankingModeArg::Newest => RankingMode::Newest,
            RankingModeArg::Oldest => RankingMode::Oldest,
        }
    }
}

#[derive(Debug, Clone, Copy, ValueEnum)]
pub enum UsageBucketArg {
    Auto,
    Day,
    Week,
    Month,
}

impl From<UsageBucketArg> for UsageBucket {
    fn from(arg: UsageBucketArg) -> Self {
        match arg {
            UsageBucketArg::Auto => UsageBucket::Auto,
            UsageBucketArg::Day => UsageBucket::Day,
            UsageBucketArg::Week => UsageBucket::Week,
            UsageBucketArg::Month => UsageBucket::Month,
        }
    }
}

/// Parse a date string (ISO date, relative like "7d", or "today")
pub fn parse_date(s: &str) -> anyhow::Result<i64> {
    let now = chrono::Local::now();

    if s == "today" {
        return local_midnight(now.date_naive());
    }

    // Try relative format like "7d" or "30d"
    if let Some(days_str) = s.strip_suffix('d')
        && let Ok(days) = days_str.parse::<i64>()
    {
        if days < 0 {
            anyhow::bail!("Relative day count must be non-negative: {s}");
        }
        let duration = chrono::Duration::try_days(days)
            .ok_or_else(|| anyhow::anyhow!("Relative date is outside the supported range: {s}"))?;
        let then = now
            .checked_sub_signed(duration)
            .ok_or_else(|| anyhow::anyhow!("Relative date is outside the supported range: {s}"))?;
        return Ok(then.timestamp_millis());
    }

    // Try ISO date format
    if let Ok(date) = chrono::NaiveDate::parse_from_str(s, "%Y-%m-%d") {
        return local_midnight(date);
    }

    // Try full ISO datetime
    if let Ok(dt) = chrono::DateTime::parse_from_rfc3339(s) {
        return Ok(dt.timestamp_millis());
    }

    anyhow::bail!(
        "Invalid date format: {}. Use ISO date (2024-01-01), relative (7d), or 'today'",
        s
    )
}

/// Parse an inclusive upper date bound. Date-only values include the complete
/// named local calendar day; relative and RFC 3339 values remain exact times.
pub fn parse_until_date(s: &str) -> anyhow::Result<i64> {
    let date = if s == "today" {
        Some(chrono::Local::now().date_naive())
    } else {
        chrono::NaiveDate::parse_from_str(s, "%Y-%m-%d").ok()
    };
    if let Some(date) = date {
        let next_day = date
            .succ_opt()
            .ok_or_else(|| anyhow::anyhow!("Date is outside the supported range: {s}"))?;
        return Ok(local_midnight(next_day)?.saturating_sub(1));
    }
    parse_date(s)
}

fn local_midnight(date: chrono::NaiveDate) -> anyhow::Result<i64> {
    let local = date
        .and_hms_opt(0, 0, 0)
        .and_then(|datetime| chrono::Local.from_local_datetime(&datetime).earliest())
        .ok_or_else(|| anyhow::anyhow!("Could not resolve local midnight for {date}"))?;
    Ok(local.timestamp_millis())
}

#[derive(Serialize)]
pub struct SearchOutput {
    pub query: String,
    /// Ungrouped Tantivy match count, regardless of the number of displayed hits.
    pub total_hits: usize,
    pub query_time_ms: u64,
    pub hits: Vec<SearchHitOutput>,
}

#[derive(Serialize)]
pub struct SearchHitOutput {
    pub id: i64,
    pub agent: String,
    pub host: String,
    pub title: String,
    pub workspace: Option<String>,
    pub source_path: String,
    pub preview: String,
    pub created_at: String,
    pub score: f32,
    pub snippet: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub matched_agent: Option<&'static str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub matched_external_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub s2code_thread_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub s2code_conversation_id: Option<i64>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub provider_links: Vec<ProviderLinkOutput>,
}

#[derive(Serialize)]
pub struct ProviderLinkOutput {
    pub agent: &'static str,
    pub external_id: String,
}

#[derive(Serialize)]
pub struct StatsOutput {
    /// Project scope description when stats are directory-scoped; absent for
    /// the global view.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub scope: Option<String>,
    /// Host filter when stats are host-scoped; absent for every host.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub host: Option<String>,
    pub agents: std::collections::HashMap<String, AgentStatsOutput>,
    pub hosts: std::collections::HashMap<String, AgentStatsOutput>,
    pub total_conversations: usize,
    pub total_messages: usize,
    pub index_size_bytes: u64,
    pub last_indexed_at: Option<String>,
    pub redaction: RedactionStatusOutput,
}

#[derive(Serialize)]
pub struct RedactionStatusOutput {
    pub current: bool,
    pub version: u32,
    pub fingerprint: String,
    pub completed_at: Option<String>,
}

#[derive(Serialize)]
pub struct AgentStatsOutput {
    pub conversations: usize,
    pub messages: usize,
}

#[derive(Serialize)]
pub struct AgentInfoOutput {
    pub slug: String,
    pub name: String,
    pub detected: bool,
}

impl SearchOutput {
    pub fn from_results(results: crate::search::SearchResults, query: &str) -> Self {
        Self {
            query: query.to_string(),
            total_hits: results.total_hits,
            query_time_ms: results.query_time_ms,
            hits: results
                .hits
                .into_iter()
                .map(|h| {
                    let matched_agent = h.matched_provider().map(|(agent, _)| agent.slug());
                    let linked = h.linked_thread;
                    let s2code_conversation_id =
                        linked.as_ref().map(|thread| thread.conversation_id);
                    let (s2code_thread_id, matched_external_id, provider_links) = linked
                        .map(|thread| {
                            let links = thread
                                .provider_links
                                .into_iter()
                                .map(|link| ProviderLinkOutput {
                                    agent: link.agent.slug(),
                                    external_id: link.external_id,
                                })
                                .collect();
                            (thread.thread_id, thread.matched_external_id, links)
                        })
                        .unwrap_or_default();
                    SearchHitOutput {
                        id: h.conversation_id,
                        agent: h.agent.slug().to_string(),
                        host: h.host,
                        title: h.title.unwrap_or_else(|| "Untitled".to_string()),
                        workspace: h.workspace,
                        source_path: h.source_path,
                        preview: h.preview,
                        created_at: h
                            .created_at
                            .map(|ts| {
                                chrono::DateTime::from_timestamp_millis(ts)
                                    .map(|dt| dt.to_rfc3339())
                                    .unwrap_or_default()
                            })
                            .unwrap_or_default(),
                        score: h.score,
                        snippet: h.snippet,
                        matched_agent,
                        matched_external_id,
                        s2code_thread_id,
                        s2code_conversation_id,
                        provider_links,
                    }
                })
                .collect(),
        }
    }
}

impl StatsOutput {
    pub fn from_storage_stats(stats: crate::storage::StorageStats) -> Self {
        use std::collections::HashMap;

        let agents: HashMap<String, AgentStatsOutput> = stats
            .by_agent
            .into_iter()
            .map(|(agent, s)| {
                (
                    agent.slug().to_string(),
                    AgentStatsOutput {
                        conversations: s.conversations,
                        messages: s.messages,
                    },
                )
            })
            .collect();
        let hosts = stats
            .by_host
            .into_iter()
            .map(|(host, s)| {
                (
                    host,
                    AgentStatsOutput {
                        conversations: s.conversations,
                        messages: s.messages,
                    },
                )
            })
            .collect();

        Self {
            scope: None,
            host: None,
            agents,
            hosts,
            total_conversations: stats.total_conversations,
            total_messages: stats.total_messages,
            index_size_bytes: stats.db_size_bytes,
            last_indexed_at: stats.last_indexed_at.map(|ts| {
                chrono::DateTime::from_timestamp_millis(ts)
                    .map(|dt| dt.to_rfc3339())
                    .unwrap_or_default()
            }),
            redaction: RedactionStatusOutput {
                current: false,
                version: crate::redaction::REDACTOR_VERSION,
                fingerprint: String::new(),
                completed_at: None,
            },
        }
    }
}

/// An on/off setting value.
#[derive(Debug, Clone, Copy, PartialEq, Eq, clap::ValueEnum)]
pub enum Toggle {
    On,
    Off,
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::Parser;

    #[test]
    fn max_age_parses_valid_durations() {
        assert_eq!(parse_max_age("5m"), Ok(Duration::from_secs(300)));
        assert_eq!(parse_max_age("1h"), Ok(Duration::from_secs(3600)));
        assert_eq!(parse_max_age("2h30m"), Ok(Duration::from_secs(9000)));
        assert_eq!(parse_max_age("0s"), Ok(Duration::ZERO));
    }

    #[test]
    fn max_age_rejects_garbage() {
        assert!(parse_max_age("forever").is_err());
        assert!(parse_max_age("").is_err());
        assert!(parse_max_age("5banana").is_err());
    }

    #[test]
    fn cli_parses_no_refresh_and_max_age() {
        let cli = Cli::try_parse_from(["sess", "--no-refresh", "--max-age", "1h", "stats"])
            .expect("parse");
        assert!(cli.no_refresh);
        assert_eq!(cli.max_age, Some(Duration::from_secs(3600)));
        assert!(!cli.no_auto_index);
    }

    #[test]
    fn cli_parses_no_auto_index_alone() {
        let cli = Cli::try_parse_from(["sess", "--no-auto-index", "stats"]).expect("parse");
        assert!(cli.no_auto_index);
        assert!(!cli.no_refresh);
        assert_eq!(cli.max_age, None);
    }

    #[test]
    fn cli_parses_index_dry_run() {
        let cli = Cli::try_parse_from(["sess", "index", "--dry-run"]).expect("parse");
        match cli.command {
            Some(Commands::Index {
                dry_run,
                full,
                rebuild,
                ..
            }) => {
                assert!(dry_run);
                assert!(!full);
                assert!(!rebuild);
            }
            _ => panic!("expected Index"),
        }
    }

    #[test]
    fn cli_parses_full_index_dry_run() {
        let cli = Cli::try_parse_from(["sess", "index", "--full", "--dry-run"]).expect("parse");
        match cli.command {
            Some(Commands::Index {
                dry_run,
                full,
                rebuild,
                ..
            }) => {
                assert!(dry_run);
                assert!(full);
                assert!(!rebuild);
            }
            _ => panic!("expected Index"),
        }
    }

    #[test]
    fn cli_parses_receipt_indexing_and_requires_a_host() {
        let cli = Cli::try_parse_from([
            "sess",
            "index",
            "--source-home",
            "shuvdev=/view/shuvdev",
            "--host",
            "shuvdev",
            "--paths-from",
            "/receipts/shuvdev.jsonl",
        ])
        .expect("parse");
        match cli.command {
            Some(Commands::Index {
                source_home,
                host,
                paths_from,
                ..
            }) => {
                assert_eq!(source_home, ["shuvdev=/view/shuvdev"]);
                assert_eq!(host.as_deref(), Some("shuvdev"));
                assert_eq!(paths_from, Some(PathBuf::from("/receipts/shuvdev.jsonl")));
            }
            _ => panic!("expected Index"),
        }
        assert!(Cli::try_parse_from(["sess", "index", "--paths-from", "r.jsonl"]).is_err());
        assert!(
            Cli::try_parse_from([
                "sess",
                "index",
                "--full",
                "--host",
                "h",
                "--paths-from",
                "r.jsonl"
            ])
            .is_err()
        );
    }

    #[test]
    fn cli_rejects_rebuild_dry_run() {
        assert!(Cli::try_parse_from(["sess", "index", "--rebuild", "--dry-run"]).is_err());
    }

    #[test]
    fn cli_rejects_full_rebuild() {
        assert!(Cli::try_parse_from(["sess", "index", "--full", "--rebuild"]).is_err());
    }

    #[test]
    fn cli_requires_explicit_redaction_migration() {
        assert!(Cli::try_parse_from(["sess", "redact"]).is_err());
        let cli = Cli::try_parse_from(["sess", "redact", "--migrate", "--dry-run"]).expect("parse");
        assert!(matches!(
            cli.command,
            Some(Commands::Redact {
                migrate: true,
                dry_run: true
            })
        ));
    }

    #[test]
    fn date_only_bounds_use_local_midnight_and_include_the_until_day() {
        let start = parse_date("2026-07-16").unwrap();
        let until = parse_until_date("2026-07-16").unwrap();
        let local_start = chrono::DateTime::<chrono::Utc>::from_timestamp_millis(start)
            .unwrap()
            .with_timezone(&chrono::Local);
        let local_after_until = chrono::DateTime::<chrono::Utc>::from_timestamp_millis(until + 1)
            .unwrap()
            .with_timezone(&chrono::Local);

        assert_eq!(local_start.date_naive().to_string(), "2026-07-16");
        assert_eq!(local_start.time(), chrono::NaiveTime::MIN);
        assert_eq!(local_after_until.date_naive().to_string(), "2026-07-17");
        assert_eq!(local_after_until.time(), chrono::NaiveTime::MIN);
    }

    #[test]
    fn relative_dates_reject_negative_and_out_of_range_values() {
        assert!(parse_date("-1d").is_err());
        assert!(parse_date("9223372036854775807d").is_err());
    }
}
