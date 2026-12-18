//! Prompt-cache efficiency and cache-miss attribution.
//!
//! Rates are always derived from summed token components, never averaged
//! across events. The prompt denominator is `input + cache_read +
//! cache_write`; output and reasoning never enter it. Cache writes count as
//! misses because the provider had to process those prompt tokens uncached.
//!
//! Mid-session attribution walks each physical transcript record
//! (`agent`, `conversation_id`) in turn order. The first eligible invocation
//! is a cold start; every later one is compared with its predecessor to
//! detect cache breaks (large writes or a collapse in cache reads), model and
//! provider switches, and the idle gap since the previous turn.

use std::borrow::Cow;
use std::collections::{BTreeMap, HashMap};
use std::fmt::Write as _;

use serde::{Deserialize, Serialize};

use super::{
    DeduplicatedEvent, TokenCounts, UNKNOWN_KEY, UNKNOWN_LABEL, UsageBucket, UsageEventRow,
    UsageReport, UsageTrendPoint, bucket_start, dimension_key, escape_html, format_compact,
    format_count, sanitize_terminal, truncate_chars,
};
use crate::model::{Agent, UsageGrain};

/// A turn writing at least this many cache tokens rebuilt its prompt cache.
pub const WRITE_SPIKE_TOKENS: u64 = 50_000;
/// Read drops are only meaningful after a substantial cached prefix.
pub const MIN_PREVIOUS_READ_TOKENS: u64 = 50_000;
/// A turn retaining at most this share of the previous cache read lost it.
pub const MAX_RETAINED_READ_PCT: u64 = 20;

const IDLE_UNDER_5M_MS: i64 = 5 * 60 * 1000;
const IDLE_1H_MS: i64 = 60 * 60 * 1000;
const TERMINAL_TREND_ROWS: usize = 14;
const OFFENDER_LABEL_CHARS: usize = 160;

/// Prompt-cache rates for one aggregate.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct CacheMetrics {
    /// `input + cache_read + cache_write`.
    pub prompt_tokens: u64,
    pub cache_read_tokens: u64,
    pub cache_write_tokens: u64,
    /// Fresh input that neither read nor wrote the cache.
    pub uncached_input_tokens: u64,
    /// `uncached_input + cache_write`.
    pub cache_miss_tokens: u64,
    /// `None` when there are no prompt tokens.
    pub cache_hit_pct: Option<f64>,
    pub cache_write_pct: Option<f64>,
    pub cache_miss_pct: Option<f64>,
}

impl CacheMetrics {
    pub fn from_tokens(tokens: &TokenCounts) -> Self {
        let mut accumulator = CacheTokens::default();
        accumulator.add(tokens);
        accumulator.finish()
    }
}

#[derive(Debug, Clone, Copy, Default)]
struct CacheTokens {
    input: u64,
    cache_read: u64,
    cache_write: u64,
}

impl CacheTokens {
    fn add(&mut self, tokens: &TokenCounts) {
        self.input = self.input.saturating_add(tokens.input);
        self.cache_read = self.cache_read.saturating_add(tokens.cache_read);
        self.cache_write = self.cache_write.saturating_add(tokens.cache_write);
    }

    fn merge(&mut self, other: &Self) {
        self.input = self.input.saturating_add(other.input);
        self.cache_read = self.cache_read.saturating_add(other.cache_read);
        self.cache_write = self.cache_write.saturating_add(other.cache_write);
    }

    fn finish(self) -> CacheMetrics {
        let prompt = prompt_tokens(&TokenCounts {
            input: self.input,
            cache_read: self.cache_read,
            cache_write: self.cache_write,
            ..TokenCounts::default()
        });
        let miss = self.input.saturating_add(self.cache_write);
        let share = |part: u64| (prompt > 0).then(|| 100.0 * part as f64 / prompt as f64);
        CacheMetrics {
            prompt_tokens: prompt,
            cache_read_tokens: self.cache_read,
            cache_write_tokens: self.cache_write,
            uncached_input_tokens: self.input,
            cache_miss_tokens: miss,
            cache_hit_pct: share(self.cache_read),
            cache_write_pct: share(self.cache_write),
            cache_miss_pct: share(miss),
        }
    }
}

fn prompt_tokens(tokens: &TokenCounts) -> u64 {
    tokens
        .input
        .saturating_add(tokens.cache_read)
        .saturating_add(tokens.cache_write)
}

fn miss_tokens(tokens: &TokenCounts) -> u64 {
    tokens.input.saturating_add(tokens.cache_write)
}

/// Where cache-miss tokens came from across invocation transitions.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct CacheAttribution {
    /// First eligible invocation of a transcript record (cold start).
    pub initial_turns: u64,
    pub initial_miss_tokens: u64,
    pub mid_session_turns: u64,
    pub mid_session_miss_tokens: u64,
    /// Mid-session turns with a write spike and/or a read drop, counted once.
    pub cache_breaks: u64,
    pub break_miss_tokens: u64,
    pub write_spikes: u64,
    pub read_drops: u64,
    pub model_switches: u64,
    pub provider_switches: u64,
    /// Cache breaks that coincide with a model or provider switch.
    pub switch_breaks: u64,
    /// `cache_breaks / mid_session_turns`, `None` without mid-session turns.
    pub break_pct: Option<f64>,
}

impl CacheAttribution {
    fn add(&mut self, turn: &Turn) {
        let Some(transition) = turn.transition.as_ref() else {
            self.initial_turns += 1;
            self.initial_miss_tokens = self.initial_miss_tokens.saturating_add(turn.miss_tokens);
            return;
        };
        self.mid_session_turns += 1;
        self.mid_session_miss_tokens = self
            .mid_session_miss_tokens
            .saturating_add(turn.miss_tokens);
        self.write_spikes += u64::from(transition.write_spike);
        self.read_drops += u64::from(transition.read_drop);
        self.model_switches += u64::from(transition.model_switch);
        self.provider_switches += u64::from(transition.provider_switch);
        if transition.cache_break() {
            self.cache_breaks += 1;
            self.break_miss_tokens = self.break_miss_tokens.saturating_add(turn.miss_tokens);
            if transition.model_switch || transition.provider_switch {
                self.switch_breaks += 1;
            }
        }
    }

    fn merge(&mut self, other: &Self) {
        self.initial_turns += other.initial_turns;
        self.initial_miss_tokens = self
            .initial_miss_tokens
            .saturating_add(other.initial_miss_tokens);
        self.mid_session_turns += other.mid_session_turns;
        self.mid_session_miss_tokens = self
            .mid_session_miss_tokens
            .saturating_add(other.mid_session_miss_tokens);
        self.cache_breaks += other.cache_breaks;
        self.break_miss_tokens = self
            .break_miss_tokens
            .saturating_add(other.break_miss_tokens);
        self.write_spikes += other.write_spikes;
        self.read_drops += other.read_drops;
        self.model_switches += other.model_switches;
        self.provider_switches += other.provider_switches;
        self.switch_breaks += other.switch_breaks;
    }

    fn finish(mut self) -> Self {
        self.break_pct = (self.mid_session_turns > 0)
            .then(|| 100.0 * self.cache_breaks as f64 / self.mid_session_turns as f64);
        self
    }
}

/// Time since the previous eligible invocation of the same transcript record.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum IdleGapBucket {
    #[serde(rename = "under_5m")]
    Under5m,
    #[serde(rename = "5m_to_1h")]
    From5mTo1h,
    #[serde(rename = "over_1h")]
    Over1h,
    #[serde(rename = "unknown")]
    Unknown,
}

impl IdleGapBucket {
    pub const ALL: [Self; 4] = [Self::Under5m, Self::From5mTo1h, Self::Over1h, Self::Unknown];

    pub fn classify(gap_ms: Option<i64>) -> Self {
        match gap_ms {
            Some(gap) if gap < 0 => Self::Unknown,
            Some(gap) if gap < IDLE_UNDER_5M_MS => Self::Under5m,
            Some(gap) if gap <= IDLE_1H_MS => Self::From5mTo1h,
            Some(_) => Self::Over1h,
            None => Self::Unknown,
        }
    }

    pub fn label(self) -> &'static str {
        match self {
            Self::Under5m => "<5m",
            Self::From5mTo1h => "5m–1h",
            Self::Over1h => ">1h",
            Self::Unknown => "Unknown",
        }
    }

    fn index(self) -> usize {
        match self {
            Self::Under5m => 0,
            Self::From5mTo1h => 1,
            Self::Over1h => 2,
            Self::Unknown => 3,
        }
    }
}

/// Mid-session turns grouped by idle gap.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CacheGapStats {
    pub bucket: IdleGapBucket,
    pub metrics: CacheMetrics,
    pub attribution: CacheAttribution,
}

/// Cache rates and attribution for one `UsageReport.trend` bucket.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CacheTrendPoint {
    pub bucket_start: i64,
    pub label: String,
    pub metrics: CacheMetrics,
    pub attribution: CacheAttribution,
    pub by_idle_gap: Vec<CacheGapStats>,
}

/// One session, workspace, or model ranked by mid-session miss tokens.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CacheOffender {
    pub key: String,
    pub label: String,
    pub agent: Option<String>,
    pub logical_session_id: Option<String>,
    /// Representative transcript record (highest mid-session miss tokens).
    pub conversation_id: Option<i64>,
    pub workspace: Option<String>,
    pub metrics: CacheMetrics,
    pub attribution: CacheAttribution,
}

/// Constants used for break detection, published for consumers.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CacheThresholds {
    pub write_spike_tokens: u64,
    pub min_previous_read_tokens: u64,
    pub max_retained_read_pct: u64,
}

impl Default for CacheThresholds {
    fn default() -> Self {
        Self {
            write_spike_tokens: WRITE_SPIKE_TOKENS,
            min_previous_read_tokens: MIN_PREVIOUS_READ_TOKENS,
            max_retained_read_pct: MAX_RETAINED_READ_PCT,
        }
    }
}

/// Prompt-cache health for the selected usage.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct CacheHealthReport {
    /// Rates over every selected usage row, matching `UsageReport.totals`.
    pub overall: CacheMetrics,
    /// Transition attribution over eligible single-invocation turns.
    pub attribution: CacheAttribution,
    pub eligible_turns: u64,
    /// Selected rows with prompt tokens that are aggregates or multi-call.
    pub excluded_non_turn_events: u64,
    pub excluded_non_turn_prompt_tokens: u64,
    /// Prompt tokens in `overall` that no trend bucket received.
    pub unallocated_prompt_tokens: u64,
    pub thresholds: CacheThresholds,
    /// Mid-session turns by idle gap: `under_5m`, `5m_to_1h`, `over_1h`,
    /// `unknown`, always in that order.
    pub by_idle_gap: Vec<CacheGapStats>,
    /// Aligned with `UsageReport.trend` buckets and labels.
    pub trend: Vec<CacheTrendPoint>,
    pub top_sessions: Vec<CacheOffender>,
    pub top_workspaces: Vec<CacheOffender>,
    pub top_models: Vec<CacheOffender>,
    /// Ranked offender counts before any `--top` truncation.
    pub total_offending_sessions: u64,
    pub total_offending_workspaces: u64,
    pub total_offending_models: u64,
}

impl CacheHealthReport {
    /// Keep the top `top` offenders of each ranking plus a cut-off Unknown
    /// group, matching the terminal and HTML views. Totals are unchanged.
    pub fn truncate_offenders(&mut self, top: usize) {
        for rows in [
            &mut self.top_sessions,
            &mut self.top_workspaces,
            &mut self.top_models,
        ] {
            let unknown = rows
                .iter()
                .skip(top)
                .position(|row| row.key == UNKNOWN_KEY)
                .map(|index| index + top);
            if let Some(index) = unknown {
                rows.swap(top, index);
                rows.truncate(top + 1);
            } else {
                rows.truncate(top);
            }
        }
    }
}

impl Default for CacheHealthReport {
    fn default() -> Self {
        Self {
            overall: CacheMetrics::default(),
            attribution: CacheAttribution::default(),
            eligible_turns: 0,
            excluded_non_turn_events: 0,
            excluded_non_turn_prompt_tokens: 0,
            unallocated_prompt_tokens: 0,
            thresholds: CacheThresholds::default(),
            by_idle_gap: GapAccumulator::default().finish(),
            trend: Vec::new(),
            top_sessions: Vec::new(),
            top_workspaces: Vec::new(),
            top_models: Vec::new(),
            total_offending_sessions: 0,
            total_offending_workspaces: 0,
            total_offending_models: 0,
        }
    }
}

/// Lightweight conversation identity used for offender labels.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ConversationLabel {
    pub title: Option<String>,
    pub external_id: Option<String>,
}

/// One invocation is a turn when it is exactly one provider call with a
/// prompt. Aggregates and multi-call rows cannot be ordered against turns.
pub(super) fn is_eligible_turn(event: &UsageEventRow) -> bool {
    event.usage_grain == UsageGrain::Event
        && event.api_calls == 1
        && prompt_tokens(&event.tokens) > 0
}

#[derive(Debug, Clone, Copy, Default)]
struct Transition {
    gap: Option<IdleGapBucket>,
    write_spike: bool,
    read_drop: bool,
    model_switch: bool,
    provider_switch: bool,
}

impl Transition {
    fn cache_break(&self) -> bool {
        self.write_spike || self.read_drop
    }
}

#[derive(Debug, Clone, Copy)]
struct Turn {
    miss_tokens: u64,
    /// `None` for a cold start.
    transition: Option<Transition>,
}

fn transition(before: &UsageEventRow, after: &UsageEventRow) -> Transition {
    let gap = before
        .timestamp
        .zip(after.timestamp)
        .map(|(start, end)| end.saturating_sub(start));
    let write_spike = after.tokens.cache_write >= WRITE_SPIKE_TOKENS;
    let read_drop = before.tokens.cache_read >= MIN_PREVIOUS_READ_TOKENS
        && after.tokens.cache_read.saturating_mul(100)
            <= before
                .tokens
                .cache_read
                .saturating_mul(MAX_RETAINED_READ_PCT);
    Transition {
        gap: Some(IdleGapBucket::classify(gap)),
        write_spike,
        read_drop,
        model_switch: switched(before.model.as_deref(), after.model.as_deref()),
        provider_switch: provider_switched(before, after),
    }
}

fn trimmed(value: Option<&str>) -> Option<&str> {
    value.map(str::trim).filter(|value| !value.is_empty())
}

/// Both sides known and different, ignoring ASCII case and padding.
fn switched(before: Option<&str>, after: Option<&str>) -> bool {
    matches!(
        (trimmed(before), trimmed(after)),
        (Some(before), Some(after)) if !before.eq_ignore_ascii_case(after)
    )
}

/// Canonical families decide when both are known; raw provider IDs only
/// when neither family is.
fn provider_switched(before: &UsageEventRow, after: &UsageEventRow) -> bool {
    match (
        trimmed(before.provider_family.as_deref()),
        trimmed(after.provider_family.as_deref()),
    ) {
        (Some(before), Some(after)) => !before.eq_ignore_ascii_case(after),
        (None, None) => switched(before.provider.as_deref(), after.provider.as_deref()),
        _ => false,
    }
}

#[derive(Debug, Default)]
struct GapAccumulator {
    tokens: [CacheTokens; 4],
    attribution: [CacheAttribution; 4],
}

impl GapAccumulator {
    fn add(&mut self, bucket: IdleGapBucket, tokens: &TokenCounts, turn: &Turn) {
        self.tokens[bucket.index()].add(tokens);
        self.attribution[bucket.index()].add(turn);
    }

    fn finish(self) -> Vec<CacheGapStats> {
        IdleGapBucket::ALL
            .into_iter()
            .zip(self.tokens)
            .zip(self.attribution)
            .map(|((bucket, tokens), attribution)| CacheGapStats {
                bucket,
                metrics: tokens.finish(),
                attribution: attribution.finish(),
            })
            .collect()
    }
}

#[derive(Debug, Default)]
struct TrendAccumulator {
    attribution: CacheAttribution,
    gaps: GapAccumulator,
}

/// Tokens and attribution of one transcript record. Workspace and logical
/// session are record-level dimensions, so offender groups merge records.
#[derive(Debug)]
struct RecordAccumulator<'a> {
    row: &'a UsageEventRow,
    tokens: CacheTokens,
    attribution: CacheAttribution,
}

#[derive(Debug, Default)]
struct GroupAccumulator {
    tokens: CacheTokens,
    attribution: CacheAttribution,
}

#[derive(Debug, Default)]
struct SessionAccumulator<'a> {
    group: GroupAccumulator,
    /// `(mid-session miss tokens, record)` of the costliest record.
    representative: Option<(u64, &'a UsageEventRow)>,
}

type SessionKey<'a> = (Agent, Cow<'a, str>);

fn session_key(event: &UsageEventRow) -> SessionKey<'_> {
    (
        event.agent,
        match trimmed(event.logical_session_id.as_deref()) {
            Some(logical) => Cow::Borrowed(logical),
            None => Cow::Owned(format!("record:{}", event.conversation_id)),
        },
    )
}

fn workspace_key(event: &UsageEventRow) -> Option<&str> {
    event
        .workspace
        .as_deref()
        .filter(|workspace| !workspace.trim().is_empty())
}

/// One eligible row of a physical transcript record's turn sequence.
#[derive(Debug, Clone, Copy)]
struct SequenceTurn<'a> {
    row: &'a UsageEventRow,
    /// `Some(logical start)` when this row is the report's deduplicated
    /// winner and passes every filter; otherwise it is context only.
    selected: Option<Option<i64>>,
}

/// Collapse copies of one invocation inside a single record, keeping the
/// contributing copy, else the richest.
fn deduplicate_within_record(sequence: &mut Vec<SequenceTurn<'_>>) {
    if sequence
        .iter()
        .all(|turn| trimmed(turn.row.source_event_id.as_deref()).is_none())
    {
        return;
    }
    let mut keep: HashMap<&str, usize> = HashMap::new();
    for (index, turn) in sequence.iter().enumerate() {
        let Some(identity) = trimmed(turn.row.source_event_id.as_deref()) else {
            continue;
        };
        let kept = keep.entry(identity).or_insert(index);
        let current = &sequence[*kept];
        if (turn.selected.is_some(), super::event_preference(turn.row))
            > (
                current.selected.is_some(),
                super::event_preference(current.row),
            )
        {
            *kept = index;
        }
    }
    let mut index = 0;
    sequence.retain(|turn| {
        let position = index;
        index += 1;
        trimmed(turn.row.source_event_id.as_deref())
            .is_none_or(|identity| keep.get(identity) == Some(&position))
    });
}

pub(super) struct CacheInputs<'a, 'b> {
    /// Every indexed usage row; turn sequences are rebuilt from them.
    pub events: &'a [UsageEventRow],
    pub filters: &'b super::UsageFilters,
    /// Deduplicated events contributing to the report.
    pub selected: &'b [DeduplicatedEvent<'a>],
    pub bucket: UsageBucket,
    pub trend: &'b [UsageTrendPoint],
    pub totals: &'b TokenCounts,
    pub labels: &'b HashMap<i64, ConversationLabel>,
}

pub(super) fn build_cache_health<'a>(inputs: CacheInputs<'a, '_>) -> CacheHealthReport {
    let selected_rows: HashMap<*const UsageEventRow, Option<i64>> = inputs
        .selected
        .iter()
        .filter(|event| is_eligible_turn(event.payload))
        .map(|event| (std::ptr::from_ref(event.payload), event.logical_start))
        .collect();

    // Sequences are physical records, rebuilt before cross-record
    // deduplication: a copy of an invocation that another record won still
    // precedes the next turn of its own record. Child agents can share a
    // parent's logical session while keeping an independent prompt cache.
    // Provider, model, variant, task, and time filters do not apply here, so
    // a selected turn keeps the invocation that actually preceded it.
    let mut sequences: HashMap<(Agent, i64), Vec<SequenceTurn<'a>>> = HashMap::new();
    for row in inputs
        .events
        .iter()
        .filter(|row| is_eligible_turn(row) && super::event_matches_context(row, inputs.filters))
    {
        sequences
            .entry((row.agent, row.conversation_id))
            .or_default()
            .push(SequenceTurn {
                row,
                selected: selected_rows.get(&std::ptr::from_ref(row)).copied(),
            });
    }

    let mut excluded_non_turn_events = 0_u64;
    let mut excluded_non_turn_prompt_tokens = 0_u64;
    let mut records: HashMap<i64, RecordAccumulator<'a>> = HashMap::new();
    let mut models: HashMap<Option<&'a str>, GroupAccumulator> = HashMap::new();
    for event in inputs.selected {
        let payload = event.payload;
        let prompt = prompt_tokens(&payload.tokens);
        if prompt > 0 && !is_eligible_turn(payload) {
            excluded_non_turn_events += 1;
            excluded_non_turn_prompt_tokens =
                excluded_non_turn_prompt_tokens.saturating_add(prompt);
        }
        records
            .entry(payload.conversation_id)
            .or_insert_with(|| RecordAccumulator {
                row: payload,
                tokens: CacheTokens::default(),
                attribution: CacheAttribution::default(),
            })
            .tokens
            .add(&payload.tokens);
        models
            .entry(trimmed(payload.model.as_deref()))
            .or_default()
            .tokens
            .add(&payload.tokens);
    }

    let mut attribution = CacheAttribution::default();
    let mut gaps = GapAccumulator::default();
    let mut trend: BTreeMap<i64, TrendAccumulator> = BTreeMap::new();
    let mut eligible_turns = 0_u64;
    for sequence in sequences.values_mut() {
        deduplicate_within_record(sequence);
        if sequence.iter().all(|turn| turn.row.timestamp.is_some()) {
            sequence.sort_by_key(|turn| (turn.row.timestamp, turn.row.idx));
        } else {
            sequence.sort_by_key(|turn| turn.row.idx);
        }
        let mut previous: Option<&UsageEventRow> = None;
        for current in sequence.iter() {
            let row = current.row;
            if let Some(logical_start) = current.selected {
                let turn = Turn {
                    miss_tokens: miss_tokens(&row.tokens),
                    transition: previous.map(|previous| transition(previous, row)),
                };
                eligible_turns += 1;
                attribution.add(&turn);
                let gap = turn.transition.and_then(|transition| transition.gap);
                if let Some(gap) = gap {
                    gaps.add(gap, &row.tokens, &turn);
                }
                // Same bucket as this invocation's tokens in `UsageReport.trend`.
                if let Some(start) =
                    logical_start.and_then(|timestamp| bucket_start(timestamp, inputs.bucket))
                {
                    let point = trend.entry(start).or_default();
                    point.attribution.add(&turn);
                    if let Some(gap) = gap {
                        point.gaps.add(gap, &row.tokens, &turn);
                    }
                }
                if let Some(record) = records.get_mut(&row.conversation_id) {
                    record.attribution.add(&turn);
                }
                models
                    .entry(trimmed(row.model.as_deref()))
                    .or_default()
                    .attribution
                    .add(&turn);
            }
            previous = Some(row);
        }
    }

    let overall = CacheMetrics::from_tokens(inputs.totals);
    let trend: Vec<CacheTrendPoint> = inputs
        .trend
        .iter()
        .map(|point| {
            let accumulated = trend.remove(&point.bucket_start).unwrap_or_default();
            CacheTrendPoint {
                bucket_start: point.bucket_start,
                label: point.label.clone(),
                metrics: CacheMetrics::from_tokens(&point.tokens),
                attribution: accumulated.attribution.finish(),
                by_idle_gap: accumulated.gaps.finish(),
            }
        })
        .collect();
    let allocated_prompt = trend.iter().fold(0_u64, |total, point| {
        total.saturating_add(point.metrics.prompt_tokens)
    });

    let mut sessions: HashMap<SessionKey<'a>, SessionAccumulator<'a>> = HashMap::new();
    let mut workspaces: HashMap<Option<&'a str>, GroupAccumulator> = HashMap::new();
    for record in records.values() {
        let session = sessions.entry(session_key(record.row)).or_default();
        session.group.merge(&record.tokens, &record.attribution);
        let mid_miss = record.attribution.mid_session_miss_tokens;
        let better = match session.representative {
            None => true,
            Some((best, row)) => {
                mid_miss > best
                    || (mid_miss == best && record.row.conversation_id < row.conversation_id)
            }
        };
        if better {
            session.representative = Some((mid_miss, record.row));
        }
        workspaces
            .entry(workspace_key(record.row))
            .or_default()
            .merge(&record.tokens, &record.attribution);
    }

    let top_sessions = rank(
        sessions
            .into_iter()
            .map(|((agent, logical), session)| {
                let representative = session.representative.map(|(_, row)| row);
                let conversation_id = representative.map(|row| row.conversation_id);
                let label = conversation_id
                    .and_then(|id| inputs.labels.get(&id))
                    .and_then(|label| {
                        clean_label(label.title.as_deref())
                            .filter(|title| title != "Untitled")
                            .or_else(|| clean_label(label.external_id.as_deref()))
                    })
                    .or_else(|| clean_label(Some(&logical)))
                    .unwrap_or_else(|| logical.to_string());
                CacheOffender {
                    key: format!("{}:{}", agent.slug(), logical),
                    label,
                    agent: Some(agent.slug().to_string()),
                    logical_session_id: Some(logical.into_owned()),
                    conversation_id,
                    workspace: representative.and_then(workspace_key).map(str::to_string),
                    metrics: session.group.tokens.finish(),
                    attribution: session.group.attribution.finish(),
                }
            })
            .collect(),
    );
    let top_workspaces = rank(
        workspaces
            .into_iter()
            .map(|(workspace, group)| CacheOffender {
                key: workspace.unwrap_or(UNKNOWN_KEY).to_string(),
                label: workspace.unwrap_or(UNKNOWN_LABEL).to_string(),
                agent: None,
                logical_session_id: None,
                conversation_id: None,
                workspace: workspace.map(str::to_string),
                metrics: group.tokens.finish(),
                attribution: group.attribution.finish(),
            })
            .collect(),
    );
    // Raw model IDs share the normalized key used by `UsageReport.by_model`.
    let mut normalized_models: HashMap<String, (String, GroupAccumulator)> = HashMap::new();
    for (model, group) in models {
        let (key, label) = dimension_key(model);
        let (existing_label, merged) = normalized_models
            .entry(key)
            .or_insert_with(|| (label.clone(), GroupAccumulator::default()));
        if label < *existing_label {
            *existing_label = label;
        }
        merged.merge(&group.tokens, &group.attribution);
    }
    let top_models = rank(
        normalized_models
            .into_iter()
            .map(|(key, (label, group))| CacheOffender {
                key,
                label,
                agent: None,
                logical_session_id: None,
                conversation_id: None,
                workspace: None,
                metrics: group.tokens.finish(),
                attribution: group.attribution.finish(),
            })
            .collect(),
    );

    CacheHealthReport {
        unallocated_prompt_tokens: overall.prompt_tokens.saturating_sub(allocated_prompt),
        overall,
        attribution: attribution.finish(),
        eligible_turns,
        excluded_non_turn_events,
        excluded_non_turn_prompt_tokens,
        thresholds: CacheThresholds::default(),
        by_idle_gap: gaps.finish(),
        trend,
        total_offending_sessions: top_sessions.len() as u64,
        total_offending_workspaces: top_workspaces.len() as u64,
        total_offending_models: top_models.len() as u64,
        top_sessions,
        top_workspaces,
        top_models,
    }
}

impl GroupAccumulator {
    fn merge(&mut self, tokens: &CacheTokens, attribution: &CacheAttribution) {
        self.tokens.merge(tokens);
        self.attribution.merge(attribution);
    }
}

/// Collapse whitespace and controls so a title stays on one line.
fn clean_label(value: Option<&str>) -> Option<String> {
    let cleaned = value?
        .split(|character: char| character.is_whitespace() || character.is_control())
        .filter(|part| !part.is_empty())
        .collect::<Vec<_>>()
        .join(" ");
    (!cleaned.is_empty()).then(|| truncate_chars(&cleaned, OFFENDER_LABEL_CHARS))
}

fn rank(mut offenders: Vec<CacheOffender>) -> Vec<CacheOffender> {
    offenders.retain(|offender| offender.attribution.mid_session_miss_tokens > 0);
    offenders.sort_by(|left, right| {
        right
            .attribution
            .mid_session_miss_tokens
            .cmp(&left.attribution.mid_session_miss_tokens)
            .then_with(|| {
                right
                    .attribution
                    .cache_breaks
                    .cmp(&left.attribution.cache_breaks)
            })
            .then_with(|| left.key.cmp(&right.key))
    });
    offenders
}

/// Top `top` offenders, plus the Unknown group when it was cut off.
fn visible_offenders(rows: &[CacheOffender], top: usize) -> Vec<&CacheOffender> {
    let mut visible: Vec<&CacheOffender> = rows.iter().take(top).collect();
    if let Some(unknown) = rows.iter().find(|row| row.key == UNKNOWN_KEY)
        && !visible.iter().any(|row| row.key == UNKNOWN_KEY)
    {
        visible.push(unknown);
    }
    visible
}

pub(super) fn format_pct(value: Option<f64>) -> String {
    value
        .filter(|value| value.is_finite())
        .map(|value| format!("{value:.1}%"))
        .unwrap_or_else(|| "—".to_string())
}

fn gap_break_pct(gaps: &[CacheGapStats], bucket: IdleGapBucket) -> Option<f64> {
    gaps.iter()
        .find(|gap| gap.bucket == bucket)
        .and_then(|gap| gap.attribution.break_pct)
}

pub(super) fn render_cache_terminal(output: &mut String, report: &UsageReport, top: usize) {
    let cache = &report.cache_health;
    let overall = &cache.overall;
    let attribution = &cache.attribution;
    writeln!(output).unwrap();
    writeln!(output, "Prompt Cache").unwrap();
    writeln!(
        output,
        "  Prompt tokens  {:>16}  (input + cache read + cache write)",
        format_count(overall.prompt_tokens)
    )
    .unwrap();
    writeln!(
        output,
        "  Hit            {:>16}  {} read",
        format_pct(overall.cache_hit_pct),
        format_count(overall.cache_read_tokens)
    )
    .unwrap();
    writeln!(
        output,
        "  Write          {:>16}  {} written",
        format_pct(overall.cache_write_pct),
        format_count(overall.cache_write_tokens)
    )
    .unwrap();
    writeln!(
        output,
        "  Miss           {:>16}  {} uncached input + writes",
        format_pct(overall.cache_miss_pct),
        format_count(overall.cache_miss_tokens)
    )
    .unwrap();
    writeln!(
        output,
        "  Cold starts    {:>16}  miss tokens · {} turns",
        format_count(attribution.initial_miss_tokens),
        format_count(attribution.initial_turns)
    )
    .unwrap();
    writeln!(
        output,
        "  Mid-session    {:>16}  miss tokens · {} breaks / {} turns ({})",
        format_count(attribution.mid_session_miss_tokens),
        format_count(attribution.cache_breaks),
        format_count(attribution.mid_session_turns),
        format_pct(attribution.break_pct)
    )
    .unwrap();
    writeln!(
        output,
        "  ↳ Breaks       {:>16}  miss tokens · {} write spikes · {} read drops",
        format_count(attribution.break_miss_tokens),
        format_count(attribution.write_spikes),
        format_count(attribution.read_drops)
    )
    .unwrap();
    writeln!(
        output,
        "  ↳ Switches     {:>16}  model · {} provider · {} coincide with breaks",
        format_count(attribution.model_switches),
        format_count(attribution.provider_switches),
        format_count(attribution.switch_breaks)
    )
    .unwrap();
    if cache.excluded_non_turn_events > 0 {
        writeln!(
            output,
            "  Non-turn rows  {:>16}  prompt tokens in {} aggregate/multi-call rows (rates only)",
            format_count(cache.excluded_non_turn_prompt_tokens),
            format_count(cache.excluded_non_turn_events)
        )
        .unwrap();
    }

    writeln!(output).unwrap();
    writeln!(output, "Cache by Idle Gap (mid-session turns)").unwrap();
    writeln!(
        output,
        "  {:<9} {:>10} {:>9} {:>8} {:>8} {:>16}",
        "Gap", "Turns", "Breaks", "Break%", "Hit%", "Miss tokens"
    )
    .unwrap();
    for gap in &cache.by_idle_gap {
        writeln!(
            output,
            "  {:<9} {:>10} {:>9} {:>8} {:>8} {:>16}",
            gap.bucket.label(),
            format_count(gap.attribution.mid_session_turns),
            format_count(gap.attribution.cache_breaks),
            format_pct(gap.attribution.break_pct),
            format_pct(gap.metrics.cache_hit_pct),
            format_count(gap.metrics.cache_miss_tokens),
        )
        .unwrap();
    }

    let observed: Vec<&CacheTrendPoint> = cache
        .trend
        .iter()
        .filter(|point| point.metrics.prompt_tokens > 0)
        .collect();
    if !observed.is_empty() {
        let omitted = observed.len().saturating_sub(TERMINAL_TREND_ROWS);
        writeln!(output).unwrap();
        writeln!(output, "Cache Trend").unwrap();
        writeln!(
            output,
            "  {:<16} {:>7} {:>7} {:>7} {:>7} {:>7} {:>7} {:>10}",
            "Bucket", "Hit%", "Write%", "Miss%", "Breaks", "Break%", "5m–1h%", "Mid miss"
        )
        .unwrap();
        for point in &observed[omitted..] {
            writeln!(
                output,
                "  {:<16} {:>7} {:>7} {:>7} {:>7} {:>7} {:>7} {:>10}",
                truncate_chars(&sanitize_terminal(&point.label), 16),
                format_pct(point.metrics.cache_hit_pct),
                format_pct(point.metrics.cache_write_pct),
                format_pct(point.metrics.cache_miss_pct),
                format_count(point.attribution.cache_breaks),
                format_pct(point.attribution.break_pct),
                format_pct(gap_break_pct(&point.by_idle_gap, IdleGapBucket::From5mTo1h)),
                format_compact(point.attribution.mid_session_miss_tokens),
            )
            .unwrap();
        }
        if omitted > 0 {
            writeln!(
                output,
                "  … {omitted} earlier buckets (see --json or --html)"
            )
            .unwrap();
        }
    }

    for (title, heading, rows) in [
        ("Top Cache-Miss Sessions", "Session", &cache.top_sessions),
        (
            "Top Cache-Miss Workspaces",
            "Workspace",
            &cache.top_workspaces,
        ),
        ("Top Cache-Miss Models", "Model", &cache.top_models),
    ] {
        render_offenders_terminal(output, title, heading, rows, top);
    }
}

fn render_offenders_terminal(
    output: &mut String,
    title: &str,
    heading: &str,
    rows: &[CacheOffender],
    top: usize,
) {
    if rows.is_empty() {
        return;
    }
    writeln!(output).unwrap();
    writeln!(output, "{title} (mid-session misses)").unwrap();
    writeln!(
        output,
        "  {heading:<37} {:>10} {:>8} {:>8} {:>7}",
        "Mid miss", "Breaks", "Break%", "Hit%"
    )
    .unwrap();
    let visible = visible_offenders(rows, top);
    let omitted = rows.len().saturating_sub(visible.len());
    for row in visible {
        let label = match row.agent.as_deref() {
            Some(agent) => format!("{agent} · {}", row.label),
            None => row.label.clone(),
        };
        writeln!(
            output,
            "  {:<37} {:>10} {:>8} {:>8} {:>7}",
            truncate_chars(&sanitize_terminal(&label), 37),
            format_compact(row.attribution.mid_session_miss_tokens),
            format_count(row.attribution.cache_breaks),
            format_pct(row.attribution.break_pct),
            format_pct(row.metrics.cache_hit_pct),
        )
        .unwrap();
    }
    if omitted > 0 {
        writeln!(output, "  … {omitted} more").unwrap();
    }
}

pub(super) fn render_cache_html(report: &UsageReport, top: usize) -> String {
    let cache = &report.cache_health;
    let overall = &cache.overall;
    let attribution = &cache.attribution;
    let mut output = String::new();
    write!(
        output,
        r#"<div class="quality-grid cache-kpis">
      <div class="quality-card"><strong>{hit}</strong><span>prompt cache hit rate · {read} cached tokens read</span></div>
      <div class="quality-card"><strong>{miss}</strong><span>miss rate · {miss_tokens} uncached input + cache-write tokens</span></div>
      <div class="quality-card"><strong>{write}</strong><span>cache-write share · {written} tokens written</span></div>
      <div class="quality-card"><strong>{cold}</strong><span>cold-start miss tokens across {initial_turns} first turns</span></div>
      <div class="quality-card"><strong>{mid}</strong><span>mid-session miss tokens across {mid_turns} turns</span></div>
      <div class="quality-card"><strong>{break_pct}</strong><span>{breaks} cache breaks · {spikes} write spikes · {drops} read drops · {switch_breaks} at model/provider switches</span></div>
    </div>"#,
        hit = format_pct(overall.cache_hit_pct),
        read = format_count(overall.cache_read_tokens),
        miss = format_pct(overall.cache_miss_pct),
        miss_tokens = format_count(overall.cache_miss_tokens),
        write = format_pct(overall.cache_write_pct),
        written = format_count(overall.cache_write_tokens),
        cold = format_compact(attribution.initial_miss_tokens),
        initial_turns = format_count(attribution.initial_turns),
        mid = format_compact(attribution.mid_session_miss_tokens),
        mid_turns = format_count(attribution.mid_session_turns),
        break_pct = format_pct(attribution.break_pct),
        breaks = format_count(attribution.cache_breaks),
        spikes = format_count(attribution.write_spikes),
        drops = format_count(attribution.read_drops),
        switch_breaks = format_count(attribution.switch_breaks),
    )
    .unwrap();
    output.push_str(&render_cache_trend_svg(&cache.trend));
    output.push_str(
        r#"<div class="legend"><span class="c-good"><i class="dot"></i>Hit %</span><span class="c-warn"><i class="dot"></i>Miss %</span><span class="c-bad"><i class="dot"></i>Mid-session break %</span></div>"#,
    );

    output.push_str(
        r#"<h3>Idle gap before mid-session turns</h3><div class="table-wrap"><table><thead><tr><th>Gap</th><th>Turns</th><th>Breaks</th><th>Break %</th><th>Hit %</th><th>Miss tokens</th></tr></thead><tbody>"#,
    );
    for gap in &cache.by_idle_gap {
        write!(
            output,
            "<tr><td>{}</td><td>{}</td><td>{}</td><td>{}</td><td>{}</td><td>{}</td></tr>",
            escape_html(gap.bucket.label()),
            format_count(gap.attribution.mid_session_turns),
            format_count(gap.attribution.cache_breaks),
            format_pct(gap.attribution.break_pct),
            format_pct(gap.metrics.cache_hit_pct),
            format_count(gap.metrics.cache_miss_tokens),
        )
        .unwrap();
    }
    output.push_str("</tbody></table></div>");

    for (title, heading, rows) in [
        ("Sessions", "Session", &cache.top_sessions),
        ("Workspaces", "Workspace", &cache.top_workspaces),
        ("Models", "Model", &cache.top_models),
    ] {
        output.push_str(&render_offenders_html(title, heading, rows, top));
    }
    write!(
        output,
        r#"<div class="section-kicker">Rates use summed tokens: hit = cache read ÷ (input + cache read + cache write); writes count as misses. Breaks are mid-session turns writing ≥ {spike} cache tokens or reading ≤ {retained}% of a previous read of ≥ {min_read} tokens. {excluded} aggregate/multi-call rows ({excluded_tokens} prompt tokens) count toward rates but not turn attribution.</div>"#,
        spike = format_count(cache.thresholds.write_spike_tokens),
        retained = cache.thresholds.max_retained_read_pct,
        min_read = format_count(cache.thresholds.min_previous_read_tokens),
        excluded = format_count(cache.excluded_non_turn_events),
        excluded_tokens = format_count(cache.excluded_non_turn_prompt_tokens),
    )
    .unwrap();
    output
}

fn render_offenders_html(title: &str, heading: &str, rows: &[CacheOffender], top: usize) -> String {
    let mut output = format!(
        "<h3>Top cache-miss {}</h3>",
        escape_html(&title.to_lowercase())
    );
    if rows.is_empty() {
        output.push_str(
            "<div class=\"section-kicker\">No mid-session cache misses in this selection.</div>",
        );
        return output;
    }
    write!(
        output,
        "<div class=\"table-wrap\"><table><thead><tr><th>{}</th><th>Mid-session miss</th><th>Breaks</th><th>Break %</th><th>Turns</th><th>Hit %</th></tr></thead><tbody>",
        escape_html(heading)
    )
    .unwrap();
    let visible = visible_offenders(rows, top);
    let omitted = rows.len().saturating_sub(visible.len());
    for row in visible {
        let detail = match (row.agent.as_deref(), row.workspace.as_deref()) {
            (Some(agent), Some(workspace)) => format!("{agent} · {workspace}"),
            (Some(agent), None) => agent.to_string(),
            (None, _) => String::new(),
        };
        let title_attribute = if detail.is_empty() {
            row.label.clone()
        } else {
            format!("{} ({detail})", row.label)
        };
        write!(
            output,
            "<tr><td title=\"{}\">{}</td><td>{}</td><td>{}</td><td>{}</td><td>{}</td><td>{}</td></tr>",
            escape_html(&title_attribute),
            escape_html(&row.label),
            format_count(row.attribution.mid_session_miss_tokens),
            format_count(row.attribution.cache_breaks),
            format_pct(row.attribution.break_pct),
            format_count(row.attribution.mid_session_turns),
            format_pct(row.metrics.cache_hit_pct),
        )
        .unwrap();
    }
    output.push_str("</tbody></table></div>");
    if omitted > 0 {
        write!(
            output,
            "<div class=\"section-kicker omitted\">{} additional {} omitted by --top</div>",
            format_count(omitted as u64),
            escape_html(&title.to_lowercase()),
        )
        .unwrap();
    }
    output
}

type SeriesValue = fn(&CacheTrendPoint) -> Option<f64>;

fn render_cache_trend_svg(points: &[CacheTrendPoint]) -> String {
    let observed: Vec<&CacheTrendPoint> = points
        .iter()
        .filter(|point| point.metrics.prompt_tokens > 0)
        .collect();
    if observed.is_empty() {
        return "<div class=\"section-kicker\">No timestamped prompt tokens in this selection.</div>"
            .to_string();
    }

    const WIDTH: f64 = 960.0;
    const HEIGHT: f64 = 240.0;
    const LEFT: f64 = 62.0;
    const RIGHT: f64 = 18.0;
    const TOP: f64 = 18.0;
    const BOTTOM: f64 = 42.0;
    let plot_width = WIDTH - LEFT - RIGHT;
    let plot_height = HEIGHT - TOP - BOTTOM;
    let first = observed
        .first()
        .map(|point| point.bucket_start)
        .unwrap_or(0);
    let last = observed.last().map(|point| point.bucket_start).unwrap_or(0);
    let x_for = |timestamp: i64| {
        if first == last {
            LEFT + plot_width / 2.0
        } else {
            LEFT + plot_width * timestamp.saturating_sub(first) as f64
                / last.saturating_sub(first) as f64
        }
    };
    let y_for = |percent: f64| TOP + plot_height * (1.0 - percent.clamp(0.0, 100.0) / 100.0);

    let mut svg = format!(
        r#"<svg class="trend cache-trend" viewBox="0 0 {WIDTH:.0} {HEIGHT:.0}" role="img" aria-label="Prompt cache hit, miss, and break rate trend"><title>Prompt cache hit, miss, and mid-session break rates by bucket (0–100%)</title>"#
    );
    for step in 0..=4 {
        let fraction = step as f64 / 4.0;
        let y = TOP + plot_height * fraction;
        write!(
            svg,
            r#"<line class="grid" x1="{LEFT:.1}" y1="{y:.1}" x2="{right:.1}" y2="{y:.1}"/><text x="{text_x:.1}" y="{text_y:.1}" text-anchor="end">{label}%</text>"#,
            right = WIDTH - RIGHT,
            text_x = LEFT - 10.0,
            text_y = y + 4.0,
            label = (100.0 * (1.0 - fraction)).round(),
        )
        .unwrap();
    }
    let series: [(&str, SeriesValue); 3] = [
        ("hit", |point| point.metrics.cache_hit_pct),
        ("miss", |point| point.metrics.cache_miss_pct),
        ("break", |point| point.attribution.break_pct),
    ];
    for (class, value) in series {
        let line = observed
            .iter()
            .filter_map(|point| {
                value(point).map(|percent| {
                    format!("{:.1},{:.1}", x_for(point.bucket_start), y_for(percent))
                })
            })
            .collect::<Vec<_>>()
            .join(" ");
        if !line.is_empty() {
            write!(
                svg,
                r#"<polyline class="cache-line {class}" points="{line}"/>"#
            )
            .unwrap();
        }
        // A lone bucket draws no line; mark the miss and break values so
        // every series stays visible.
        if observed.len() == 1 && class != "hit" {
            for point in &observed {
                if let Some(percent) = value(point) {
                    write!(
                        svg,
                        r#"<circle class="cache-point {class}" cx="{x:.1}" cy="{y:.1}" r="3.5"/>"#,
                        x = x_for(point.bucket_start),
                        y = y_for(percent),
                    )
                    .unwrap();
                }
            }
        }
    }
    for (index, point) in observed.iter().enumerate() {
        let x = x_for(point.bucket_start);
        if let Some(hit) = point.metrics.cache_hit_pct {
            write!(
                svg,
                r#"<circle class="cache-point" cx="{x:.1}" cy="{y:.1}" r="3.5"><title>{label}: hit {hit} · miss {miss} · break {breaks} ({count} breaks / {turns} mid-session turns)</title></circle>"#,
                y = y_for(hit),
                label = escape_html(&point.label),
                hit = format_pct(point.metrics.cache_hit_pct),
                miss = format_pct(point.metrics.cache_miss_pct),
                breaks = format_pct(point.attribution.break_pct),
                count = format_count(point.attribution.cache_breaks),
                turns = format_count(point.attribution.mid_session_turns),
            )
            .unwrap();
        }
        if index == 0 || index == observed.len() / 2 || index + 1 == observed.len() {
            let anchor = if index == 0 {
                "start"
            } else if index + 1 == observed.len() {
                "end"
            } else {
                "middle"
            };
            write!(
                svg,
                r#"<text x="{x:.1}" y="{y:.1}" text-anchor="{anchor}">{label}</text>"#,
                y = HEIGHT - 12.0,
                label = escape_html(&point.label),
            )
            .unwrap();
        }
    }
    svg.push_str("</svg>");
    svg
}

#[cfg(test)]
mod tests {
    use chrono::{TimeZone, Utc};

    use super::super::{UsageDataset, UsageFilters, build_report, render_html, render_terminal};
    use super::*;

    const MINUTE: i64 = 60 * 1000;

    fn base_time() -> i64 {
        Utc.with_ymd_and_hms(2026, 7, 1, 12, 0, 0)
            .unwrap()
            .timestamp_millis()
    }

    /// One single-call turn of transcript record `conversation`.
    fn turn(conversation: i64, idx: i64, timestamp: Option<i64>) -> UsageEventRow {
        UsageEventRow {
            conversation_id: conversation,
            agent: Agent::ClaudeCode,
            workspace: Some("/work/project".to_string()),
            logical_session_id: Some(format!("session-{conversation}")),
            record_kind: "top_level".to_string(),
            is_synthetic: false,
            timestamp,
            interval_start: None,
            interval_end: None,
            usage_grain: UsageGrain::Event,
            provider: Some("anthropic".to_string()),
            provider_family: Some("anthropic".to_string()),
            provider_inference_source: None,
            provider_inference_confidence: None,
            model: Some("claude-opus".to_string()),
            model_family: Some("claude".to_string()),
            model_variant: None,
            task: None,
            billing_base_url: None,
            billing_mode: None,
            source_event_id: None,
            api_calls: 1,
            request_attempts: 1,
            tokens: TokenCounts::default(),
            reported_total_tokens: None,
            component_total_tokens: None,
            token_semantics: None,
            actual_cost_usd: None,
            estimated_cost_usd: None,
            cost_status: None,
            cost_source: None,
            cost_currency: None,
            pricing_version: None,
            idx,
            host: crate::model::default_host(),
        }
    }

    fn with_tokens(mut row: UsageEventRow, input: u64, read: u64, write: u64) -> UsageEventRow {
        row.tokens = TokenCounts {
            input,
            output: 10,
            cache_read: read,
            cache_write: write,
            reasoning: 0,
            total: input + read + write + 10,
        };
        row
    }

    /// Consecutive turns of record 1, one minute apart, as `(read, write)`.
    fn sequence(turns: &[(u64, u64)]) -> Vec<UsageEventRow> {
        turns
            .iter()
            .enumerate()
            .map(|(index, (read, write))| {
                with_tokens(
                    turn(1, index as i64, Some(base_time() + index as i64 * MINUTE)),
                    100,
                    *read,
                    *write,
                )
            })
            .collect()
    }

    fn report(events: Vec<UsageEventRow>, filters: &UsageFilters) -> UsageReport {
        build_report(
            &UsageDataset {
                events,
                ..UsageDataset::default()
            },
            filters,
        )
    }

    fn health(events: Vec<UsageEventRow>) -> CacheHealthReport {
        report(events, &UsageFilters::default()).cache_health
    }

    fn gap(health: &CacheHealthReport, bucket: IdleGapBucket) -> &CacheGapStats {
        health
            .by_idle_gap
            .iter()
            .find(|stats| stats.bucket == bucket)
            .unwrap()
    }

    #[test]
    fn metrics_are_token_weighted_and_exclude_output_and_reasoning() {
        let mut first = with_tokens(turn(1, 0, Some(base_time())), 100, 900, 0);
        first.tokens.output = 1_000;
        first.tokens.reasoning = 500;
        let second = with_tokens(turn(2, 0, Some(base_time())), 0, 0, 1_000);
        let overall = health(vec![first, second]).overall;

        assert_eq!(overall.prompt_tokens, 2_000);
        assert_eq!(overall.cache_miss_tokens, 1_100);
        assert_eq!(overall.cache_hit_pct, Some(45.0));
        assert_eq!(overall.cache_write_pct, Some(50.0));
        assert_eq!(overall.cache_miss_pct, Some(55.0));

        // Weighted by prompt tokens: 90% of 100 and 10% of 1,000 is
        // 190 / 1,100, not the 50% mean of the per-event rates.
        let small = with_tokens(turn(1, 0, Some(base_time())), 10, 90, 0);
        let large = with_tokens(turn(2, 0, Some(base_time())), 900, 100, 0);
        let weighted = health(vec![small, large]).overall;
        assert_eq!(weighted.prompt_tokens, 1_100);
        assert_eq!(weighted.cache_hit_pct, Some(100.0 * 190.0 / 1_100.0));
    }

    #[test]
    fn zero_prompt_denominator_is_null_and_dash() {
        let mut output_only = turn(1, 0, Some(base_time()));
        output_only.tokens = TokenCounts {
            output: 50,
            total: 50,
            ..TokenCounts::default()
        };
        let report = report(vec![output_only], &UsageFilters::default());
        assert_eq!(report.cache_health.overall.cache_hit_pct, None);
        assert_eq!(report.by_harness[0].cache.cache_miss_pct, None);
        assert_eq!(report.cache_health.eligible_turns, 0);
        assert_eq!(report.cache_health.excluded_non_turn_events, 0);

        let json = serde_json::to_value(&report).unwrap();
        assert!(json["cache_health"]["overall"]["cache_hit_pct"].is_null());
        assert!(json["by_harness"][0]["cache"]["cache_write_pct"].is_null());
        assert!(render_terminal(&report, 10).contains("Hit                           —"));
        assert!(!render_html(&report, 10).contains("NaN"));
    }

    #[test]
    fn first_turn_is_a_cold_start_even_with_a_write_spike() {
        let health = health(sequence(&[(0, 200_000), (200_000, 0)]));
        let attribution = &health.attribution;
        assert_eq!(attribution.initial_turns, 1);
        assert_eq!(attribution.initial_miss_tokens, 200_100);
        assert_eq!(attribution.mid_session_turns, 1);
        assert_eq!(attribution.mid_session_miss_tokens, 100);
        assert_eq!(attribution.cache_breaks, 0);
        assert_eq!(attribution.break_pct, Some(0.0));
        assert_eq!(health.eligible_turns, 2);
    }

    #[test]
    fn write_spike_starts_at_threshold() {
        let below = health(sequence(&[(0, 0), (0, WRITE_SPIKE_TOKENS - 1)]));
        assert_eq!(below.attribution.write_spikes, 0);
        assert_eq!(below.attribution.cache_breaks, 0);

        let at = health(sequence(&[(0, 0), (0, WRITE_SPIKE_TOKENS)]));
        assert_eq!(at.attribution.write_spikes, 1);
        assert_eq!(at.attribution.cache_breaks, 1);
        assert_eq!(at.attribution.break_miss_tokens, WRITE_SPIKE_TOKENS + 100);
        assert_eq!(at.attribution.break_pct, Some(100.0));
    }

    #[test]
    fn read_drop_requires_large_previous_read_and_eighty_percent_loss() {
        let dropped = health(sequence(&[(100_000, 0), (20_000, 0)]));
        assert_eq!(dropped.attribution.read_drops, 1);
        assert_eq!(dropped.attribution.cache_breaks, 1);

        let retained = health(sequence(&[(100_000, 0), (20_001, 0)]));
        assert_eq!(retained.attribution.read_drops, 0);

        let small = health(sequence(&[(MIN_PREVIOUS_READ_TOKENS - 1, 0), (0, 0)]));
        assert_eq!(small.attribution.read_drops, 0);

        let threshold = health(sequence(&[(MIN_PREVIOUS_READ_TOKENS, 0), (0, 0)]));
        assert_eq!(threshold.attribution.read_drops, 1);
    }

    #[test]
    fn overlapping_signals_count_one_break() {
        let health = health(sequence(&[(100_000, 0), (0, 100_000)]));
        let attribution = &health.attribution;
        assert_eq!(attribution.write_spikes, 1);
        assert_eq!(attribution.read_drops, 1);
        assert_eq!(attribution.cache_breaks, 1);
        assert_eq!(attribution.break_miss_tokens, 100_100);
    }

    #[test]
    fn switches_are_counted_and_only_breaks_become_switch_breaks() {
        let mut events = sequence(&[(100_000, 0), (100_000, 0), (0, 0), (0, 0)]);
        // Same model modulo case and padding: not a switch.
        events[1].model = Some("  CLAUDE-OPUS ".to_string());
        // Model switch with a read drop.
        events[2].model = Some("claude-sonnet".to_string());
        // Provider family switch without a break.
        events[3].model = Some("claude-sonnet".to_string());
        events[3].provider = Some("bedrock-anthropic".to_string());
        events[3].provider_family = Some("google".to_string());
        let attribution = health(events).attribution;
        assert_eq!(attribution.model_switches, 1);
        assert_eq!(attribution.provider_switches, 1);
        assert_eq!(attribution.cache_breaks, 1);
        assert_eq!(attribution.switch_breaks, 1);

        // Raw providers decide only when neither family is known; unknown
        // models never count as switches.
        let mut events = sequence(&[(0, 0), (0, 0), (0, 0)]);
        for event in &mut events {
            event.provider_family = None;
        }
        events[1].provider = Some("openrouter-x".to_string());
        events[2].model = None;
        events[2].provider_family = Some("anthropic".to_string());
        let attribution = health(events).attribution;
        assert_eq!(attribution.provider_switches, 1);
        assert_eq!(attribution.model_switches, 0);
    }

    #[test]
    fn equal_timestamps_order_by_source_index() {
        let at = Some(base_time());
        let earlier = with_tokens(turn(1, 0, at), 100, 100_000, 0);
        let later = with_tokens(turn(1, 1, at), 100, 0, 0);
        let health = health(vec![later, earlier]);
        assert_eq!(health.attribution.read_drops, 1);
        assert_eq!(
            gap(&health, IdleGapBucket::Under5m)
                .attribution
                .mid_session_turns,
            1
        );
    }

    #[test]
    fn undated_turns_use_source_order_and_unknown_gap() {
        let first = with_tokens(turn(1, 0, None), 100, 100_000, 0);
        let second = with_tokens(turn(1, 1, Some(base_time())), 100, 0, 0);
        let health = health(vec![second, first]);
        assert_eq!(health.attribution.initial_turns, 1);
        assert_eq!(health.attribution.read_drops, 1);
        let unknown = gap(&health, IdleGapBucket::Unknown);
        assert_eq!(unknown.attribution.mid_session_turns, 1);
        assert_eq!(unknown.attribution.cache_breaks, 1);
        assert_eq!(unknown.metrics.prompt_tokens, 100);
    }

    #[test]
    fn copied_turns_are_attributed_once_with_the_richer_payload() {
        let mut events = sequence(&[(100_000, 0), (0, 0)]);
        events[1].source_event_id = Some("message:copied".to_string());
        let mut richer = events[1].clone();
        richer.idx = 7;
        richer.tokens.cache_write = WRITE_SPIKE_TOKENS;
        richer.tokens.total += WRITE_SPIKE_TOKENS;
        events.push(richer);
        let health = health(events);
        assert_eq!(health.eligible_turns, 2);
        assert_eq!(health.attribution.write_spikes, 1);
        assert_eq!(health.attribution.cache_breaks, 1);
        assert_eq!(health.overall.cache_write_tokens, WRITE_SPIKE_TOKENS);
    }

    #[test]
    fn since_filter_keeps_the_previous_turn_as_context() {
        let events = sequence(&[(100_000, 0), (0, 0)]);
        let filters = UsageFilters {
            since: Some(base_time() + MINUTE / 2),
            ..UsageFilters::default()
        };
        let health = report(events, &filters).cache_health;
        assert_eq!(health.eligible_turns, 1);
        assert_eq!(health.attribution.initial_turns, 0);
        assert_eq!(health.attribution.mid_session_turns, 1);
        assert_eq!(health.attribution.read_drops, 1);
        assert_eq!(health.overall.cache_read_tokens, 0);
    }

    #[test]
    fn model_and_provider_filters_keep_switch_context() {
        let mut events = sequence(&[(100_000, 0), (0, 0)]);
        events[1].model = Some("claude-sonnet".to_string());
        events[1].provider = Some("google-vertex".to_string());
        events[1].provider_family = Some("google".to_string());

        for filters in [
            UsageFilters {
                models: vec!["claude-sonnet".to_string()],
                ..UsageFilters::default()
            },
            UsageFilters {
                providers: vec!["google".to_string()],
                ..UsageFilters::default()
            },
        ] {
            let health = report(events.clone(), &filters).cache_health;
            assert_eq!(health.eligible_turns, 1);
            assert_eq!(health.attribution.mid_session_turns, 1);
            assert_eq!(health.attribution.model_switches, 1);
            assert_eq!(health.attribution.provider_switches, 1);
            assert_eq!(health.attribution.switch_breaks, 1);
            assert_eq!(health.top_models.len(), 1);
            assert_eq!(health.top_models[0].key, "claude-sonnet");
        }
    }

    #[test]
    fn context_still_respects_workspace_and_synthetic_filters() {
        let mut events = sequence(&[(100_000, 0)]);
        let mut other = with_tokens(turn(2, 0, Some(base_time())), 100, 0, 0);
        other.workspace = Some("/elsewhere".to_string());
        let mut synthetic = with_tokens(turn(3, 0, Some(base_time())), 100, 0, 0);
        synthetic.is_synthetic = true;
        events.extend([other, synthetic]);
        let filters = UsageFilters {
            workspace: Some("/work/project".to_string()),
            exclude_synthetic: true,
            models: vec!["claude-opus".to_string()],
            ..UsageFilters::default()
        };
        let health = report(events, &filters).cache_health;
        assert_eq!(health.eligible_turns, 1);
        assert_eq!(health.attribution.initial_turns, 1);
        assert_eq!(health.top_workspaces.len(), 0);
    }

    #[test]
    fn child_records_sharing_a_logical_session_keep_separate_caches() {
        let mut parent = with_tokens(turn(1, 0, Some(base_time())), 100, 100_000, 0);
        parent.logical_session_id = Some("shared".to_string());
        let mut parent_next =
            with_tokens(turn(1, 1, Some(base_time() + 2 * MINUTE)), 500, 100_000, 0);
        parent_next.logical_session_id = Some("shared".to_string());
        let mut child = with_tokens(turn(2, 0, Some(base_time() + MINUTE)), 300, 0, 0);
        child.logical_session_id = Some("shared".to_string());
        child.record_kind = "child_agent".to_string();
        let health = health(vec![parent, parent_next, child]);

        // The child's first turn is a cold start, not a read drop after the
        // parent's turn.
        assert_eq!(health.attribution.initial_turns, 2);
        assert_eq!(health.attribution.read_drops, 0);
        assert_eq!(health.top_sessions.len(), 1);
        let session = &health.top_sessions[0];
        assert_eq!(session.key, "claude_code:shared");
        assert_eq!(session.conversation_id, Some(1));
        assert_eq!(session.attribution.initial_turns, 2);
        assert_eq!(session.attribution.mid_session_miss_tokens, 500);
        assert_eq!(session.metrics.prompt_tokens, 200_900);
    }

    #[test]
    fn aggregate_and_multi_call_rows_count_toward_rates_only() {
        let mut events = sequence(&[(1_000, 0)]);
        let mut aggregate = with_tokens(turn(1, 1, None), 400, 600, 0);
        aggregate.usage_grain = UsageGrain::SessionAggregate;
        aggregate.interval_start = Some(base_time());
        aggregate.interval_end = Some(base_time() + MINUTE);
        let mut multi_call = with_tokens(turn(1, 2, Some(base_time() + MINUTE)), 1_000, 0, 0);
        multi_call.api_calls = 3;
        events.extend([aggregate, multi_call]);
        let health = health(events);
        assert_eq!(health.eligible_turns, 1);
        assert_eq!(health.attribution.initial_turns, 1);
        assert_eq!(health.attribution.mid_session_turns, 0);
        assert_eq!(health.excluded_non_turn_events, 2);
        assert_eq!(health.excluded_non_turn_prompt_tokens, 2_000);
        assert_eq!(health.overall.prompt_tokens, 3_100);
    }

    #[test]
    fn idle_gap_boundaries() {
        assert_eq!(IdleGapBucket::classify(None), IdleGapBucket::Unknown);
        assert_eq!(IdleGapBucket::classify(Some(-1)), IdleGapBucket::Unknown);
        assert_eq!(IdleGapBucket::classify(Some(0)), IdleGapBucket::Under5m);
        assert_eq!(
            IdleGapBucket::classify(Some(299_999)),
            IdleGapBucket::Under5m
        );
        assert_eq!(
            IdleGapBucket::classify(Some(300_000)),
            IdleGapBucket::From5mTo1h
        );
        assert_eq!(
            IdleGapBucket::classify(Some(3_600_000)),
            IdleGapBucket::From5mTo1h
        );
        assert_eq!(
            IdleGapBucket::classify(Some(3_600_001)),
            IdleGapBucket::Over1h
        );
        assert_eq!(
            serde_json::to_value(IdleGapBucket::ALL).unwrap(),
            serde_json::json!(["under_5m", "5m_to_1h", "over_1h", "unknown"])
        );

        let start = base_time();
        let mut events = Vec::new();
        for (index, offset) in [0, 299_999, 599_999, 4_199_999, 7_800_000]
            .into_iter()
            .enumerate()
        {
            events.push(with_tokens(
                turn(1, index as i64, Some(start + offset)),
                100,
                0,
                0,
            ));
        }
        let health = health(events);
        let counts: Vec<u64> = health
            .by_idle_gap
            .iter()
            .map(|stats| stats.attribution.mid_session_turns)
            .collect();
        assert_eq!(counts, vec![1, 2, 1, 0]);
        let order: Vec<IdleGapBucket> = health
            .by_idle_gap
            .iter()
            .map(|stats| stats.bucket)
            .collect();
        assert_eq!(order, IdleGapBucket::ALL);
    }

    #[test]
    fn transitions_belong_to_the_current_turns_bucket() {
        let late = Utc.with_ymd_and_hms(2026, 7, 1, 23, 59, 0).unwrap();
        let early = Utc.with_ymd_and_hms(2026, 7, 2, 0, 1, 0).unwrap();
        let events = vec![
            with_tokens(turn(1, 0, Some(late.timestamp_millis())), 100, 100_000, 0),
            with_tokens(turn(1, 1, Some(early.timestamp_millis())), 100, 0, 0),
        ];
        let report = report(
            events,
            &UsageFilters {
                bucket: UsageBucket::Day,
                ..UsageFilters::default()
            },
        );
        let trend = &report.cache_health.trend;
        assert_eq!(trend.len(), report.trend.len());
        assert_eq!(trend.len(), 2);
        assert_eq!(trend[0].label, report.trend[0].label);
        assert_eq!(trend[0].attribution.initial_turns, 1);
        assert_eq!(trend[0].attribution.mid_session_turns, 0);
        assert_eq!(trend[1].attribution.mid_session_turns, 1);
        assert_eq!(trend[1].attribution.read_drops, 1);
        assert_eq!(trend[1].by_idle_gap.len(), 4);
        assert_eq!(
            trend[1].by_idle_gap[0].attribution.cache_breaks, 1,
            "a two-minute gap is under five minutes"
        );
        assert_eq!(report.cache_health.unallocated_prompt_tokens, 0);
    }

    #[test]
    fn offenders_rank_by_mid_session_misses_and_respect_top() {
        let mut events = Vec::new();
        for (conversation, mid_input, model, workspace) in [
            (1, 5_000, Some("model-a"), Some("/a")),
            (2, 9_000, Some("model-b"), Some("/b")),
            (3, 1_000, None, None),
            (4, 0, Some("model-c"), Some("/c")),
        ] {
            for idx in 0..2 {
                let mut row = with_tokens(
                    turn(conversation, idx, Some(base_time() + idx * MINUTE)),
                    if idx == 0 { 10 } else { mid_input },
                    0,
                    0,
                );
                row.model = model.map(str::to_string);
                row.workspace = workspace.map(str::to_string);
                events.push(row);
            }
        }
        let mut labels = HashMap::new();
        labels.insert(
            2,
            ConversationLabel {
                title: Some("Fix <b>build</b>\nnow".to_string()),
                external_id: Some("native-2".to_string()),
            },
        );
        labels.insert(
            1,
            ConversationLabel {
                title: None,
                external_id: Some("native-1".to_string()),
            },
        );
        let report = build_report(
            &UsageDataset {
                events,
                conversation_labels: labels,
                ..UsageDataset::default()
            },
            &UsageFilters::default(),
        );
        let health = &report.cache_health;

        let sessions: Vec<&str> = health
            .top_sessions
            .iter()
            .map(|row| row.label.as_str())
            .collect();
        assert_eq!(
            sessions,
            vec!["Fix <b>build</b> now", "native-1", "session-3"]
        );
        assert_eq!(health.top_sessions[0].conversation_id, Some(2));
        assert_eq!(health.top_sessions[0].workspace.as_deref(), Some("/b"));
        assert_eq!(health.top_sessions[0].agent.as_deref(), Some("claude_code"));
        let workspaces: Vec<&str> = health
            .top_workspaces
            .iter()
            .map(|row| row.key.as_str())
            .collect();
        assert_eq!(workspaces, vec!["/b", "/a", UNKNOWN_KEY]);
        let models: Vec<&str> = health
            .top_models
            .iter()
            .map(|row| row.label.as_str())
            .collect();
        assert_eq!(models, vec!["model-b", "model-a", UNKNOWN_LABEL]);

        let terminal = render_terminal(&report, 1);
        assert!(terminal.contains("Prompt Cache"));
        assert!(terminal.contains("Cache by Idle Gap"));
        assert!(terminal.contains("Top Cache-Miss Sessions"));
        assert!(terminal.contains("Fix <b>build</b> now"));
        assert!(!terminal.contains("native-1"));
        // Unknown stays visible beyond --top.
        assert!(terminal.contains("  Unknown "));
        assert!(terminal.contains("… 2 more"));

        let html = render_html(&report, 1);
        assert!(html.contains("Prompt Cache Health"));
        assert!(html.contains("cache-trend"));
        assert!(html.contains("Fix &lt;b&gt;build&lt;/b&gt; now"));
        assert!(!html.contains("<b>build</b>"));
        assert!(html.contains("2 additional sessions omitted by --top"));
        assert!(html.contains("1 additional workspaces omitted by --top"));
        assert!(!html.contains("https://"));
    }

    #[test]
    fn report_json_is_additive() {
        let report = report(sequence(&[(0, 0), (60_000, 0)]), &UsageFilters::default());
        let json = serde_json::to_value(&report).unwrap();
        assert!(json["totals"]["tokens"]["total"].is_u64());
        assert!(json["by_model"][0]["cache"]["cache_hit_pct"].is_f64());
        assert!(json["by_provider_family"][0]["cache"]["prompt_tokens"].is_u64());
        let cache = &json["cache_health"];
        assert_eq!(cache["eligible_turns"], 2);
        assert_eq!(
            cache["thresholds"]["write_spike_tokens"],
            WRITE_SPIKE_TOKENS
        );
        assert_eq!(
            cache["thresholds"]["max_retained_read_pct"],
            MAX_RETAINED_READ_PCT
        );
        assert_eq!(cache["by_idle_gap"].as_array().unwrap().len(), 4);
        assert_eq!(cache["by_idle_gap"][1]["bucket"], "5m_to_1h");
        assert!(cache["attribution"]["break_pct"].is_f64());
        assert!(cache["trend"][0]["metrics"]["prompt_tokens"].is_u64());

        let round_trip: UsageReport = serde_json::from_value(json).unwrap();
        assert_eq!(round_trip.cache_health, report.cache_health);
    }

    #[test]
    fn empty_reports_publish_all_idle_gap_buckets() {
        let health = health(Vec::new());
        assert_eq!(health.by_idle_gap.len(), 4);
        assert_eq!(health.overall.cache_hit_pct, None);
        assert_eq!(health.attribution.break_pct, None);
        assert_eq!(CacheHealthReport::default().by_idle_gap.len(), 4);
    }

    #[test]
    fn copies_won_by_another_record_still_precede_their_own_next_turn() {
        // Record 1: X (large cached read) then Y (read collapsed).
        let mut x = with_tokens(turn(1, 0, Some(base_time())), 100, 100_000, 0);
        x.source_event_id = Some("message:x".to_string());
        let y = with_tokens(turn(1, 1, Some(base_time() + 2 * MINUTE)), 100, 0, 0);
        // Record 2 carries a richer copy of X, so it wins global dedup.
        let mut richer_x = x.clone();
        richer_x.conversation_id = 2;
        richer_x.logical_session_id = Some("session-2".to_string());
        richer_x.tokens.output += 50;
        richer_x.tokens.total += 50;

        for since in [None, Some(base_time() + MINUTE)] {
            let health = report(
                vec![x.clone(), y.clone(), richer_x.clone()],
                &UsageFilters {
                    since,
                    ..UsageFilters::default()
                },
            )
            .cache_health;
            assert_eq!(health.attribution.mid_session_turns, 1, "since {since:?}");
            assert_eq!(health.attribution.read_drops, 1, "since {since:?}");
            let expected_turns = if since.is_some() { 1 } else { 2 };
            assert_eq!(health.eligible_turns, expected_turns, "since {since:?}");
            assert_eq!(
                health.attribution.initial_turns,
                expected_turns - 1,
                "the winning copy is record 2's cold start; record 1's copy is context only"
            );
        }
    }

    #[test]
    fn truncated_offenders_keep_unknown_and_report_totals() {
        let mut events = Vec::new();
        for (conversation, model) in [(1, Some("a")), (2, Some("b")), (3, None), (4, Some("c"))] {
            for idx in 0..2 {
                let mut row = with_tokens(
                    turn(conversation, idx, Some(base_time() + idx * MINUTE)),
                    100 * (5 - conversation) as u64,
                    0,
                    0,
                );
                row.model = model.map(str::to_string);
                events.push(row);
            }
        }
        let mut health = health(events);
        assert_eq!(health.total_offending_sessions, 4);
        assert_eq!(health.total_offending_models, 4);
        assert_eq!(health.total_offending_workspaces, 1);
        health.truncate_offenders(1);
        assert_eq!(health.top_sessions.len(), 1);
        let models: Vec<&str> = health
            .top_models
            .iter()
            .map(|row| row.key.as_str())
            .collect();
        assert_eq!(models, vec!["a", UNKNOWN_KEY]);
        assert_eq!(health.total_offending_models, 4);
        health.truncate_offenders(0);
        let models: Vec<&str> = health
            .top_models
            .iter()
            .map(|row| row.key.as_str())
            .collect();
        assert_eq!(models, vec![UNKNOWN_KEY]);
        assert!(health.top_sessions.is_empty());
    }

    #[test]
    fn untitled_sessions_fall_back_to_native_ids() {
        let mut labels = HashMap::new();
        labels.insert(
            1,
            ConversationLabel {
                title: Some("Untitled".to_string()),
                external_id: Some("native-1".to_string()),
            },
        );
        let report = build_report(
            &UsageDataset {
                events: sequence(&[(0, 0), (0, 0)]),
                conversation_labels: labels,
                ..UsageDataset::default()
            },
            &UsageFilters::default(),
        );
        assert_eq!(report.cache_health.top_sessions[0].label, "native-1");
    }

    #[test]
    fn single_bucket_chart_marks_every_series() {
        let report = report(sequence(&[(100_000, 0), (0, 0)]), &UsageFilters::default());
        let html = render_html(&report, 10);
        assert!(html.contains(r#"class="cache-point miss""#));
        assert!(html.contains(r#"class="cache-point break""#));
    }
}
