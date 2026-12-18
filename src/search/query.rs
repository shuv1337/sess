use std::collections::{HashMap, HashSet};
use std::ops::Bound;
use std::time::Instant;

use anyhow::Result;
use tantivy::{
    DocAddress, DocId, Order, Score, Searcher, SegmentReader, Term,
    collector::{Count, DocSetCollector, TopDocs},
    query::{
        AllQuery, BooleanQuery, Occur, PhraseQuery, Query, RangeQuery, TermQuery, TermSetQuery,
    },
    schema::{IndexRecordOption, Value as TantivyValue},
};

use crate::model::{Agent, ConversationLink};
use crate::scope::path_is_within;
use crate::search::index::TantivyIndex;
use crate::storage::{Storage, sqlite::LinkedSearchOwner};

/// Ranking mode for search results
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum RankingMode {
    #[default]
    RecentHeavy, // BM25 * 0.3 + recency * 0.7
    Balanced,  // BM25 * 0.5 + recency * 0.5
    Relevance, // BM25 * 0.8 + recency * 0.2
    Newest,    // Pure date sort descending
    Oldest,    // Pure date sort ascending
}

impl RankingMode {
    pub fn as_str(&self) -> &'static str {
        match self {
            RankingMode::RecentHeavy => "recent",
            RankingMode::Balanced => "balanced",
            RankingMode::Relevance => "relevance",
            RankingMode::Newest => "newest",
            RankingMode::Oldest => "oldest",
        }
    }

    pub fn from_str(s: &str) -> Option<Self> {
        match s.to_lowercase().as_str() {
            "recent" => Some(RankingMode::RecentHeavy),
            "balanced" => Some(RankingMode::Balanced),
            "relevance" => Some(RankingMode::Relevance),
            "newest" => Some(RankingMode::Newest),
            "oldest" => Some(RankingMode::Oldest),
            _ => None,
        }
    }

    pub fn blend_scores(&self, bm25: f32, recency: f32) -> f32 {
        match self {
            RankingMode::RecentHeavy => bm25 * 0.3 + recency * 0.7,
            RankingMode::Balanced => bm25 * 0.5 + recency * 0.5,
            RankingMode::Relevance => bm25 * 0.8 + recency * 0.2,
            RankingMode::Newest => recency,
            RankingMode::Oldest => -recency,
        }
    }
}

/// Search query parameters
#[derive(Debug, Clone)]
pub struct SearchQuery {
    pub text: String,
    pub agent_filter: Option<Agent>,
    pub workspace_filter: Option<String>,
    /// Project-scope roots: match conversations whose workspace equals a root
    /// or lives underneath one. Conversations with no recorded workspace also
    /// match (indexed as an empty workspace term).
    pub scope_roots: Option<Vec<String>>,
    /// Only conversations from this host. Applied inside the Tantivy query,
    /// so ranking, grouping, and pagination only ever see this host's hits.
    pub host_filter: Option<String>,
    pub since: Option<i64>,
    pub until: Option<i64>,
    pub limit: usize,
    pub offset: usize,
    pub ranking: RankingMode,
    pub rrf_k: u32,
}

impl Default for SearchQuery {
    fn default() -> Self {
        Self {
            text: String::new(),
            agent_filter: None,
            workspace_filter: None,
            scope_roots: None,
            host_filter: None,
            since: None,
            until: None,
            limit: 20,
            offset: 0,
            ranking: RankingMode::default(),
            rrf_k: 60,
        }
    }
}

/// Single search result
#[derive(Debug, Clone)]
pub struct SearchResult {
    pub conversation_id: i64,
    pub agent: Agent,
    pub host: String,
    pub title: Option<String>,
    pub workspace: Option<String>,
    pub source_path: String,
    pub preview: String,
    pub created_at: Option<i64>,
    pub score: f32,
    pub snippet: Option<String>,
    pub linked_thread: Option<LinkedThread>,
}

#[derive(Debug, Clone)]
pub struct LinkedThread {
    pub conversation_id: i64,
    pub thread_id: Option<String>,
    pub matched_external_id: Option<String>,
    pub provider_links: Vec<ConversationLink>,
}

impl SearchResult {
    pub fn matched_provider(&self) -> Option<(Agent, &str)> {
        Some((
            self.agent,
            self.linked_thread
                .as_ref()?
                .matched_external_id
                .as_deref()?,
        ))
    }

    pub fn match_label(&self) -> Option<String> {
        let (agent, id) = self.matched_provider()?;
        Some(format!("matched in {} {id}", agent.slug()))
    }
}

/// Search results
#[derive(Debug, Clone)]
pub struct SearchResults {
    pub hits: Vec<SearchResult>,
    /// Ungrouped Tantivy match count, including for hybrid search.
    pub total_hits: usize,
    pub query_time_ms: u64,
}

/// Execute a keyword search without linked transcript metadata.
pub fn execute(query: &SearchQuery, index: &TantivyIndex) -> Result<SearchResults> {
    execute_ranked(query, index, None, &[])
}

/// Rank keyword matches, optionally apply semantic boosts, and group linked hits
/// when storage is available and the query spans agents.
pub fn execute_ranked(
    query: &SearchQuery,
    index: &TantivyIndex,
    storage: Option<&Storage>,
    semantic_results: &[(i64, f32)],
) -> Result<SearchResults> {
    let start = Instant::now();
    let searcher = index.reader().searcher();

    // Build the query
    let schema = index.schema();
    let field_agent = schema.get_field("agent")?;
    let field_host = schema.get_field("host").ok();
    let field_workspace = schema.get_field("workspace")?;
    let field_title = schema.get_field("title")?;
    let field_content = schema.get_field("content")?;

    let mut subqueries: Vec<(Occur, Box<dyn tantivy::query::Query>)> = Vec::new();

    // Text query (if not empty)
    if !query.text.trim().is_empty() {
        let text_query = parse_text_query(&query.text, vec![field_title, field_content])?;
        subqueries.push((Occur::Must, text_query));
    }

    // Agent filter
    if let Some(agent) = query.agent_filter {
        let term = Term::from_field_text(field_agent, agent.slug());
        let term_query = TermQuery::new(term, IndexRecordOption::Basic);
        subqueries.push((Occur::Must, Box::new(term_query)));
    }

    // Host filter (exact)
    if let Some(ref host) = query.host_filter {
        let term = Term::from_field_text(
            field_host.ok_or_else(|| anyhow::anyhow!("host field unavailable"))?,
            host,
        );
        let term_query = TermQuery::new(term, IndexRecordOption::Basic);
        subqueries.push((Occur::Must, Box::new(term_query)));
    }

    // Workspace filter (exact)
    if let Some(ref workspace) = query.workspace_filter {
        let term = Term::from_field_text(field_workspace, workspace);
        let term_query = TermQuery::new(term, IndexRecordOption::Basic);
        subqueries.push((Occur::Must, Box::new(term_query)));
    }

    // Project scope filter: workspace equals a root, lives under a root, or
    // is unknown (indexed as the empty string).
    if let Some(ref roots) = query.scope_roots {
        subqueries.push((Occur::Must, scope_filter_query(field_workspace, roots)));
    }

    // Time range filter
    if query.since.is_some() || query.until.is_some() {
        let lower = query.since.map(Bound::Included).unwrap_or(Bound::Unbounded);
        let upper = query.until.map(Bound::Included).unwrap_or(Bound::Unbounded);
        let range_query = RangeQuery::new_i64_bounds("created_at".to_string(), lower, upper);
        subqueries.push((Occur::Must, Box::new(range_query)));
    }

    let final_query: Box<dyn tantivy::query::Query> = if subqueries.is_empty() {
        // Match all
        Box::new(AllQuery)
    } else if subqueries.len() == 1 {
        subqueries.into_iter().next().unwrap().1
    } else {
        Box::new(BooleanQuery::new(subqueries))
    };

    let total_hits = searcher.search(&final_query, &Count)?;
    let link_storage = storage.filter(|_| query.agent_filter.is_none_or(|a| a == Agent::S2Code));
    let page_end = query.offset.saturating_add(query.limit);
    let (initial_window, max_window) = if link_storage.is_some() && query.agent_filter.is_none() {
        (
            page_end.saturating_mul(3).max(60),
            page_end.saturating_mul(10).max(2000),
        )
    } else {
        (page_end, page_end)
    };
    let max_window = max_window.min(total_hits);
    let mut window = initial_window.min(max_window);
    let mut hits = Vec::new();

    if query.limit > 0 && window > 0 {
        let now = chrono::Utc::now().timestamp_millis();
        // RRF needs a global lexical rank for every semantic neighbor, even if
        // a neighbor falls beyond the first window. Rank lightweight addresses
        // once for hybrid search and hydrate stored documents only by window.
        let hybrid_docs = if semantic_results.is_empty() {
            None
        } else {
            let mut docs = rank_documents(query, &searcher, final_query.as_ref(), total_hits, now)?;
            let ranks = semantic_ranks(&searcher, semantic_results)?;
            rrf_fusion(&mut docs, &ranks, query.rrf_k);
            Some(docs)
        };
        loop {
            let ranked_window;
            let docs = if let Some(ref docs) = hybrid_docs {
                &docs[..window]
            } else {
                ranked_window =
                    rank_documents(query, &searcher, final_query.as_ref(), window, now)?;
                &ranked_window
            };
            hits = load_hits(&searcher, docs)?;
            if let Some(storage) = link_storage {
                hits = group_hits(query, storage, hits)?;
            }
            if hits.len() >= page_end || window == max_window {
                break;
            }
            window = window.saturating_mul(2).min(max_window);
        }
    }

    let hits = hits
        .into_iter()
        .skip(query.offset)
        .take(query.limit)
        .map(|mut hit| {
            hit.snippet = generate_snippet(&hit.preview, &query.text);
            hit
        })
        .collect();
    Ok(SearchResults {
        hits,
        total_hits,
        query_time_ms: start.elapsed().as_millis() as u64,
    })
}

fn rank_documents(
    query: &SearchQuery,
    searcher: &Searcher,
    final_query: &dyn Query,
    window: usize,
    now: i64,
) -> Result<Vec<(Score, DocAddress)>> {
    // Keep exact timestamp ordering for date modes and default browsing.
    let sort_by_date = matches!(query.ranking, RankingMode::Newest | RankingMode::Oldest)
        || (query.text.trim().is_empty()
            && matches!(
                query.ranking,
                RankingMode::RecentHeavy | RankingMode::Balanced
            ));
    let ranking = query.ranking;
    if sort_by_date {
        let order = if ranking == RankingMode::Oldest {
            Order::Asc
        } else {
            Order::Desc
        };
        let collector = TopDocs::with_limit(window).order_by_fast_field::<i64>("created_at", order);
        return Ok(searcher
            .search(final_query, &collector)?
            .into_iter()
            .map(|(timestamp, address)| {
                let score = ranking.blend_scores(0.0, calculate_recency_score(timestamp, now));
                (score, address)
            })
            .collect());
    }

    // Blend before TopDocs truncates, so a larger window extends the same
    // ranking rather than bringing new high-recency hits ahead of earlier pages.
    let collector = TopDocs::with_limit(window).tweak_score(move |segment: &SegmentReader| {
        let timestamps = segment
            .fast_fields()
            .i64("created_at")
            .expect("sess index schema requires a created_at fast field")
            .first_or_default_col(0);
        move |doc: DocId, score: Score| {
            let recency = calculate_recency_score(timestamps.get_val(doc), now);
            ranking.blend_scores(score, recency)
        }
    });
    Ok(searcher.search(final_query, &collector)?)
}

fn load_hits(searcher: &Searcher, docs: &[(Score, DocAddress)]) -> Result<Vec<SearchResult>> {
    let schema = searcher.schema();
    let field_agent = schema.get_field("agent")?;
    let field_host = schema.get_field("host").ok();
    let field_workspace = schema.get_field("workspace")?;
    let field_title = schema.get_field("title")?;
    let field_preview = schema.get_field("preview")?;
    let field_created_at = schema.get_field("created_at")?;
    let field_conv_db_id = schema.get_field("conv_db_id")?;
    let field_source_path = schema.get_field("source_path")?;
    let mut hits = Vec::with_capacity(docs.len());

    for &(score, doc_address) in docs {
        let doc: tantivy::TantivyDocument = searcher.doc(doc_address)?;

        let conv_id: i64 = doc
            .get_first(field_conv_db_id)
            .and_then(|v| v.as_u64())
            .map(|v| v as i64)
            .unwrap_or(0);

        let agent_slug: String = doc
            .get_first(field_agent)
            .and_then(|v| v.as_str())
            .map(|s| s.to_string())
            .unwrap_or_default();
        let agent = match agent_slug.as_str() {
            "antigravity" => Agent::Antigravity,
            "claude_code" => Agent::ClaudeCode,
            "codex" => Agent::Codex,
            "cursor" => Agent::Cursor,
            "factory" => Agent::Factory,
            "hermes" => Agent::Hermes,
            "oh_my_pi" => Agent::OhMyPi,
            "opencode" => Agent::OpenCode,
            "pi_agent" => Agent::PiAgent,
            "prime_agent" => Agent::PrimeAgent,
            "s2code" => Agent::S2Code,
            "shuvlr" => Agent::Shuvlr,
            _ => Agent::ClaudeCode,
        };

        let host = field_host
            .and_then(|field| doc.get_first(field))
            .and_then(|v| v.as_str())
            .map(str::to_string)
            .unwrap_or_else(crate::model::default_host);

        let title = doc
            .get_first(field_title)
            .and_then(|v| v.as_str().map(|s| s.to_string()));

        // Missing workspaces are indexed as "" so scoped queries can match
        // them; normalize back to None for consumers.
        let workspace = doc
            .get_first(field_workspace)
            .and_then(|v| v.as_str().map(|s| s.to_string()))
            .filter(|s| !s.is_empty());

        let source_path = doc
            .get_first(field_source_path)
            .and_then(|v| v.as_str().map(|s| s.to_string()))
            .unwrap_or_default();

        let preview = doc
            .get_first(field_preview)
            .and_then(|v| v.as_str().map(|s| s.to_string()))
            .unwrap_or_default();

        let created_at = doc.get_first(field_created_at).and_then(|v| v.as_i64());

        hits.push(SearchResult {
            conversation_id: conv_id,
            agent,
            host,
            title,
            workspace,
            source_path,
            preview,
            created_at,
            score,
            snippet: None,
            linked_thread: None,
        });
    }

    Ok(hits)
}

fn group_hits(
    query: &SearchQuery,
    storage: &Storage,
    hits: Vec<SearchResult>,
) -> Result<Vec<SearchResult>> {
    let hit_ids = hits
        .iter()
        .map(|hit| hit.conversation_id)
        .collect::<Vec<_>>();
    let mut owners = storage.linked_search_owners(&hit_ids)?;
    owners.retain(|_, owner| owner_in_scope(query, owner));
    let mut seen = HashSet::new();
    let mut grouped = Vec::new();
    // The hits are already ranked. The first hit for an owner supplies the
    // score, view ID and preview whether it came from the thread or a provider.
    for mut hit in hits {
        if let Some(owner) = owners.remove(&hit.conversation_id) {
            if !seen.insert(owner.conversation_id) {
                continue;
            }
            if owner.provider_external_id.is_some() {
                hit.title = owner.title;
            }
            hit.linked_thread = Some(LinkedThread {
                conversation_id: owner.conversation_id,
                thread_id: owner.thread_id,
                matched_external_id: owner.provider_external_id,
                provider_links: owner.provider_links,
            });
        }
        grouped.push(hit);
    }
    Ok(grouped)
}

fn owner_in_scope(query: &SearchQuery, owner: &LinkedSearchOwner) -> bool {
    // Use the same empty-workspace and timestamp sentinel as Tantivy.
    let workspace = owner.workspace.as_deref().unwrap_or("");
    let created_at = owner.started_at.unwrap_or(0);
    query
        .host_filter
        .as_deref()
        .is_none_or(|host| host == owner.host)
        && query
            .workspace_filter
            .as_deref()
            .is_none_or(|exact| exact == workspace)
        && query.scope_roots.as_ref().is_none_or(|roots| {
            workspace.is_empty() || roots.iter().any(|root| path_is_within(workspace, root))
        })
        && query.since.is_none_or(|since| created_at >= since)
        && query.until.is_none_or(|until| created_at <= until)
}

/// Build the project-scope filter: OR over every root's exact term and
/// subtree prefix, plus the empty-workspace term for unknown workspaces.
fn scope_filter_query(
    field_workspace: tantivy::schema::Field,
    roots: &[String],
) -> Box<dyn tantivy::query::Query> {
    let mut clauses: Vec<(Occur, Box<dyn tantivy::query::Query>)> = Vec::new();

    // Unknown workspace: indexed as "".
    clauses.push((
        Occur::Should,
        Box::new(TermQuery::new(
            Term::from_field_text(field_workspace, ""),
            IndexRecordOption::Basic,
        )),
    ));

    for root in roots {
        let root = root.trim_end_matches('/');
        if root.is_empty() {
            continue;
        }
        // Exact match on the root itself.
        clauses.push((
            Occur::Should,
            Box::new(TermQuery::new(
                Term::from_field_text(field_workspace, root),
                IndexRecordOption::Basic,
            )),
        ));
        // '/' immediately precedes '0' in byte order, so this range matches
        // the full subtree prefix, including any valid Unicode suffix.
        let lower = Term::from_field_text(field_workspace, &format!("{root}/"));
        let upper = Term::from_field_text(field_workspace, &format!("{root}0"));
        clauses.push((
            Occur::Should,
            Box::new(RangeQuery::new_term_bounds(
                "workspace".to_string(),
                tantivy::schema::Type::Str,
                &Bound::Included(lower),
                &Bound::Excluded(upper),
            )),
        ));
    }

    Box::new(BooleanQuery::new(clauses))
}

fn parse_text_query(
    text: &str,
    fields: Vec<tantivy::schema::Field>,
) -> Result<Box<dyn tantivy::query::Query>> {
    // Simple parsing for now - treat as terms
    let terms: Vec<&str> = text.split_whitespace().collect();

    if terms.is_empty() {
        return Ok(Box::new(AllQuery));
    }

    if terms.len() == 1 && fields.len() == 1 {
        // Single term, single field
        return Ok(lexical_term_query(fields[0], terms[0]));
    }

    // Multi-field OR query
    let mut field_queries: Vec<(Occur, Box<dyn tantivy::query::Query>)> = Vec::new();

    for field in fields {
        let mut term_queries: Vec<(Occur, Box<dyn tantivy::query::Query>)> = Vec::new();
        for term_str in &terms {
            term_queries.push((Occur::Should, lexical_term_query(field, term_str)));
        }
        field_queries.push((Occur::Should, Box::new(BooleanQuery::new(term_queries))));
    }

    Ok(Box::new(BooleanQuery::new(field_queries)))
}

/// Build a literal term query, with one narrow compatibility path for
/// underscore-delimited identifiers. Tantivy's default text tokenizer indexes
/// `t_mrmy2fpm3jzp` as adjacent `t` and `mrmy2fpm3jzp` tokens, while a raw
/// `TermQuery` looks for the unsplit spelling and cannot match it.
///
/// Keep the literal query and OR it with an adjacent-token phrase over the
/// underscore components. This is deliberately separator-equivalent rather
/// than delimiter-exact (`t-foo` can match a query for `t_foo`), but requiring
/// adjacency avoids a broad match for components that occur elsewhere.
fn lexical_term_query(field: tantivy::schema::Field, text: &str) -> Box<dyn Query> {
    let literal_query: Box<dyn Query> = Box::new(TermQuery::new(
        Term::from_field_text(field, text),
        IndexRecordOption::WithFreqsAndPositions,
    ));
    let components: Vec<&str> = text
        .split('_')
        .filter(|component| !component.is_empty())
        .collect();

    if components.len() < 2
        || !components
            .iter()
            .all(|component| component.chars().all(|ch| ch.is_alphanumeric()))
    {
        return literal_query;
    }

    let phrase_terms = components
        .into_iter()
        .map(|component| Term::from_field_text(field, &component.to_lowercase()))
        .collect();
    let phrase_query: Box<dyn Query> = Box::new(PhraseQuery::new(phrase_terms));

    Box::new(BooleanQuery::new(vec![
        (Occur::Should, literal_query),
        (Occur::Should, phrase_query),
    ]))
}

fn calculate_recency_score(timestamp: i64, now: i64) -> f32 {
    // Normalize recency to 0-1 range
    // Assume timestamps are in milliseconds
    let age_days = now.saturating_sub(timestamp) / (1000 * 60 * 60 * 24);

    if age_days <= 0 {
        1.0
    } else if age_days > 365 {
        0.0
    } else {
        1.0 - (age_days as f32 / 365.0)
    }
}

fn generate_snippet(preview: &str, query: &str) -> Option<String> {
    if query.is_empty() {
        return None;
    }
    let chars: Vec<char> = preview.chars().collect();
    for term in query.split_whitespace() {
        let n = term.chars().count();
        if n == 0 || n > chars.len() {
            continue;
        }
        let needle = term.to_lowercase();
        for pos in 0..=chars.len() - n {
            if chars[pos..pos + n]
                .iter()
                .collect::<String>()
                .to_lowercase()
                == needle
            {
                let start = pos.saturating_sub(50);
                let end = (pos + n + 100).min(chars.len());
                let mut out = String::new();
                out.extend(&chars[start..pos]);
                out.push_str("<mark>");
                out.extend(&chars[pos..pos + n]);
                out.push_str("</mark>");
                out.extend(&chars[pos + n..end]);
                return Some(out);
            }
        }
    }
    let mut out: String = chars.iter().take(150).collect();
    if chars.len() > 150 {
        out.push_str("...");
    }
    Some(out)
}

fn semantic_ranks(
    searcher: &Searcher,
    semantic_results: &[(i64, f32)],
) -> Result<HashMap<DocAddress, usize>> {
    let field = searcher.schema().get_field("conv_db_id")?;
    let ranks: HashMap<_, _> = semantic_results
        .iter()
        .enumerate()
        .map(|(rank, &(id, _))| (id as u64, rank + 1))
        .collect();
    let query = TermSetQuery::new(ranks.keys().map(|&id| Term::from_field_u64(field, id)));
    let mut by_address = HashMap::new();
    for address in searcher.search(&query, &DocSetCollector)? {
        let doc: tantivy::TantivyDocument = searcher.doc(address)?;
        if let Some(rank) = doc
            .get_first(field)
            .and_then(|value| value.as_u64())
            .and_then(|id| ranks.get(&id))
        {
            by_address.insert(address, *rank);
        }
    }
    Ok(by_address)
}

/// Semantic neighbors boost keyword matches; they do not bypass the keyword
/// query or its filters. A tie retains the original lexical order.
fn rrf_fusion(docs: &mut [(Score, DocAddress)], semantic: &HashMap<DocAddress, usize>, k: u32) {
    let reciprocal = |rank| 1.0 / (k as f32 + rank as f32);
    for (rank, (score, address)) in docs.iter_mut().enumerate() {
        *score = reciprocal(rank + 1);
        if let Some(rank) = semantic.get(address) {
            *score += reciprocal(*rank);
        }
    }
    docs.sort_by(|a, b| b.0.total_cmp(&a.0));
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;
    use std::path::PathBuf;
    use tempfile::TempDir;

    // ── RankingMode ────────────────────────────────────────

    #[test]
    fn test_ranking_mode_as_str() {
        assert_eq!(RankingMode::RecentHeavy.as_str(), "recent");
        assert_eq!(RankingMode::Balanced.as_str(), "balanced");
        assert_eq!(RankingMode::Relevance.as_str(), "relevance");
        assert_eq!(RankingMode::Newest.as_str(), "newest");
        assert_eq!(RankingMode::Oldest.as_str(), "oldest");
    }

    #[test]
    fn test_ranking_mode_from_str() {
        assert_eq!(
            RankingMode::from_str("recent"),
            Some(RankingMode::RecentHeavy)
        );
        assert_eq!(
            RankingMode::from_str("balanced"),
            Some(RankingMode::Balanced)
        );
        assert_eq!(
            RankingMode::from_str("relevance"),
            Some(RankingMode::Relevance)
        );
        assert_eq!(RankingMode::from_str("newest"), Some(RankingMode::Newest));
        assert_eq!(RankingMode::from_str("oldest"), Some(RankingMode::Oldest));
        assert_eq!(RankingMode::from_str("NEWEST"), Some(RankingMode::Newest));
        assert_eq!(RankingMode::from_str("unknown"), None);
    }

    #[test]
    fn test_ranking_mode_blend_scores() {
        let bm25 = 1.0;
        let recency = 0.5;

        // RecentHeavy: 0.3 * 1.0 + 0.7 * 0.5 = 0.65
        let score = RankingMode::RecentHeavy.blend_scores(bm25, recency);
        assert!((score - 0.65).abs() < 0.001);

        // Balanced: 0.5 * 1.0 + 0.5 * 0.5 = 0.75
        let score = RankingMode::Balanced.blend_scores(bm25, recency);
        assert!((score - 0.75).abs() < 0.001);

        // Relevance: 0.8 * 1.0 + 0.2 * 0.5 = 0.9
        let score = RankingMode::Relevance.blend_scores(bm25, recency);
        assert!((score - 0.9).abs() < 0.001);

        // Newest: pure recency
        let score = RankingMode::Newest.blend_scores(bm25, recency);
        assert!((score - 0.5).abs() < 0.001);

        // Oldest: negated recency
        let score = RankingMode::Oldest.blend_scores(bm25, recency);
        assert!((score - (-0.5)).abs() < 0.001);
    }

    // ── SearchQuery defaults ──────────────────────────────

    #[test]
    fn test_search_query_defaults() {
        let q = SearchQuery::default();
        assert_eq!(q.text, "");
        assert!(q.agent_filter.is_none());
        assert!(q.workspace_filter.is_none());
        assert!(q.since.is_none());
        assert!(q.until.is_none());
        assert_eq!(q.limit, 20);
        assert_eq!(q.offset, 0);
        assert_eq!(q.ranking, RankingMode::RecentHeavy);
        assert_eq!(q.rrf_k, 60);
    }

    // ── calculate_recency_score ───────────────────────────

    #[test]
    fn test_recency_score_now() {
        let now = chrono::Utc::now().timestamp_millis();
        let score = calculate_recency_score(now, now);
        assert!(score > 0.99); // Just now → ~1.0
    }

    #[test]
    fn test_recency_score_old() {
        let now = chrono::Utc::now().timestamp_millis();
        let old = now - (400 * 24 * 60 * 60 * 1000);
        let score = calculate_recency_score(old, now);
        assert!(score <= 0.0); // Over 365 days → 0
    }

    #[test]
    fn test_recency_score_half_year() {
        let now = chrono::Utc::now().timestamp_millis();
        let half_year = now - (182 * 24 * 60 * 60 * 1000);
        let score = calculate_recency_score(half_year, now);
        assert!(score > 0.4 && score < 0.6); // ~0.5
    }

    // ── generate_snippet ──────────────────────────────────

    #[test]
    fn test_generate_snippet_match() {
        let preview = "This is a test of the authentication middleware for our app.";
        let snippet = generate_snippet(preview, "authentication").unwrap();
        assert!(snippet.contains("<mark>"));
    }

    #[test]
    fn test_generate_snippet_no_match() {
        let preview = "This is a test preview that is quite long and contains many words to demonstrate truncation behavior.";
        let snippet = generate_snippet(preview, "zzzznonexistent");
        assert!(snippet.is_some()); // Falls back to first part of preview
    }

    #[test]
    fn test_generate_snippet_empty_query() {
        let snippet = generate_snippet("some preview", "");
        assert!(snippet.is_none());
    }

    #[test]
    fn test_generate_snippet_short_preview() {
        let snippet = generate_snippet("short", "short").unwrap();
        assert!(snippet.contains("<mark>"));
    }

    // ── rrf_fusion ────────────────────────────────────────

    #[test]
    fn test_rrf_fusion_keyword_only() {
        let first = DocAddress::new(0, 1);
        let second = DocAddress::new(0, 2);
        let mut docs = [(1.0, first), (0.8, second)];
        rrf_fusion(&mut docs, &HashMap::new(), 60);
        assert_eq!(docs, [(1.0 / 61.0, first), (1.0 / 62.0, second)]);
    }

    #[test]
    fn test_rrf_fusion_overlapping() {
        let lexical_only = DocAddress::new(0, 1);
        let shared = DocAddress::new(0, 2);
        let semantic_only = DocAddress::new(0, 3);
        let mut docs = [(1.0, lexical_only), (0.8, shared)];
        rrf_fusion(
            &mut docs,
            &HashMap::from([(shared, 1), (semantic_only, 2)]),
            60,
        );
        assert_eq!(
            docs,
            [
                (1.0 / 62.0 + 1.0 / 61.0, shared),
                (1.0 / 61.0, lexical_only)
            ]
        );
    }

    #[test]
    fn test_rrf_fusion_k_parameter() {
        let doc = DocAddress::new(0, 1);
        let mut docs = [(1.0, doc)];
        rrf_fusion(&mut docs, &HashMap::new(), 10);
        assert_eq!(docs, [(1.0 / 11.0, doc)]);
    }

    // ── execute (integration with Tantivy) ────────────────

    #[test]
    fn test_execute_empty_index() {
        let temp_dir = TempDir::new().unwrap();
        let index = TantivyIndex::open_or_create(temp_dir.path()).unwrap();

        let query = SearchQuery {
            text: "test query".to_string(),
            ..Default::default()
        };

        let results = execute(&query, &index).unwrap();
        assert_eq!(results.total_hits, 0);
        assert!(results.hits.is_empty());
    }

    #[test]
    fn test_execute_find_document() {
        let temp_dir = TempDir::new().unwrap();
        let mut index = TantivyIndex::open_or_create(temp_dir.path()).unwrap();
        index.start_writer().unwrap();

        let conv = crate::model::Conversation {
            agent: Agent::ClaudeCode,
            external_id: Some("s1".to_string()),
            title: Some("Authentication middleware".to_string()),
            workspace: Some(PathBuf::from("/home/user/project")),
            source_path: PathBuf::from("/test/session.jsonl"),
            source_files: vec![],
            source_fingerprint: "fp".to_string(),
            started_at: Some(1705312800000),
            ended_at: Some(1705312900000),
            messages: vec![crate::model::Message {
                idx: 0,
                role: crate::model::Role::User,
                content: "Help me build authentication middleware".to_string(),
                timestamp: Some(1705312800000),
                model: None,
            }],
            usage: vec![],
            metadata: Default::default(),
            links: vec![],
            host: crate::model::default_host(),
            logical_source_key: None,
            source_digests: Vec::new(),
        };

        index.add_conversation(&conv, 1).unwrap();
        index.commit().unwrap();

        // Search should find it
        let query = SearchQuery {
            text: "authentication".to_string(),
            ..Default::default()
        };
        let results = execute(&query, &index).unwrap();
        assert!(results.total_hits >= 1);
        assert_eq!(results.hits[0].conversation_id, 1);
        assert_eq!(results.hits[0].agent, Agent::ClaudeCode);
    }

    #[test]
    fn test_execute_matches_underscore_identifier_as_adjacent_tokens() {
        let temp_dir = TempDir::new().unwrap();
        let mut index = TantivyIndex::open_or_create(temp_dir.path()).unwrap();
        index.start_writer().unwrap();

        let make_conversation = |title: &str, source: &str| crate::model::Conversation {
            agent: Agent::PiAgent,
            external_id: None,
            title: Some(title.to_string()),
            workspace: None,
            source_path: PathBuf::from(source),
            source_files: vec![],
            source_fingerprint: source.to_string(),
            started_at: Some(1705312800000),
            ended_at: None,
            messages: vec![],
            usage: vec![],
            metadata: Default::default(),
            links: vec![],
            host: crate::model::default_host(),
            logical_source_key: None,
            source_digests: Vec::new(),
        };

        index
            .add_conversation(
                &make_conversation(
                    "Crew task t_mrmy2fpm3jzp finalization",
                    "/test/matching.jsonl",
                ),
                1,
            )
            .unwrap();
        index
            .add_conversation(
                &make_conversation(
                    "Crew task t-mrmy2fpm3jzp used another separator",
                    "/test/separator-equivalent.jsonl",
                ),
                2,
            )
            .unwrap();
        index
            .add_conversation(
                &make_conversation(
                    "The t stage mentions mrmy2fpm3jzp elsewhere",
                    "/test/non-adjacent.jsonl",
                ),
                3,
            )
            .unwrap();
        index
            .add_conversation(
                &make_conversation("Task mrmy2fpm3jzp", "/test/suffix-only.jsonl"),
                4,
            )
            .unwrap();
        index.commit().unwrap();

        let typed_identifier = SearchQuery {
            text: "t_mrmy2fpm3jzp".to_string(),
            ..Default::default()
        };
        let results = execute(&typed_identifier, &index).unwrap();

        assert_eq!(results.total_hits, 2);
        let matched_ids: HashSet<i64> = results
            .hits
            .iter()
            .map(|result| result.conversation_id)
            .collect();
        assert_eq!(matched_ids, HashSet::from([1, 2]));

        // Preserve the existing ability to search the distinctive component.
        let suffix = SearchQuery {
            text: "mrmy2fpm3jzp".to_string(),
            ..Default::default()
        };
        assert_eq!(execute(&suffix, &index).unwrap().total_hits, 4);
    }

    #[test]
    fn test_execute_agent_filter() {
        let temp_dir = TempDir::new().unwrap();
        let mut index = TantivyIndex::open_or_create(temp_dir.path()).unwrap();
        index.start_writer().unwrap();

        // Add Claude conversation
        let conv1 = crate::model::Conversation {
            agent: Agent::ClaudeCode,
            external_id: None,
            title: Some("Claude auth".to_string()),
            workspace: None,
            source_path: PathBuf::from("/test/claude.jsonl"),
            source_files: vec![],
            source_fingerprint: "fp1".to_string(),
            started_at: Some(1705312800000),
            ended_at: None,
            messages: vec![crate::model::Message {
                idx: 0,
                role: crate::model::Role::User,
                content: "auth middleware help".to_string(),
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
        index.add_conversation(&conv1, 1).unwrap();

        // Add Codex conversation
        let conv2 = crate::model::Conversation {
            agent: Agent::Codex,
            external_id: None,
            title: Some("Codex auth".to_string()),
            workspace: None,
            source_path: PathBuf::from("/test/codex.jsonl"),
            source_files: vec![],
            source_fingerprint: "fp2".to_string(),
            started_at: Some(1705312800000),
            ended_at: None,
            messages: vec![crate::model::Message {
                idx: 0,
                role: crate::model::Role::User,
                content: "auth middleware help".to_string(),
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
        index.add_conversation(&conv2, 2).unwrap();
        index.commit().unwrap();

        // Filter by agent
        let query = SearchQuery {
            text: "auth".to_string(),
            agent_filter: Some(Agent::ClaudeCode),
            ..Default::default()
        };
        let results = execute(&query, &index).unwrap();
        assert_eq!(results.hits.len(), 1);
        assert_eq!(results.hits[0].agent, Agent::ClaudeCode);
    }

    #[test]
    fn test_execute_all_query() {
        let temp_dir = TempDir::new().unwrap();
        let mut index = TantivyIndex::open_or_create(temp_dir.path()).unwrap();
        index.start_writer().unwrap();

        let conv = crate::model::Conversation {
            agent: Agent::OpenCode,
            external_id: None,
            title: Some("Some title".to_string()),
            workspace: None,
            source_path: PathBuf::from("/test/oc.jsonl"),
            source_files: vec![],
            source_fingerprint: "fp".to_string(),
            started_at: Some(1705312800000),
            ended_at: None,
            messages: vec![crate::model::Message {
                idx: 0,
                role: crate::model::Role::User,
                content: "test content".to_string(),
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
        index.add_conversation(&conv, 1).unwrap();
        index.commit().unwrap();

        // Empty text → match all
        let query = SearchQuery::default();
        let results = execute(&query, &index).unwrap();
        assert_eq!(results.total_hits, 1);
    }

    #[test]
    fn test_execute_since_filter() {
        let temp_dir = TempDir::new().unwrap();
        let mut index = TantivyIndex::open_or_create(temp_dir.path()).unwrap();
        index.start_writer().unwrap();

        // Old conversation
        let conv = crate::model::Conversation {
            agent: Agent::ClaudeCode,
            external_id: None,
            title: Some("Old conv".to_string()),
            workspace: None,
            source_path: PathBuf::from("/test/old.jsonl"),
            source_files: vec![],
            source_fingerprint: "fp".to_string(),
            started_at: Some(1000), // Very old
            ended_at: None,
            messages: vec![crate::model::Message {
                idx: 0,
                role: crate::model::Role::User,
                content: "old conversation".to_string(),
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
        index.add_conversation(&conv, 1).unwrap();
        index.commit().unwrap();

        // Search with since filter that should exclude it
        let query = SearchQuery {
            text: "conversation".to_string(),
            since: Some(1705000000000), // Recent
            ..Default::default()
        };
        let results = execute(&query, &index).unwrap();
        assert!(results.hits.is_empty());
        assert_eq!(results.total_hits, 0);
    }

    #[test]
    fn test_execute_empty_query_returns_newest_first() {
        // Regression: default "browse" view (no text query) used to return an
        // arbitrary 50-doc window because TopDocs ranked by uniform BM25 score.
        // It must now sort by `created_at` descending globally.
        let temp_dir = TempDir::new().unwrap();
        let mut index = TantivyIndex::open_or_create(temp_dir.path()).unwrap();
        index.start_writer().unwrap();

        // Insert 100 conversations with monotonically increasing timestamps.
        // The newest should be db_id = 100.
        for i in 1..=100i64 {
            let conv = crate::model::Conversation {
                agent: Agent::ClaudeCode,
                external_id: None,
                title: Some(format!("Conv {}", i)),
                workspace: None,
                source_path: PathBuf::from(format!("/test/c{}.jsonl", i)),
                source_files: vec![],
                source_fingerprint: format!("fp{}", i),
                started_at: Some(1_700_000_000_000 + i * 1000),
                ended_at: None,
                messages: vec![crate::model::Message {
                    idx: 0,
                    role: crate::model::Role::User,
                    content: format!("body {}", i),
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
            index.add_conversation(&conv, i).unwrap();
        }
        index.commit().unwrap();

        // Default ranking is RecentHeavy; empty text query should still
        // return the newest docs globally, not an arbitrary 50.
        let query = SearchQuery {
            limit: 5,
            ..Default::default()
        };
        let results = execute(&query, &index).unwrap();
        assert_eq!(results.total_hits, 100);
        assert_eq!(results.hits.len(), 5);
        let ids: Vec<i64> = results.hits.iter().map(|h| h.conversation_id).collect();
        assert_eq!(ids, vec![100, 99, 98, 97, 96]);
    }

    #[test]
    fn test_execute_timing() {
        let temp_dir = TempDir::new().unwrap();
        let index = TantivyIndex::open_or_create(temp_dir.path()).unwrap();

        let query = SearchQuery {
            text: "test".to_string(),
            ..Default::default()
        };
        let results = execute(&query, &index).unwrap();
        assert!(results.query_time_ms < 5000); // Should be fast
    }
}
