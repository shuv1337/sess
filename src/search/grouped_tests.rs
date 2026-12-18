use std::collections::HashSet;
use std::path::PathBuf;

use tempfile::TempDir;

use super::{RankingMode, SearchQuery, SearchResults, TantivyIndex, query};
use crate::model::{Agent, Conversation, Message, Role, normalize_native_id};
use crate::storage::Storage;

pub(crate) struct Fixture {
    dir: TempDir,
    storage: Storage,
    pub(crate) index: TantivyIndex,
}

impl Fixture {
    pub(crate) fn new() -> Self {
        let dir = TempDir::new().unwrap();
        let storage = Storage::new(&dir.path().join("sess.db")).unwrap();
        let mut index = TantivyIndex::open_or_create(&dir.path().join("tantivy")).unwrap();
        index.start_writer().unwrap();
        Self {
            dir,
            storage,
            index,
        }
    }

    pub(crate) fn db_path(&self) -> PathBuf {
        self.dir.path().join("sess.db")
    }

    pub(crate) fn add(&mut self, conv: &Conversation) -> i64 {
        let id = self
            .storage
            .upsert_conversation(conv)
            .unwrap()
            .conversation_id;
        self.index.add_conversation(conv, id).unwrap();
        id
    }

    fn search(&self, query_spec: &SearchQuery, semantic: &[(i64, f32)]) -> SearchResults {
        query::execute_ranked(query_spec, &self.index, Some(&self.storage), semantic).unwrap()
    }
}

pub(crate) fn pair(n: i64) -> (Conversation, Conversation) {
    let provider = conversation(Agent::OpenCode, &format!("ses_{n}"), "provider", n * 10 + 1);
    let mut owner = conversation(Agent::S2Code, &format!("thread-{n}"), "owner", n * 10);
    owner.links = vec![normalize_native_id("opencode", provider.external_id.as_deref()).unwrap()];
    (owner, provider)
}

fn conversation(agent: Agent, external_id: &str, body: &str, started_at: i64) -> Conversation {
    Conversation {
        agent,
        external_id: Some(external_id.to_string()),
        title: Some(format!("{external_id} title")),
        workspace: Some(PathBuf::from("/project")),
        source_path: PathBuf::from(format!("/transcripts/{external_id}.jsonl")),
        source_files: vec![],
        source_fingerprint: external_id.to_string(),
        started_at: Some(started_at),
        ended_at: None,
        messages: vec![Message {
            idx: 0,
            role: Role::User,
            content: format!("needle from {body}"),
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

#[test]
fn groups_before_offset_and_limit() {
    let mut fixture = Fixture::new();
    let mut provider_ids = Vec::new();
    for n in 1..=25 {
        let (owner, provider) = pair(n);
        fixture.add(&owner);
        provider_ids.push(fixture.add(&provider));
    }
    fixture.index.commit().unwrap();
    provider_ids.reverse();

    let mut query = SearchQuery {
        text: "needle".into(),
        ranking: RankingMode::Newest,
        ..Default::default()
    };
    let result = fixture.search(&query, &[]);
    assert_eq!(result.total_hits, 50);
    assert_eq!(result.hits.len(), 20);
    assert_eq!(
        result
            .hits
            .iter()
            .map(|h| h.conversation_id)
            .collect::<Vec<_>>(),
        provider_ids[..20]
    );
    assert_eq!(
        result
            .hits
            .iter()
            .map(|h| h.linked_thread.as_ref().unwrap().conversation_id)
            .collect::<HashSet<_>>()
            .len(),
        20
    );

    query.offset = 20;
    let next = fixture.search(&query, &[]);
    assert_eq!(
        next.hits
            .iter()
            .map(|h| h.conversation_id)
            .collect::<Vec<_>>(),
        provider_ids[20..]
    );
}

#[test]
fn changing_fetch_windows_does_not_repeat_pages() {
    let mut fixture = Fixture::new();
    let day = 86_400_000;
    let now = chrono::Utc::now().timestamp_millis();
    let mut providers = Vec::new();
    for n in 1..=50 {
        let (mut owner, mut provider) = pair(n);
        let age_days = if n <= 30 {
            // These older docs lead in raw BM25, but lose to recency.
            if n < 30 {
                owner.title = Some("needle thread".into());
                provider.title = Some("needle transcript".into());
            }
            450 - n
        } else {
            (50 - n) * 2
        };
        let started_at = now - age_days * day;
        owner.started_at = Some(started_at - day);
        provider.started_at = Some(started_at);
        fixture.add(&owner);
        providers.push(fixture.add(&provider));
    }
    fixture.index.commit().unwrap();

    // This neighbor ranks below either initial lexical window; its boost
    // should still affect the first page and stay fixed when paging.
    let semantic = [(providers[29], 0.99)];
    for agent_filter in [None, Some(Agent::OpenCode)] {
        for neighbors in [&[][..], &semantic[..]] {
            let ids = |offset, limit| {
                let query = SearchQuery {
                    text: "needle".into(),
                    offset,
                    limit,
                    agent_filter,
                    ..Default::default()
                };
                fixture
                    .search(&query, neighbors)
                    .hits
                    .into_iter()
                    .map(|hit| hit.conversation_id)
                    .collect::<Vec<_>>()
            };
            let first = ids(0, 20);
            assert_eq!(
                first[0],
                if neighbors.is_empty() {
                    providers[49]
                } else {
                    semantic[0].0
                }
            );
            let combined = [first, ids(20, 20)].concat();
            assert_eq!(combined.len(), 40);
            assert_eq!(combined.iter().collect::<HashSet<_>>().len(), 40);
            assert_eq!(combined, ids(0, 40));
        }
    }
}

#[test]
fn short_grouped_window_expands_to_find_more_hits() {
    let mut fixture = Fixture::new();
    let (mut owner, _) = pair(1);
    owner.links.clear();
    let mut providers = Vec::new();
    for n in 1..=60 {
        let (thread, provider) = pair(n);
        owner.links.extend(thread.links);
        providers.push(provider);
    }
    let owner_id = fixture.add(&owner);
    for provider in &providers {
        fixture.add(provider);
    }
    let other_id = fixture.add(&conversation(Agent::Codex, "other", "unrelated", 0));
    fixture.index.commit().unwrap();

    let query = SearchQuery {
        limit: 2,
        ranking: RankingMode::Newest,
        ..Default::default()
    };
    let result = fixture.search(&query, &[]);
    assert_eq!(result.total_hits, 62);
    assert_eq!(result.hits.len(), 2);
    assert_eq!(
        result.hits[0]
            .linked_thread
            .as_ref()
            .unwrap()
            .conversation_id,
        owner_id
    );
    assert_eq!(result.hits[1].conversation_id, other_id);
}

#[test]
fn out_of_scope_owner_is_not_adopted() {
    let mut fixture = Fixture::new();
    let (mut owner, provider) = pair(1);
    owner.workspace = Some(PathBuf::from("/project-sibling"));
    fixture.add(&owner);
    let provider_id = fixture.add(&provider);
    fixture.index.commit().unwrap();

    for query in [
        SearchQuery {
            scope_roots: Some(vec!["/project/".into()]),
            ..Default::default()
        },
        SearchQuery {
            workspace_filter: Some("/project".into()),
            ..Default::default()
        },
        SearchQuery {
            since: provider.started_at,
            ..Default::default()
        },
    ] {
        let result = fixture.search(&query, &[]);
        assert_eq!(result.total_hits, 1);
        let hit = &result.hits[0];
        assert_eq!(hit.conversation_id, provider_id);
        assert_eq!(hit.title, provider.title);
        assert!(hit.linked_thread.is_none());
    }

    // Check the other inclusive date bound with the newer member as owner.
    let (mut newer_owner, older_provider) = pair(2);
    newer_owner.started_at = Some(22);
    fixture.add(&newer_owner);
    let older_id = fixture.add(&older_provider);
    fixture.index.commit().unwrap();
    let query = SearchQuery {
        since: Some(21),
        until: Some(21),
        ..Default::default()
    };
    let result = fixture.search(&query, &[]);
    assert_eq!(result.hits[0].conversation_id, older_id);
    assert!(result.hits[0].linked_thread.is_none());
}

#[test]
fn ambiguous_claimants_and_providers_stay_separate() {
    let mut fixture = Fixture::new();
    let (owner, provider) = pair(1);
    let (mut rival, _) = pair(2);
    rival.links.clone_from(&owner.links);
    rival.workspace = Some(PathBuf::from("/elsewhere"));
    fixture.add(&owner);
    fixture.add(&rival);
    fixture.add(&provider);

    let (owner, provider) = pair(3);
    let mut duplicate = provider.clone();
    duplicate.source_path.set_extension("backup");
    duplicate.workspace = Some(PathBuf::from("/elsewhere"));
    fixture.add(&owner);
    fixture.add(&provider);
    fixture.add(&duplicate);
    fixture.index.commit().unwrap();

    let query = SearchQuery {
        scope_roots: Some(vec!["/project".into()]),
        ..Default::default()
    };
    let result = fixture.search(&query, &[]);
    assert_eq!(result.hits.len(), 4);
    let global = fixture.search(&SearchQuery::default(), &[]);
    assert_eq!(global.hits.len(), 6);
    for hit in global.hits {
        if hit.agent == Agent::S2Code {
            let thread = hit.linked_thread.unwrap();
            assert_eq!(thread.conversation_id, hit.conversation_id);
            assert!(thread.provider_links.is_empty());
        } else {
            assert!(hit.linked_thread.is_none());
        }
    }
}

#[test]
fn owner_reports_only_verified_outgoing_links() {
    let mut fixture = Fixture::new();
    let (mut owner, unique) = pair(1);
    let (rival, contested) = pair(2);
    let (_, duplicate) = pair(3);
    let mut copy = duplicate.clone();
    copy.source_path.set_extension("backup");
    owner.links.extend(rival.links.clone());
    owner
        .links
        .push(normalize_native_id("opencode", duplicate.external_id.as_deref()).unwrap());
    owner.messages[0].content = "ownermatch".into();
    let owner_id = fixture.add(&owner);
    fixture.add(&rival);
    let unique_id = fixture.add(&unique);
    fixture.add(&contested);
    fixture.add(&duplicate);
    fixture.add(&copy);
    fixture.index.commit().unwrap();

    for (text, winner, matched) in [("ownermatch", owner_id, false), ("ses_1", unique_id, true)] {
        let query = SearchQuery {
            text: text.into(),
            ..Default::default()
        };
        let result = fixture.search(&query, &[]);
        assert_eq!(result.hits.len(), 1);
        assert_eq!(result.hits[0].conversation_id, winner);
        assert_eq!(result.hits[0].matched_provider().is_some(), matched);
        let json =
            serde_json::to_value(crate::cli::SearchOutput::from_results(result, text)).unwrap();
        let hit = &json["hits"][0];
        assert_eq!(hit["s2code_conversation_id"], owner_id);
        assert_eq!(hit["s2code_thread_id"], "thread-1");
        assert_eq!(
            hit["provider_links"],
            serde_json::json!([{"agent": "opencode", "external_id": "ses_1"}])
        );
    }
}

#[test]
fn hybrid_ranks_members_before_grouping_and_pagination() {
    let mut fixture = Fixture::new();
    let (owner, provider) = pair(1);
    let owner_id = fixture.add(&owner);
    let provider_id = fixture.add(&provider);
    let other_id = fixture.add(&conversation(Agent::Codex, "other", "unrelated", 100));
    fixture.index.commit().unwrap();

    let mut query = SearchQuery {
        text: "needle".into(),
        ranking: RankingMode::Newest,
        limit: 1,
        ..Default::default()
    };
    let neighbors = [(owner_id, 0.98), (provider_id, 0.95)];
    assert_eq!(
        fixture.search(&query, &[]).hits[0].conversation_id,
        other_id
    );
    let result = fixture.search(&query, &neighbors);
    assert_eq!(result.total_hits, 3);
    assert_eq!(result.hits[0].conversation_id, owner_id);
    assert!(result.hits[0].matched_provider().is_none());
    assert_eq!(
        result.hits[0].snippet.as_deref(),
        Some("[user] <mark>needle</mark> from owner")
    );
    query.offset = 1;
    assert_eq!(
        fixture.search(&query, &neighbors).hits[0].conversation_id,
        other_id
    );
}

fn on_host(mut conv: Conversation, host: &str) -> Conversation {
    conv.host = host.to_string();
    conv
}

#[test]
fn identical_threads_on_two_hosts_group_only_within_their_host() {
    let mut fixture = Fixture::new();
    let mut owners = Vec::new();
    let mut providers = Vec::new();
    for host in ["shuvdev", "shuvbot"] {
        let (owner, provider) = pair(1);
        owners.push(fixture.add(&on_host(owner, host)));
        providers.push(fixture.add(&on_host(provider, host)));
    }
    fixture.index.commit().unwrap();

    let query = SearchQuery {
        text: "provider".into(),
        ranking: RankingMode::Newest,
        ..Default::default()
    };
    let result = fixture.search(&query, &[]);
    let mut grouped: Vec<_> = result
        .hits
        .iter()
        .map(|hit| {
            let thread = hit
                .linked_thread
                .as_ref()
                .expect("each host verifies its own link");
            (
                hit.host.clone(),
                hit.conversation_id,
                thread.conversation_id,
            )
        })
        .collect();
    grouped.sort();
    assert_eq!(
        grouped,
        [
            ("shuvbot".to_string(), providers[1], owners[1]),
            ("shuvdev".to_string(), providers[0], owners[0]),
        ]
    );

    let shuvbot_only = SearchQuery {
        host_filter: Some("shuvbot".into()),
        ..query
    };
    let result = fixture.search(&shuvbot_only, &[]);
    assert_eq!(result.total_hits, 1);
    assert_eq!(result.hits[0].conversation_id, providers[1]);
    assert_eq!(
        result.hits[0]
            .linked_thread
            .as_ref()
            .unwrap()
            .conversation_id,
        owners[1]
    );
}

#[test]
fn a_thread_on_one_host_never_claims_a_provider_on_another() {
    let mut fixture = Fixture::new();
    let (owner, provider) = pair(1);
    fixture.add(&on_host(owner, "shuvdev"));
    let provider_id = fixture.add(&on_host(provider, "shuvbot"));
    fixture.index.commit().unwrap();

    let result = fixture.search(
        &SearchQuery {
            text: "provider".into(),
            ..Default::default()
        },
        &[],
    );
    assert_eq!(result.hits.len(), 1);
    assert_eq!(result.hits[0].conversation_id, provider_id);
    assert!(result.hits[0].linked_thread.is_none());
}

#[test]
fn host_filter_applies_before_ranking_and_limit() {
    let mut fixture = Fixture::new();
    for n in 0..30 {
        let conv = conversation(Agent::Codex, &format!("dev-{n}"), "shared", 10_000 + n);
        fixture.add(&on_host(conv, "shuvdev"));
    }
    let mut older = Vec::new();
    for n in 0..5 {
        let conv = conversation(Agent::Codex, &format!("bot-{n}"), "shared", 100 + n);
        older.push(fixture.add(&on_host(conv, "shuvbot")));
    }
    fixture.index.commit().unwrap();

    for semantic in [&[][..], &[(older[0], 0.9)][..]] {
        let result = fixture.search(
            &SearchQuery {
                text: "shared".into(),
                host_filter: Some("shuvbot".into()),
                ranking: RankingMode::Newest,
                limit: 5,
                ..Default::default()
            },
            semantic,
        );
        assert_eq!(result.total_hits, 5);
        let mut ids: Vec<_> = result.hits.iter().map(|hit| hit.conversation_id).collect();
        ids.sort_unstable();
        assert_eq!(ids, older);
        assert!(result.hits.iter().all(|hit| hit.host == "shuvbot"));
    }
}
