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
    assert!(result.hits.iter().all(|h| h.linked_thread.is_none()));
    let global = fixture.search(&SearchQuery::default(), &[]);
    assert_eq!(global.hits.len(), 6);
    assert!(global.hits.iter().all(|h| h.linked_thread.is_none()));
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
