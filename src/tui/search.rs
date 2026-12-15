use std::path::PathBuf;
use std::sync::Arc;
use std::sync::mpsc::{Receiver, Sender, channel};
use std::thread;

use crate::search::index::TantivyIndex;
use crate::search::{SearchQuery, SearchResults, query};
use crate::storage::Storage;

/// Request for background search
pub struct SearchRequest {
    pub query: SearchQuery,
    pub generation: u64,
}

/// Response from background search
pub struct SearchResponse {
    pub results: SearchResults,
    pub generation: u64,
}

/// Background search thread handle
pub struct SearchThread {
    sender: Sender<SearchRequest>,
    receiver: Receiver<SearchResponse>,
}

impl SearchThread {
    pub fn new(index: Arc<TantivyIndex>, db_path: PathBuf) -> Self {
        let (req_sender, req_receiver): (Sender<SearchRequest>, Receiver<SearchRequest>) =
            channel();
        let (resp_sender, resp_receiver): (Sender<SearchResponse>, Receiver<SearchResponse>) =
            channel();

        thread::spawn(move || {
            let storage = Storage::open_read_only(&db_path).unwrap_or_else(|e| {
                tracing::error!("Could not open search database read-only: {e}");
                None
            });
            while let Ok(request) = req_receiver.recv() {
                let results = match storage.as_ref() {
                    Some(storage) => {
                        query::execute_ranked(&request.query, &index, Some(storage), &[])
                    }
                    None => query::execute(&request.query, &index),
                }
                .unwrap_or_else(|e| {
                    tracing::error!("Search error: {}", e);
                    SearchResults {
                        hits: vec![],
                        total_hits: 0,
                        query_time_ms: 0,
                    }
                });

                // Send response (ignore errors if receiver dropped)
                let _ = resp_sender.send(SearchResponse {
                    results,
                    generation: request.generation,
                });
            }
        });

        Self {
            sender: req_sender,
            receiver: resp_receiver,
        }
    }

    pub fn search(&self, query: SearchQuery, generation: u64) {
        let _ = self.sender.send(SearchRequest { query, generation });
    }

    pub fn try_recv(&self) -> Option<SearchResponse> {
        self.receiver.try_recv().ok()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::search::grouped_tests::{Fixture, pair};
    use std::time::Duration;

    #[test]
    fn background_search_groups_provider_matches() {
        let mut fixture = Fixture::new();
        let (owner, provider) = pair(1);
        fixture.add(&owner);
        let provider_id = fixture.add(&provider);
        fixture.index.commit().unwrap();

        let thread = SearchThread::new(Arc::new(fixture.index.clone()), fixture.db_path());
        let query = SearchQuery {
            text: "provider".into(),
            ..Default::default()
        };
        thread.search(query, 3);
        let response = thread
            .receiver
            .recv_timeout(Duration::from_secs(5))
            .unwrap();
        assert_eq!(response.generation, 3);
        assert_eq!(response.results.total_hits, 1);
        let hit = &response.results.hits[0];
        assert_eq!(hit.conversation_id, provider_id);
        assert_eq!(hit.title, owner.title);
        assert_eq!(
            hit.match_label().as_deref(),
            Some("matched in opencode ses_1")
        );
        assert_eq!(
            hit.snippet.as_deref(),
            Some("[user] needle from <mark>provider</mark>")
        );
    }
}
