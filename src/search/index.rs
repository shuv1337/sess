use std::fs;
use std::path::Path;

use anyhow::{Context, Result};
use tantivy::{
    Index, IndexReader, IndexWriter, ReloadPolicy, TantivyDocument as Document, Term,
    merge_policy::LogMergePolicy,
    schema::{FAST, INDEXED, STORED, STRING, Schema, TEXT},
};

use crate::model::Conversation;
use crate::storage::ConversationRow;

/// Indexing arena for the single writer thread. One thread keeps writer
/// memory bounded and makes each commit produce at most one new segment.
const WRITER_HEAP_BYTES: usize = 50_000_000;
const WRITER_THREADS: usize = 1;
/// A segment whose deleted-document ratio exceeds this is rewritten by the
/// next merge, so replaced copies of re-indexed conversations (whose
/// documents store their whole transcript) are eventually reclaimed.
const DELETED_DOCS_RATIO_BEFORE_MERGE: f32 = 0.25;

fn merge_policy() -> LogMergePolicy {
    let mut policy = LogMergePolicy::default();
    policy.set_del_docs_ratio_before_merge(DELETED_DOCS_RATIO_BEFORE_MERGE);
    policy
}

/// Tantivy search index
pub struct TantivyIndex {
    index: Index,
    schema: Schema,
    writer: Option<IndexWriter>,
    /// Whether the writer holds operations that the next commit must persist.
    pending: bool,
    reader: IndexReader,

    // Field handles
    field_agent: tantivy::schema::Field,
    field_host: Option<tantivy::schema::Field>,
    field_workspace: tantivy::schema::Field,
    field_source_path: tantivy::schema::Field,
    field_title: tantivy::schema::Field,
    field_content: tantivy::schema::Field,
    field_preview: tantivy::schema::Field,
    field_created_at: tantivy::schema::Field,
    field_conv_db_id: tantivy::schema::Field,
}

impl Clone for TantivyIndex {
    fn clone(&self) -> Self {
        // Create new reader for the clone
        let reader = self
            .index
            .reader_builder()
            .reload_policy(ReloadPolicy::OnCommitWithDelay)
            .try_into()
            .expect("Failed to clone reader");

        // IMPORTANT: Reload the reader to ensure it sees existing index data.
        // The OnCommitWithDelay policy only reloads on FUTURE commits,
        // so we must manually reload to see data that was committed before
        // this reader was created.
        reader.reload().expect("Failed to reload reader");

        Self {
            index: self.index.clone(),
            schema: self.schema.clone(),
            writer: None, // Writer cannot be cloned
            pending: false,
            reader,
            field_agent: self.field_agent,
            field_host: self.field_host,
            field_workspace: self.field_workspace,
            field_source_path: self.field_source_path,
            field_title: self.field_title,
            field_content: self.field_content,
            field_preview: self.field_preview,
            field_created_at: self.field_created_at,
            field_conv_db_id: self.field_conv_db_id,
        }
    }
}

impl TantivyIndex {
    pub fn open_existing_read_only(path: &Path) -> Result<Self> {
        let index = Index::open(tantivy::directory::MmapDirectory::open(path)?)?;
        let schema = index.schema();
        anyhow::ensure!(
            path.join("schema_hash.json").is_file(),
            "missing schema hash"
        );
        anyhow::ensure!(
            fs::read_to_string(path.join("schema_hash.json"))? == schema_hash(&schema),
            "schema mismatch"
        );

        let field_agent = schema.get_field("agent")?;
        let field_host = schema.get_field("host").ok();
        let field_workspace = schema.get_field("workspace")?;
        let field_source_path = schema.get_field("source_path")?;
        let field_title = schema.get_field("title")?;
        let field_content = schema.get_field("content")?;
        let field_preview = schema.get_field("preview")?;
        let field_created_at = schema.get_field("created_at")?;
        let field_conv_db_id = schema.get_field("conv_db_id")?;

        let reader = index
            .reader_builder()
            .reload_policy(ReloadPolicy::Manual)
            .try_into()?;

        // Reload reader to ensure we see any existing index data
        reader.reload()?;

        Ok(Self {
            index,
            schema,
            writer: None,
            pending: false,
            reader,
            field_agent,
            field_host,
            field_workspace,
            field_source_path,
            field_title,
            field_content,
            field_preview,
            field_created_at,
            field_conv_db_id,
        })
    }

    pub fn open_or_create(path: &Path) -> Result<Self> {
        fs::create_dir_all(path)?;

        let schema = build_schema();

        // Check for schema hash file
        let hash_path = path.join("schema_hash.json");
        let current_hash = schema_hash(&schema);

        let needs_rebuild = if hash_path.exists() {
            let stored_hash = fs::read_to_string(&hash_path).unwrap_or_default();
            stored_hash != current_hash
        } else {
            true
        };

        if needs_rebuild && path.join("meta.json").exists() {
            tracing::info!("Schema changed, rebuilding Tantivy index");
            fs::remove_dir_all(path)?;
            fs::create_dir_all(path)?;
        }

        let index = Index::open_or_create(
            tantivy::directory::MmapDirectory::open(path)?,
            schema.clone(),
        )?;

        // Write schema hash
        fs::write(hash_path, current_hash)?;

        let field_agent = schema.get_field("agent")?;
        let field_host = Some(schema.get_field("host")?);
        let field_workspace = schema.get_field("workspace")?;
        let field_source_path = schema.get_field("source_path")?;
        let field_title = schema.get_field("title")?;
        let field_content = schema.get_field("content")?;
        let field_preview = schema.get_field("preview")?;
        let field_created_at = schema.get_field("created_at")?;
        let field_conv_db_id = schema.get_field("conv_db_id")?;

        let reader = index
            .reader_builder()
            .reload_policy(ReloadPolicy::OnCommitWithDelay)
            .try_into()?;

        // Reload reader to ensure we see any existing index data
        reader.reload()?;

        Ok(Self {
            index,
            schema,
            writer: None,
            pending: false,
            reader,
            field_agent,
            field_host,
            field_workspace,
            field_source_path,
            field_title,
            field_content,
            field_preview,
            field_created_at,
            field_conv_db_id,
        })
    }

    /// Acquire the index writer (and with it Tantivy's cross-process writer
    /// lock, which serializes indexing commands). An idle writer allocates no
    /// indexing arena and creates no segment files.
    pub fn start_writer(&mut self) -> Result<()> {
        if self.writer.is_none() {
            let writer: IndexWriter = self
                .index
                .writer_with_num_threads(WRITER_THREADS, WRITER_HEAP_BYTES)?;
            writer.set_merge_policy(Box::new(merge_policy()));
            self.writer = Some(writer);
        }
        Ok(())
    }

    fn writer_mut(&mut self) -> Result<&mut IndexWriter> {
        self.start_writer()?;
        self.writer.as_mut().context("Writer not started")
    }

    pub fn add_conversation(&mut self, conv: &Conversation, db_id: i64) -> Result<()> {
        // Create new document using the new Document API
        let mut doc = Document::default();

        doc.add_text(self.field_agent, conv.agent.slug());
        if let Some(field_host) = self.field_host {
            doc.add_text(field_host, &conv.host);
        }

        // Always index the workspace field ("" when unknown) so scoped
        // queries can positively match missing-workspace conversations.
        let workspace = conv
            .workspace
            .as_ref()
            .map(|w| w.to_string_lossy().into_owned())
            .unwrap_or_default();
        doc.add_text(self.field_workspace, &workspace);

        doc.add_text(self.field_source_path, conv.source_path.to_string_lossy());

        let title = conv.derive_title();
        doc.add_text(self.field_title, &title);

        let full_text = conv.full_text();
        doc.add_text(self.field_content, &full_text);

        let preview = conv.preview();
        doc.add_text(self.field_preview, &preview);

        let created_at = conv.started_at.unwrap_or(0);
        doc.add_i64(self.field_created_at, created_at);

        doc.add_u64(self.field_conv_db_id, db_id as u64);

        // Replace any existing document for this conversation.
        self.remove_conversation(db_id)?;
        self.writer_mut()?.add_document(doc)?;

        Ok(())
    }

    pub fn remove_conversation(&mut self, db_id: i64) -> Result<()> {
        let term = Term::from_field_u64(self.field_conv_db_id, db_id as u64);
        self.writer_mut()?.delete_term(term);
        self.pending = true;
        Ok(())
    }

    /// Batch-delete conversations from the index by their SQLite IDs.
    ///
    /// Caller is responsible for calling [`Self::commit`] afterwards so the
    /// reader can see the change. Starts the writer if it has not been started
    /// yet so background refresh paths can call this without separate setup.
    pub fn delete_conversations(&mut self, ids: &[i64]) -> Result<()> {
        if ids.is_empty() {
            return Ok(());
        }
        let field = self.field_conv_db_id;
        let writer = self.writer_mut()?;
        for id in ids {
            writer.delete_term(Term::from_field_u64(field, *id as u64));
        }
        self.pending = true;
        Ok(())
    }

    /// Reload the search reader so subsequent searches see the latest commit.
    pub fn reload_reader(&self) -> Result<()> {
        self.reader.reload()?;
        Ok(())
    }

    /// Whether uncommitted additions or deletions are queued.
    pub fn has_pending_changes(&self) -> bool {
        self.pending
    }

    /// Persist queued additions and deletions. A writer with nothing queued
    /// does not commit: an empty commit would still rewrite `meta.json` and
    /// schedule merges for a run that changed nothing.
    pub fn commit(&mut self) -> Result<()> {
        if !self.pending {
            return Ok(());
        }
        if let Some(ref mut writer) = self.writer {
            writer.commit()?;
            self.pending = false;
            self.reader.reload()?;
        }
        Ok(())
    }

    pub(crate) fn rollback(&mut self) -> Result<()> {
        if let Some(ref mut writer) = self.writer {
            writer.rollback()?;
            // Rolling back replaces the writer's segment updater, and with it
            // the merge policy.
            writer.set_merge_policy(Box::new(merge_policy()));
        }
        self.pending = false;
        Ok(())
    }

    /// Release the writer after letting the merges its commits scheduled
    /// finish. Dropping an `IndexWriter` aborts in-flight merges, so a
    /// short-lived `sess index` process that only dropped it would add a
    /// segment per run and never merge them, leaving replaced documents on
    /// disk forever. Uncommitted operations are discarded, never committed.
    pub fn close_writer(&mut self) -> Result<()> {
        let Some(writer) = self.writer.take() else {
            return Ok(());
        };
        self.pending = false;
        let started = std::time::Instant::now();
        writer.wait_merging_threads()?;
        let elapsed_ms = started.elapsed().as_millis() as u64;
        self.reader.reload()?;
        let segments = self.segment_count().unwrap_or(0);
        if elapsed_ms >= 1_000 {
            tracing::info!(segments, elapsed_ms, "Finished Tantivy segment merges");
        } else {
            tracing::debug!(segments, elapsed_ms, "Finished Tantivy segment merges");
        }
        Ok(())
    }

    /// Number of committed segments, for diagnostics and tests.
    pub fn segment_count(&self) -> Result<usize> {
        Ok(self.index.searchable_segment_ids()?.len())
    }

    pub fn reader(&self) -> &IndexReader {
        &self.reader
    }

    pub fn doc_count(&self) -> Result<usize> {
        let searcher = self.reader.searcher();
        Ok(searcher.num_docs() as usize)
    }

    pub fn schema(&self) -> &Schema {
        &self.schema
    }

    /// Rebuild the entire index from SQLite conversations
    pub fn rebuild_from_sqlite(
        &mut self,
        conversations: &[(ConversationRow, String)], // (row, full_text)
    ) -> Result<()> {
        self.begin_rebuild()?;
        for (row, full_text) in conversations {
            self.add_row(row, full_text)?;
        }
        self.commit()
    }

    /// Queue the deletion of every document, starting a rebuild that
    /// [`Self::add_row`] fills and [`Self::commit`] publishes atomically.
    pub fn begin_rebuild(&mut self) -> Result<()> {
        self.writer_mut()?.delete_all_documents()?;
        self.pending = true;
        Ok(())
    }

    /// Add one stored conversation's document during a rebuild.
    pub fn add_row(&mut self, row: &ConversationRow, full_text: &str) -> Result<()> {
        let mut doc = Document::default();

        doc.add_text(self.field_agent, row.agent.slug());
        if let Some(field_host) = self.field_host {
            doc.add_text(field_host, &row.host);
        }

        doc.add_text(self.field_workspace, row.workspace.as_deref().unwrap_or(""));

        doc.add_text(self.field_source_path, &row.source_path);

        let title = row.title.clone().unwrap_or_else(|| "Untitled".to_string());
        doc.add_text(self.field_title, &title);
        doc.add_text(self.field_content, full_text);

        // Truncate on a char boundary; a byte slice panics on multi-byte
        // UTF-8 (e.g. curly quotes) in real transcripts.
        let preview = if full_text.len() > 300 {
            let mut end = 300;
            while !full_text.is_char_boundary(end) {
                end -= 1;
            }
            format!("{}...", &full_text[..end])
        } else {
            full_text.to_string()
        };
        doc.add_text(self.field_preview, &preview);

        let created_at = row.started_at.unwrap_or(0);
        doc.add_i64(self.field_created_at, created_at);

        doc.add_u64(self.field_conv_db_id, row.id as u64);

        self.writer_mut()?.add_document(doc)?;
        self.pending = true;
        Ok(())
    }
}

impl Drop for TantivyIndex {
    fn drop(&mut self) {
        if let Err(error) = self.close_writer() {
            tracing::warn!(error = %format!("{error:#}"), "Could not finish Tantivy merges");
        }
    }
}

fn build_schema() -> Schema {
    let mut builder = Schema::builder();

    builder.add_text_field("agent", STRING | STORED);
    builder.add_text_field("host", STRING | STORED);
    builder.add_text_field("workspace", STRING | STORED);
    builder.add_text_field("source_path", STORED);
    builder.add_text_field("title", TEXT | STORED);
    builder.add_text_field("content", TEXT | STORED);
    builder.add_text_field("preview", STORED);
    builder.add_i64_field("created_at", INDEXED | STORED | FAST);
    builder.add_u64_field("conv_db_id", INDEXED | STORED);

    builder.build()
}

fn schema_hash(schema: &Schema) -> String {
    use serde::Serialize;

    #[derive(Serialize)]
    struct FieldInfo {
        name: String,
        type_: String,
    }

    let fields: Vec<FieldInfo> = schema
        .fields()
        .map(|(field, _)| {
            let entry = schema.get_field_entry(field);
            FieldInfo {
                name: entry.name().to_string(),
                type_: format!("{:?}", entry.field_type()),
            }
        })
        .collect();

    let json = serde_json::to_string(&fields).unwrap();
    blake3::hash(json.as_bytes()).to_hex()[..16].to_string()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;
    use tempfile::TempDir;

    #[test]
    fn read_only_open_accepts_v6_schema_without_host() {
        let temp = TempDir::new().unwrap();
        let mut builder = Schema::builder();
        builder.add_text_field("agent", STRING | STORED);
        builder.add_text_field("workspace", STRING | STORED);
        builder.add_text_field("source_path", STORED);
        builder.add_text_field("title", TEXT | STORED);
        builder.add_text_field("content", TEXT | STORED);
        builder.add_text_field("preview", STORED);
        builder.add_i64_field("created_at", INDEXED | STORED | FAST);
        builder.add_u64_field("conv_db_id", INDEXED | STORED);
        let schema = builder.build();
        let _index = Index::create_in_dir(temp.path(), schema.clone()).unwrap();
        fs::write(temp.path().join("schema_hash.json"), schema_hash(&schema)).unwrap();
        let before = fs::read(temp.path().join("schema_hash.json")).unwrap();
        let opened = TantivyIndex::open_existing_read_only(temp.path()).unwrap();
        assert!(opened.field_host.is_none());
        assert_eq!(
            before,
            fs::read(temp.path().join("schema_hash.json")).unwrap()
        );
    }

    fn create_test_conversation() -> Conversation {
        Conversation {
            agent: crate::model::Agent::ClaudeCode,
            external_id: Some("test-123".to_string()),
            title: Some("Test Conversation".to_string()),
            workspace: Some(PathBuf::from("/test/workspace")),
            source_path: PathBuf::from("/test/session.jsonl"),
            source_files: vec![],
            source_fingerprint: "abc123".to_string(),
            started_at: Some(1000),
            ended_at: Some(2000),
            messages: vec![crate::model::Message {
                idx: 0,
                role: crate::model::Role::User,
                content: "Hello world".to_string(),
                timestamp: Some(1000),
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
    fn test_index_basic() {
        let temp_dir = TempDir::new().unwrap();
        let mut index = TantivyIndex::open_or_create(temp_dir.path()).unwrap();

        index.start_writer().unwrap();

        let conv = create_test_conversation();
        index.add_conversation(&conv, 1).unwrap();
        index.commit().unwrap();

        let count = index.doc_count().unwrap();
        assert_eq!(count, 1);
    }

    #[test]
    fn test_index_upsert() {
        let temp_dir = TempDir::new().unwrap();
        let mut index = TantivyIndex::open_or_create(temp_dir.path()).unwrap();

        index.start_writer().unwrap();

        let mut conv = create_test_conversation();
        index.add_conversation(&conv, 1).unwrap();
        index.commit().unwrap();

        // Update same conversation
        conv.messages[0].content = "Updated content".to_string();
        index.add_conversation(&conv, 1).unwrap();
        index.commit().unwrap();

        let count = index.doc_count().unwrap();
        assert_eq!(count, 1);
    }

    #[test]
    fn test_index_multiple_documents() {
        let temp_dir = TempDir::new().unwrap();
        let mut index = TantivyIndex::open_or_create(temp_dir.path()).unwrap();
        index.start_writer().unwrap();

        for i in 0..5 {
            let mut conv = create_test_conversation();
            conv.source_path = PathBuf::from(format!("/test/{}.jsonl", i));
            index.add_conversation(&conv, i as i64).unwrap();
        }
        index.commit().unwrap();

        assert_eq!(index.doc_count().unwrap(), 5);
    }

    #[test]
    fn test_index_remove_conversation() {
        let temp_dir = TempDir::new().unwrap();
        let mut index = TantivyIndex::open_or_create(temp_dir.path()).unwrap();
        index.start_writer().unwrap();

        let conv = create_test_conversation();
        index.add_conversation(&conv, 1).unwrap();
        index.commit().unwrap();
        assert_eq!(index.doc_count().unwrap(), 1);

        index.remove_conversation(1).unwrap();
        index.commit().unwrap();
        assert_eq!(index.doc_count().unwrap(), 0);
    }

    #[test]
    fn delete_conversations_removes_multiple_docs_with_single_commit() {
        let temp_dir = TempDir::new().unwrap();
        let mut index = TantivyIndex::open_or_create(temp_dir.path()).unwrap();
        index.start_writer().unwrap();
        for i in 1..=5 {
            let mut conv = create_test_conversation();
            conv.source_path = PathBuf::from(format!("/test/{}.jsonl", i));
            index.add_conversation(&conv, i).unwrap();
        }
        index.commit().unwrap();
        assert_eq!(index.doc_count().unwrap(), 5);

        index.delete_conversations(&[2, 4]).unwrap();
        index.commit().unwrap();
        assert_eq!(index.doc_count().unwrap(), 3);
    }

    #[test]
    fn delete_conversations_noop_on_empty_input() {
        let temp_dir = TempDir::new().unwrap();
        let mut index = TantivyIndex::open_or_create(temp_dir.path()).unwrap();
        // Note: writer not started — must still succeed.
        index.delete_conversations(&[]).unwrap();
    }

    #[test]
    fn test_index_remove_nonexistent() {
        let temp_dir = TempDir::new().unwrap();
        let mut index = TantivyIndex::open_or_create(temp_dir.path()).unwrap();
        index.start_writer().unwrap();

        // Removing nonexistent should not fail
        index.remove_conversation(999).unwrap();
        index.commit().unwrap();
        assert_eq!(index.doc_count().unwrap(), 0);
    }

    #[test]
    fn test_index_reopen() {
        let temp_dir = TempDir::new().unwrap();

        // Create and populate
        {
            let mut index = TantivyIndex::open_or_create(temp_dir.path()).unwrap();
            index.start_writer().unwrap();
            let conv = create_test_conversation();
            index.add_conversation(&conv, 1).unwrap();
            index.commit().unwrap();
        }

        // Reopen and verify
        {
            let index = TantivyIndex::open_or_create(temp_dir.path()).unwrap();
            assert_eq!(index.doc_count().unwrap(), 1);
        }
    }

    #[test]
    fn test_index_clone() {
        let temp_dir = TempDir::new().unwrap();
        let mut index = TantivyIndex::open_or_create(temp_dir.path()).unwrap();
        index.start_writer().unwrap();

        let conv = create_test_conversation();
        index.add_conversation(&conv, 1).unwrap();
        index.commit().unwrap();

        let cloned = index.clone();
        assert_eq!(cloned.doc_count().unwrap(), 1);
        assert!(cloned.writer.is_none()); // Clone has no writer
    }

    #[test]
    fn test_index_rebuild_from_sqlite() {
        let temp_dir = TempDir::new().unwrap();
        let mut index = TantivyIndex::open_or_create(temp_dir.path()).unwrap();
        index.start_writer().unwrap();
        index
            .add_conversation(&create_test_conversation(), 99)
            .unwrap();
        index.commit().unwrap();
        drop(index);
        // Reopen without a writer: rebuild must acquire one and clear the
        // stale document rather than appending to it.
        let mut index = TantivyIndex::open_or_create(temp_dir.path()).unwrap();

        let rows = vec![
            (
                ConversationRow {
                    id: 1,
                    agent: crate::model::Agent::ClaudeCode,
                    external_id: Some("s1".to_string()),
                    title: Some("Test".to_string()),
                    workspace: Some("/test".to_string()),
                    source_path: "/test/s1.jsonl".to_string(),
                    host: "shuvdev".to_string(),
                    logical_source_key: "/test/s1.jsonl".to_string(),
                    started_at: Some(1000),
                    ended_at: Some(2000),
                    source_fingerprint: "fp1".to_string(),
                    logical_session_id: Some("s1".to_string()),
                    parent_external_id: None,
                    record_kind: "top_level".to_string(),
                    is_synthetic: false,
                },
                "[user] Hello\n[assistant] World".to_string(),
            ),
            (
                ConversationRow {
                    id: 2,
                    agent: crate::model::Agent::Codex,
                    external_id: None,
                    title: None,
                    workspace: None,
                    source_path: "/test/s2.jsonl".to_string(),
                    host: "local".to_string(),
                    logical_source_key: "/test/s2.jsonl".to_string(),
                    started_at: None,
                    ended_at: None,
                    source_fingerprint: "fp2".to_string(),
                    logical_session_id: None,
                    parent_external_id: None,
                    record_kind: "top_level".to_string(),
                    is_synthetic: false,
                },
                "[user] Code review".to_string(),
            ),
        ];

        index.rebuild_from_sqlite(&rows).unwrap();
        assert_eq!(index.doc_count().unwrap(), 2);

        let query = crate::search::SearchQuery {
            host_filter: Some("shuvdev".to_string()),
            ..Default::default()
        };
        let hits = crate::search::query::execute(&query, &index).unwrap().hits;
        assert_eq!(
            hits.iter()
                .map(|hit| (hit.conversation_id, hit.host.as_str()))
                .collect::<Vec<_>>(),
            [(1, "shuvdev")]
        );
    }

    #[test]
    fn test_schema_is_consistent() {
        let temp_dir = TempDir::new().unwrap();
        let index = TantivyIndex::open_or_create(temp_dir.path()).unwrap();
        let schema = index.schema();

        // Verify all expected fields exist
        assert!(schema.get_field("agent").is_ok());
        assert!(schema.get_field("host").is_ok());
        assert!(schema.get_field("workspace").is_ok());
        assert!(schema.get_field("source_path").is_ok());
        assert!(schema.get_field("title").is_ok());
        assert!(schema.get_field("content").is_ok());
        assert!(schema.get_field("preview").is_ok());
        assert!(schema.get_field("created_at").is_ok());
        assert!(schema.get_field("conv_db_id").is_ok());
    }

    #[test]
    fn test_start_writer_idempotent() {
        let temp_dir = TempDir::new().unwrap();
        let mut index = TantivyIndex::open_or_create(temp_dir.path()).unwrap();

        index.start_writer().unwrap();
        index.start_writer().unwrap(); // Second call should be a no-op
    }

    #[test]
    fn add_without_started_writer_starts_it() {
        let temp_dir = TempDir::new().unwrap();
        let mut index = TantivyIndex::open_or_create(temp_dir.path()).unwrap();
        // Don't start writer: the first change acquires it.
        index
            .add_conversation(&create_test_conversation(), 1)
            .unwrap();
        index.commit().unwrap();
        assert_eq!(index.doc_count().unwrap(), 1);
    }

    fn directory_listing(path: &Path) -> Vec<(String, Vec<u8>)> {
        let mut files = fs::read_dir(path)
            .unwrap()
            .map(|entry| {
                let entry = entry.unwrap();
                let name = entry.file_name().to_string_lossy().into_owned();
                // The lock files are created and removed around each writer.
                let contents = if name.ends_with(".json") {
                    fs::read(entry.path()).unwrap()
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

    fn conversation_numbered(index: usize) -> Conversation {
        let mut conv = create_test_conversation();
        conv.source_path = PathBuf::from(format!("/test/{index}.jsonl"));
        conv
    }

    #[test]
    fn commit_without_changes_leaves_the_index_untouched() {
        let temp_dir = TempDir::new().unwrap();
        let mut index = TantivyIndex::open_or_create(temp_dir.path()).unwrap();
        index
            .add_conversation(&create_test_conversation(), 1)
            .unwrap();
        index.commit().unwrap();
        index.close_writer().unwrap();
        let before = directory_listing(temp_dir.path());

        // A run that changes nothing: writer acquired, committed, released.
        index.start_writer().unwrap();
        assert!(!index.has_pending_changes());
        index.commit().unwrap();
        index.close_writer().unwrap();
        index.delete_conversations(&[]).unwrap();
        index.commit().unwrap();
        drop(index);

        assert_eq!(directory_listing(temp_dir.path()), before);
    }

    #[test]
    fn periodic_short_lived_writers_merge_small_segments() {
        let temp_dir = TempDir::new().unwrap();
        // Each iteration mimics one `sess index` process: open, re-index one
        // long-lived conversation plus a new one, commit, drop.
        for run in 0..24 {
            let mut index = TantivyIndex::open_or_create(temp_dir.path()).unwrap();
            index.start_writer().unwrap();
            let mut updated = create_test_conversation();
            updated.messages[0].content = format!("revision {run}");
            index.add_conversation(&updated, 1).unwrap();
            index
                .add_conversation(&conversation_numbered(run + 100), run as i64 + 100)
                .unwrap();
            index.commit().unwrap();
        }

        let index = TantivyIndex::open_or_create(temp_dir.path()).unwrap();
        assert_eq!(index.doc_count().unwrap(), 25);
        let segments = index.segment_count().unwrap();
        assert!(
            segments < 8,
            "dropping each writer must let its merges finish; found {segments} segments"
        );
        let searcher = index.reader().searcher();
        let deleted = searcher
            .segment_readers()
            .iter()
            .map(|segment| segment.num_deleted_docs())
            .sum::<u32>();
        assert!(
            deleted < 8,
            "merges must reclaim replaced documents; {deleted} remain"
        );
    }

    #[test]
    fn heavily_deleted_segment_is_rewritten() {
        let temp_dir = TempDir::new().unwrap();
        let mut index = TantivyIndex::open_or_create(temp_dir.path()).unwrap();
        for id in 0..8 {
            index
                .add_conversation(&conversation_numbered(id), id as i64)
                .unwrap();
        }
        index.commit().unwrap();
        index.close_writer().unwrap();
        assert_eq!(index.segment_count().unwrap(), 1);

        index.delete_conversations(&[0, 1, 2]).unwrap();
        index.commit().unwrap();
        index.close_writer().unwrap();

        let searcher = index.reader().searcher();
        assert_eq!(searcher.num_docs(), 5);
        let max_doc = searcher
            .segment_readers()
            .iter()
            .map(|segment| segment.max_doc())
            .sum::<u32>();
        assert_eq!(max_doc, 5, "a segment past the delete ratio is expunged");
    }

    #[test]
    fn close_writer_discards_uncommitted_changes_and_releases_the_lock() {
        let temp_dir = TempDir::new().unwrap();
        let mut index = TantivyIndex::open_or_create(temp_dir.path()).unwrap();
        index
            .add_conversation(&create_test_conversation(), 1)
            .unwrap();
        index.close_writer().unwrap();
        assert!(!index.has_pending_changes());
        assert_eq!(index.doc_count().unwrap(), 0);

        // The lock is free for another writer.
        let mut other = TantivyIndex::open_or_create(temp_dir.path()).unwrap();
        other.start_writer().unwrap();
    }

    #[test]
    fn rollback_keeps_the_merge_policy() {
        let temp_dir = TempDir::new().unwrap();
        let mut index = TantivyIndex::open_or_create(temp_dir.path()).unwrap();
        index
            .add_conversation(&create_test_conversation(), 1)
            .unwrap();
        index.rollback().unwrap();
        assert!(!index.has_pending_changes());
        let policy = format!("{:?}", index.writer.as_ref().unwrap().get_merge_policy());
        assert!(
            policy.contains("del_docs_ratio_before_merge: 0.25"),
            "{policy}"
        );
    }
}
