# sess

Indexes coding-agent transcripts. SQLite is the source of truth; the Tantivy index is derived from it, so changes in `src/indexer.rs` must keep the two consistent.

- If a change alters a connector's normalized output for existing files, bump that connector's `parser_revision()` (it is part of the source fingerprint), so old rows are re-migrated.
- Parse timestamps with `model::parse_timestamp`. It is shared by every connector: a fix for one connector belongs in that connector, not in the shared parser.
- Finish with what CI runs: `cargo fmt --all -- --check`, `cargo clippy --all-targets --all-features`, `cargo test --locked`. Existing warnings are known; keep unrelated cleanup out of focused changes.
- Inside a git repo, `sess` only shows that repo's sessions. For manual checks use `--data-dir <tmp>` and `-g`.
