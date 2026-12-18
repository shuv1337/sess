# sess project guidance

## Architecture

- Rust 2024 CLI/TUI (`sess`) for indexing and searching coding-agent transcripts.
- Connectors in `src/connectors/` normalize source records into `Conversation`/`Message`.
- SQLite is the source of truth; Tantivy is a derived search index. `src/indexer.rs` must keep both consistent.
- Supported sources: Antigravity (summary titles/previews, CLI chunks, and per-turn planner usage from `brain/<id>/.system_generated/logs/transcript.jsonl`), Claude Code (incl. s2code-relocated homes), Codex CLI, Cursor, Factory Droid, Hermes, Oh My Pi,
  OpenCode, Pi Agent-compatible layouts, Prime Agent, and shuvlr.

## Connector conventions

- Preserve source paths and use source fingerprints for idempotent upserts.
- When a parser change alters normalized output for existing files, bump its `Connector::parser_revision()` and include that revision in its source fingerprint. This triggers one unfiltered migration scan and guarantees upserts do not skip old rows.
- Codex CLI active and archived rollouts live under `$CODEX_HOME/{sessions,archived_sessions}` (default `~/.codex`). Modern rollout timestamps are RFC 3339 strings; use `model::parse_timestamp` rather than numeric-only parsing.
- Claude Code `source_path` is the transcript's canonical path, so symlinked or re-spelled roots (`CLAUDE_CONFIG_DIR`, `S2CODE_HOME`, s2code manifests) never index one file twice; subagent files keep their own paths.
- Antigravity reads WAL-mode summary databases from a private temp copy so SQLite never creates `-wal`/`-shm` files beside the source. Never open a changing source database with `immutable=1`.
- Connectors read ambient env (`CLAUDE_CONFIG_DIR`, `CODEX_HOME`, `S2CODE_HOME`, Pi/OpenCode overrides) only in `new()`. Source-home constructors (`for_view`, `with_homes`) must never consult env or the process home; `tests/source_home_and_receipts.rs` guards this with canaries.
- Source-home rows are keyed by archive-relative `home/...`/`ext/<id>/...` paths; any read outside the view or a backing root is refused and leaves the host's agent scan incomplete.
- Keep connector scan telemetry structured with agent, root, discovered/parsed counts, and parse errors.

## Validation

```bash
cargo test
cargo clippy --all-targets --all-features
cargo fmt -- --check
```

The repository currently emits pre-existing compiler and Clippy warnings; do not mix unrelated warning cleanup into focused changes. Formatting checks and all-target Clippy complete successfully despite those warnings.

## Operations

- Build: `cargo build --release`
- ONNX Runtime is loaded dynamically through FastEmbed's `ort-load-dynamic` feature. On Linux it resolves `libonnxruntime.so` at semantic initialization, avoiding startup-time ELF symbol-version coupling to a particular distro package release.
- `sess` is project-scoped by default: inside a git/jj repo, `search`, `stats`, `usage`, and the TUI only cover sessions whose workspace is in that repo (worktrees unify; missing workspaces stay visible). Use `-g`/`--all` for the global view; explicit `--workspace` overrides scope.
- Full re-index: `sess --no-semantic index --full`
- Inspect detection/stats: `sess agents --json`; `sess stats --json`
- Default index data is under the platform local-data directory, commonly `~/.local/share/sess` on Linux.
