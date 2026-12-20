# sess

> Search coding-agent transcripts from one local index.

`sess` is a local-first Rust CLI and terminal UI for people who work across
Antigravity, Claude Code, Codex CLI, Cursor, Factory Droid, Hermes Agent, Oh My Pi, OpenCode, Pi Agent,
Prime Agent, and shuvlr sessions. It normalizes local
transcripts into SQLite, derives a Tantivy keyword index, and can add optional
FastEmbed-powered semantic ranking.

## Quickstart

Build the binary, create a local index without downloading the embedding model,
and run a JSON search:

```bash
cargo build --release
./target/release/sess --no-semantic index --full
./target/release/sess --no-auto-index search "auth middleware" --json --limit 20
```

The data directory defaults to your platform local-data directory plus `sess`
(for example, `~/.local/share/sess` on Linux). Pass `--data-dir <PATH>` to use
a different location.

## Usage

### Agent recall JSON

`sess-recall` reads one JSON request from stdin and writes one JSON response to
stdout. Its fixed commands are `sess-recall search --json` and
`sess-recall view --json`. Configure it with
`$XDG_CONFIG_HOME/sess/recall.toml` (or set `SESS_RECALL_CONFIG`):

```toml
backend = "local"
[local]
data_dir = "/home/user/.local/share/sess"
host = "my-machine"
```

An absent configuration selects the unavailable central backend. Local recall
requires a completed `sess redact --migrate` and an existing search index.
It opens SQLite and Tantivy read-only, including idle WAL-mode SQLite databases.
Hybrid search is unavailable until it can use a cached model without writes.

```sh
printf '%s\n' '{"query":"migration","projectPath":"/home/user/project"}' | sess-recall search --json
printf '%s\n' '{"corpus":"local","conversationId":"local:12","projectPath":"/home/user/project","offset":0,"limit":20}' | sess-recall view --json
```

Project scope is the default for both commands and requires an absolute
`projectPath`; use `"scope":"all"` to request the global corpus explicitly.
Errors are typed JSON on stdout with a nonzero exit status.

Run the built binary without a subcommand to open the interactive terminal UI.
It shows a query field, results, and the selected conversation's full message
stream.

![sess TUI showing a local search result and conversation detail](docs/images/tui-search.png)

Use the command help for the complete, generated interface:

```bash
./target/release/sess --help
```

### Common operations

```bash
./target/release/sess agents --json
./target/release/sess sources --json --exclude-agent hermes
./target/release/sess stats --json
./target/release/sess usage
```

`search` accepts agent, workspace, date, pagination, and ranking filters. Use
`--semantic` on a search to combine keyword results with embeddings when they
are available. `view` accepts either a conversation ID or its source path.
Search groups unambiguous links between s2code threads and provider transcripts
before applying `--offset` and `--limit`. A provider match shows the thread title
when the thread is in scope, while the result ID still opens the matching
transcript. `--agent` and `--no-group` disable grouping. The JSON `total_hits`
is the ungrouped Tantivy keyword count, including in hybrid mode.

`sources` lists every transcript file and SQLite store each connector would
read (with size, mtime and, for SQLite, the `-wal` mtime) without parsing
anything or touching the index; it is the input for archive transfer lists.

### Project scope

Running `sess` inside a git or jj repository scopes `search`, `stats`, `usage`,
and the TUI to sessions whose recorded workspace lives in that repository —
across every harness. Worktrees of the same repository count as one project,
and sessions with no recorded workspace stay visible. Outside a repository the
view is global. Pass `-g`/`--all` to ignore project scope, or press `Ctrl+G`
in the TUI to toggle it. An explicit `--workspace` filter always overrides the
implicit scope.

```bash
./target/release/sess search --help
./target/release/sess index --help
./target/release/sess stats --help
./target/release/sess agents --help
./target/release/sess view --help
./target/release/sess usage --help
```

### Usage analytics

`sess usage` summarizes provider-reported API calls, request attempts, and
tokens by harness, provider route/family, model ID/family, and provider-model
pair. The terminal report is the default; the same normalized report is
available as JSON or as a standalone, responsive HTML dashboard with inline
SVG charts and no remote assets.

```bash
# Terminal summary across all indexed usage
./target/release/sess usage

# Filters repeat within a dimension; --harness is an alias for --agent
./target/release/sess usage --harness codex --provider openai --since 30d

# Separate organic work, model variants, and task kinds
./target/release/sess usage --exclude-synthetic --variant high --task coding

# Machine-readable data or a shareable local visual report
./target/release/sess usage --bucket week --json
./target/release/sess usage --since 90d --html ./usage-report.html

# Opt in to the bundled, versioned public list-price estimator
./target/release/sess usage --estimate-list-costs
```

Usage rows are read from the original source stores during indexing. Existing
indexes receive a one-time connector migration scan so historical rows gain
usage data. Transcript records, logical sessions, usage records, represented
API calls, and failed/retried attempts are distinct metrics. Raw provider/model
values are retained while canonical families carry their inference provenance;
unknown buckets remain visible instead of being guessed away. Source coverage
also shows assistant-bearing transcript records that have no normalized usage.
Because those records cannot be filtered by provider/model/time, the source
coverage table is explicitly full-corpus, unfiltered, and pre-report-dedup; its
scope is machine-readable as `full_corpus_raw_pre_report_dedup`
(`host_corpus_raw_pre_report_dedup` when `--host` limits the corpus).

The report also separates source completeness from analytical quality. It
shows provider/model attribution, token-semantics provenance, component-total
reconciliation, and mismatch rates by both represented API calls and tokens.

Token totals remain source-reported when available. Fresh input, cache reads,
cache writes, output, and the reasoning subset are kept separate, and source
component totals are retained for reconciliation. Duplicate invocation IDs are
removed across copied/archived transcripts and the removed rows/tokens are
reported. Session/model aggregates contribute to all-time totals; a date range
includes an aggregate only when its complete interval is contained, and a trend
bucket receives it only when the interval fits that one bucket. Unallocated and
excluded tokens are disclosed rather than assigned invented timing.

Prompt cache health is reported in every format (`cache_health` in JSON, and a
`cache` block on each single-dimension breakdown row such as `by_harness` and
`by_model`; provider × model pairs do not carry one). Hit, write, and miss
rates are weighted by tokens over `input + cache read + cache write`; output
and reasoning are excluded and cache writes count as misses. Each transcript
record's single-call turns are walked in order: the first is a cold start, and
a later turn is a cache break when it writes at least 50,000 cache tokens or
reads at most 20% of a previous read of at least 50,000. Breaks and
model/provider switches are reported overall, per trend bucket, and for the
sessions, workspaces, and models with the most mid-session miss tokens; the
idle gap since the previous turn (`<5m`, `5m–1h`, `>1h`, unknown) splits the
overall and per-bucket figures. Provider, model, variant, task, and time
filters keep the preceding turn as context, so a selected turn is still
compared with the invocation that actually came before it.

Antigravity per-turn usage comes from each conversation's
`brain/<id>/.system_generated/logs/transcript.jsonl` planner responses.

Actual cost, source estimates, and the optional public-list estimate are
separate fields with explicit coverage. The bundled estimator only prices exact
first-party model matches when complete token components and an unambiguous
direct route are available. Known long-context tiers are applied; regional,
gateway, contract, batch, priority/flex, and ambiguous cache-write TTL cases
remain unpriced. Its versioned base-list output is a comparison aid, not a bill.
Provider/model coverage is reported both by represented API calls and by
tokens. `--top` limits attributed terminal and HTML rows while keeping Unknown
buckets visible; JSON contains every breakdown group and trend bucket. The one
exception is the cache-offender rankings (`cache_health.top_*`), which `--json`
also bounds by `--top` (Unknown kept) and whose full sizes are reported as
`cache_health.total_offending_*`. Extremely wide explicit
timelines omit zero-only gaps instead of truncating late usage and are marked as
sparse.

### Index behavior

`sess search`, `sess usage`, and the TUI create an initial index when needed,
then refresh a stale index by default after 15 minutes. Connector parser or
source-root changes trigger one migration scan even when the age threshold has
not elapsed. `--no-refresh` disables only the age-based refresh;
`--no-auto-index` disables automatic indexing entirely.
`--max-age` accepts values such as `5m`, `1h`, and `2h30m`.

Indexed conversations are kept when their source file or database row
disappears, because harnesses prune their own transcripts (Claude Code after
30 days, for example) and the index is often the last copy. The one exception
is a session that moved: when the same session ID and file name are indexed
under a path that still exists (Codex archiving or compressing a rollout), the
old row is removed. `sess config --stale-cleanup on` restores the previous
behaviour of deleting every row whose source is gone; `sess config` shows the
current setting for the data directory.

### Hosts

Every indexed conversation belongs to a host. A data directory stamps the
sessions it scans with its default host (`local` unless
`sess config --default-host <host>` changes it; changing it relabels the rows
the previous default host owned). The same source path can be indexed once per
host, and s2code thread/provider grouping never links across hosts.
`search --host`, `stats --host`, and `usage --host` (repeatable) restrict to one
or more hosts; the search filter applies before ranking, grouping, and
`--limit`. `sess view --host <host> --source <path>` opens one host's copy of a
source; a bare `sess view <path>` that matches several hosts asks for `--host`.
Stale cleanup only ever inspects rows from the default host.

`sess config --archive-mode on` marks an archive index: no row is ever deleted
because its source disappeared, moved-session cleanup is skipped, and stale
cleanup is turned off and cannot be turned back on until archive mode is off.

### Source homes (indexing other hosts)

A central index can read other machines' archived homes instead of its own.
`sess index --source-home HOST=DIR` (or `sess config --source-home HOST=DIR`;
repeatable, saved in the data directory) points at a host's view directory:
`home/` mirrors the sender's home, `ext/<id>/` holds roots that lived outside
it, and `.sess-meta/roots.json` (`sess-roots.v1`) records the sender's home and
those extra roots. `--backing-root HOST=DIR` names directories the view may
link into, such as the raw archive or a SQLite replica;
`sess config --remove-source-home HOST` stops indexing a host and keeps its
rows.

Once a source home is configured, indexing reads only the configured views.
No connector consults the hub's environment (`CLAUDE_CONFIG_DIR`, `CODEX_HOME`,
`S2CODE_HOME`, Pi and OpenCode overrides) or home directory, and Hermes is
never indexed from a view. Every read must stay inside the view or a backing
root both lexically and after resolving symlinks. A refused read
(`error="symlink_escape"`) leaves that host's agent scan incomplete, so it is
retried. Rows are keyed by archive-relative paths (`home/...` or
`ext/<id>/...`), so two hosts with identical paths or session IDs stay
separate, and a Codex `.jsonl.zst` rollout keeps its `.jsonl` key. Scan state
is tracked per host and agent, so an offline host keeps all of its rows. Each
indexed file's SHA-256 is recorded and folded into the fingerprint, so an edit
that keeps the size and mtime still re-indexes. `.clawdbot` sessions are
indexed only when `roots.json` registers them as a `pi_agent` extra root.
`sess view --host HOST --source PATH` accepts either the stored key or the
sender's original absolute path.

`sess index --host HOST --paths-from RECEIPTS.jsonl` re-indexes only the files
named by an archive receiver's `sess-receipt.v1` log past the host's saved
cursor. Only complete lines are read. Every file must match its receipt's
SHA-256. The cursor advances only after SQLite and Tantivy commit, and a
missing, changed, refused, or partially indexed file holds it in place.
Replaying a log is idempotent, and a replaced or truncated log restarts at
byte 0. A batch interrupted between its SQLite and Tantivy commits is replayed
on the next run, and that replay rewrites the search documents of its
unchanged rows too.

Use `index --full` to rescan all supported transcript roots, or combine it with
`--dry-run` to inspect the full prospective update without creating files,
running migrations, or mutating SQLite, Tantivy, or embeddings. Use `index
--rebuild` to derive Tantivy from the SQLite database without rescanning source
files. Full and rebuild are distinct modes, and rebuild and dry-run are
intentionally mutually exclusive.

### Redaction

Every connector result passes through the same deterministic redactor before
SQLite, Tantivy, or semantic embeddings receive it. Titles and message text are
covered, so derived search content and previews are covered too. Built-in rules
recognize bearer tokens, OpenAI- and GitHub-style tokens, AWS access keys and
secret-key assignments, PEM private keys, JWTs, and assignments whose key name
looks secret-bearing. Assignment rules see through ANSI color escapes in
captured terminal output, scan values under non-secret keys (such as
`token_url=...?client_secret=...`) for nested secrets, and redact quoted
`||`/`??` fallback literals. Matches become `***REDACTED:<type>***`; source
transcripts on disk are never modified.

After installing a version with new redaction rules, migrate retained rows whose
source no longer exists and rebuild Tantivy in one command:

```bash
# Read-only counts by redaction type
./target/release/sess --no-semantic redact --migrate --dry-run

# Transactional SQLite batches, embedding invalidation, Tantivy rebuild,
# and persisted migration completion state
./target/release/sess --no-semantic redact --migrate
```

`sess stats --json` reports `redaction.current`, the active version and
fingerprint, and the last completed migration timestamp. A changed built-in
version or extra-pattern file makes `current` false until the migration runs;
it also forces one unbounded connector scan and changes every connector source
fingerprint.

Optional site-specific rules live at
`$XDG_CONFIG_HOME/sess/redaction-patterns.txt` (normally
`~/.config/sess/redaction-patterns.txt`). The UTF-8 file contains one rule per
line as `TYPE<TAB>REGEX`; blank lines and lines beginning with `#` are ignored.
The complete regex match is replaced and `TYPE` may contain letters, numbers,
`_`, or `-`. Invalid UTF-8, malformed lines, or invalid regular expressions are
fatal startup errors rather than silently skipped rules. The exact file bytes
are hashed into the redactor and source fingerprints.
Removing or weakening an extra rule re-indexes source-backed rows under the
new weaker policy; source-less rows retain prior redaction markers. This is
deliberate: the file is the operator's current policy, not an append-only
ledger, so keep retired rules in it if earlier matches must stay redacted.

### Supported sources

| Source | Default location | Override |
|---|---|---|
| Claude Code | `~/.claude/projects` | — |
| Codex CLI | `~/.codex/sessions`, `~/.codex/archived_sessions` (`rollout-*.jsonl`, zstd-compressed `rollout-*.jsonl.zst`, legacy `.json`) | `CODEX_HOME` |
| Cursor (IDE agent, `cursor-agent`, Cursor SDK) | `~/.cursor/projects/*/agent-transcripts` (incl. `compaction/` segments); chat metadata from `~/.cursor/chats` | — |
| Factory Droid | `~/.factory/sessions` | — |
| Hermes Agent | `~/.hermes/state.db`, `~/.hermes/profiles/*/state.db` | `HERMES_HOME` |
| Oh My Pi | `~/.omp/agent` | — |
| OpenCode / shuvcode | `~/.local/share/opencode/storage`, `~/.local/share/opencode/*.db`, `~/.local/share/shuvcode/*.db` | `OPENCODE_STORAGE_ROOT`, `OPENCODE_DB` |
| Pi Agent and compatible layouts | `~/.pi/agent`, `~/.shuvpi/agent`, `~/.shuvhelm/pi-agent`, `~/.shuvhelm/mate`, `~/.local/share/shiv`, `~/.openclaw` | `SESS_PI_AGENT_DIRS`, `PI_CODING_AGENT_DIR`, `SHIV_AGENT_DIR`, `OPENCLAW_HOME` |
| Prime Agent | `~/.prime/agent` | — |
| shuvlr | `~/.shuvlr` | — |

`SESS_PI_AGENT_DIRS` accepts a platform path list (`:`-separated on Unix) for
additional Pi-compatible agent roots. The legacy single-root
`PI_CODING_AGENT_DIR` remains supported. Both are additive: they do not hide
the personal Pi root, Codex external-runtime Pi root, or the standard shuvhelm
fleet and mate roots.

Factory Droid, Oh My Pi, Prime Agent, and shuvlr use the Pi-family JSONL parser
but retain distinct agent identities in search and usage output. Oh My Pi files
whose session IDs already exist in the standard Pi roots are skipped to avoid
indexing copied sessions twice.

OpenCode discovery reads both legacy file storage and every top-level SQLite
store, including `session`, `session_v2`, late-v1, and v2/shuvcode layouts, and merges duplicate sessions
deterministically. Rows whose parent session cannot be found are excluded by
default; set `SESS_OPENCODE_RECOVER_ORPHANS=1` for a deliberate recovery scan
that indexes those rows as synthetic orphan records instead of silently mixing
them into normal usage.

## Background refresh

For an unattended local index, optional integrations are provided for
[systemd user units](./contrib/systemd/README.md) and
[oxmgr](./contrib/oxmgr/README.md). The systemd service disables semantic
embeddings by default; the oxmgr loop enables them unless configured otherwise.
When enabled, FastEmbed's downloaded model cache lives under the sess data
directory at `<data-dir>/fastembed`.

[contrib/archive](./contrib/archive/README.md) holds the multi-host archive
shipper (`sess-push`), the hub's hourly SQLite Borg backup
(`sess-sqlite-backup`), and systemd/launchd templates for them. None of it is
installed automatically.

## Development

```bash
cargo test
```

See [CONTRIBUTING.md](./CONTRIBUTING.md) for contribution guidance and
[ARCHITECTURE.md](./ARCHITECTURE.md) for the storage, indexing, and connector
layout. The prioritized project direction is in [ROADMAP.md](./ROADMAP.md).

## Security

Session transcripts may contain sensitive prompts, source code, or secrets.
Treat the local SQLite database, Tantivy index, and optional embedding data as
sensitive. See [SECURITY.md](./SECURITY.md) for private vulnerability reporting.

## License

MIT — see [LICENSE](./LICENSE).
