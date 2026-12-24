# Sess native Blood port (experimental)

This branch adds a native implementation next to the pinned Rust baseline
`a4304be929983bc2f9ca9dc41391978c1acbb0cf`. It does not replace the installed
Sess, open its index, or default to a private provider directory.

## Build and test on macOS ARM64

Use Blood 0.0.19 with its matching official standard-library store. The
executable is native and does not spawn the Rust Sess process. Dependencies
are native SQLite with FTS5, PCRE2, and libffi for the optional MiniLM
profile. Zstd decoding and archive SHA-256 are native Blood stdlib code; no
OpenSSL or zstd dylib is required by this verified macOS build.

```sh
cd blood
export LIBRARY_PATH=/opt/homebrew/opt/pcre2/lib:/opt/homebrew/opt/libffi/lib
blood pkg fetch
blood test
blood build sess.cli.main --release -o /absolute/scratch/sess-blood
blood build sess.recall_cli.main --release -o /absolute/scratch/sess-recall
blood build sess.remote_cli.main --release -o /absolute/scratch/sess-remote
blood build sess.archive_cli.main --release -o /absolute/scratch/sess-archive-receive
blood build sess.snapshot_publish.main --release -o /absolute/scratch/sess-snapshot-publish
```

Use an absolute, canonical scratch path (on macOS, `/private/tmp/...`, not its
`/tmp` symlink) and a dedicated 0700 data directory. Generate an entirely
invented test corpus with `benchmarks/synthetic_corpus.py --help`. Index
through its explicit `sess.synthetic-manifest.v1` manifest, then use
`search QUERY --json`, `stats --json`, or `usage`. The local recall executable
offers a scoped JSON endpoint for local tests, not a hosted service. The
ordinary executable's `ui` command provides the same read-only terminal
browser, including PTY preview and deliberate clipboard copy. Run its
synthetic exercise with `python3 ui/smoke.py /absolute/scratch/sess-blood ui`.

The index command accepts an explicit `--redaction-patterns /canonical/path`
file in TYPE<TAB>REGEX format, bounded and validated before reading
transcripts; its exact contents invalidate unchanged fingerprints. This
additional rule file is not silently loaded from production.

For an explicitly materialized archive with a known independent-file-only
receipt stream, `index --archive-home HOST=DIR --host HOST --paths-from LOG
--receipt-independent-only` is an experimental opt-in. It does not audit
unrelated descendants; every claimed path must resolve through the existing
independent-file classifier, byte-exact directory-entry identity, no-follow
source reader, exact SHA-256/length
check, and existing atomic receipt cursor. Compound, SQLite, companion,
archive-only, and unknown claims reject the entire complete batch rather than
falling back. The declared metadata and root identity are rechecked before
commit. It cannot be used with frozen-page replay or a registered source
implicit selection. Ordinary receipt replay is still the default for mixed
source streams; this flag does not change the sender, schedules, archive
retention, historical refresh or index eviction. Frozen pages use a bounded
name-only cache (200,000 entries across claimed parent directories per page),
invalidated on directory identity/time changes, and reopens every observed
parent plus the archive root just before page commit; unrelated file bytes are never
read or indexed. Case/normalization aliases and non-regular paths refuse. See
`benchmarks/independent_receipt_replay.py` for invented-data comparison. The standalone synthetic
`benchmarks/receipt_classifier_probe.blood` can be built in a separate scratch
package and exercised by `benchmarks/receipt_classifier_matrix.py`; it is
not included in any shipped executable. The synthetic
`benchmarks/frozen_paired_scale.py` compares paired identical frozen plans,
page responses/cursors, logical SQLite tables, completions and search output.

## Evidence and limits

- Matched synthetic keyword subset: generated Codex rollouts; identical
  independently counted matches. Raw JSON includes measured samples. It is
  **not** a comparison of Tantivy and SQLite FTS5 ranking equivalence.
- A clean native toolchain build here means an empty Blood project object
  store while retaining the installed prebuilt standard library. A Rust
  build with a fresh Cargo target retains the installed Rust standard library
  and local downloaded crate cache; neither number includes downloading tools.
- Mode 0700, pre-existing explicit directory, SQLite schema identity, bounded
  source load, and no-follow options keep these tests off the production index.
  Conservative native redaction does not establish exact parity with Rust's
  rules, presets, and provider ingestion policies.
- Not parity yet: provider-home discovery and live snapshots, semantic hybrid
  auto-index/refresh, central routing, production archive validation, and
  release/distribution. Existing SQLite
  result IDs and scores must not be mistaken for Tantivy interop.

## Compatibility not established

Rust search generates local model embeddings and
linked-conversation collapse, and supports project roots from configuration.
Native search ORs bounded literal title/content terms (earlier read-only
fixtures without the optional title index remain content-only) and scopes by
explicit host, agent, workspace and time. The BM25 score, exact Unicode
tokenizer and tie-break order differ. The five explicit ranking modes apply
the baseline recency weights or chronological order on native BM25 scores,
not on Tantivy scores. Date filters accept local ISO calendar days, relative days, and RFC3339
instants along with exact numeric millisecond options; invalid explicit
filters fail closed.

Native `--source-home HOST=/canonical/snapshot/home` uses the direct
home-tree layout below. `--archive-home HOST=/canonical/legacy/view` also
reads *materialized* `home/`+`ext/`+`.sess-meta/roots.json` views, with exact
host and confined `ext/<id>` guard. It does not implement symlinked/backed
views, `--backing-root`, or receipt/cursor sync. It does not persist a source registration automatically. Full rebuild semantics, CLI
`redact` and `config` are not implemented. Native `sources --manifest` lists
explicitly supplied inputs without opening a corpus or any transcript.
`sources --source-home HOST=DIR` inventories documented provider layouts
from a pinned root, also without opening transcripts. Neither consults HOME,
ambient environment overrides, or sender-written absolute paths. Native `agents` lists
indexed agents (not ambient discovery), and `view` accepts a native numeric
conversation ID or an exact indexed source with mandatory host, with bounds
and optional workspace scope. usage
does not reproduce every provider bucket, report, or option yet.

The native manifest `index --dry-run` validates and counts candidates against
an already-created native corpus using a read-only connection. It does not
create a corpus, write a cursor, or estimate the effects of a whole legacy
home scan.


## Remote and archive boundaries

The opt-in remote stdio binary takes an operator-pinned detached redacted
snapshot: no ambient local corpus fallback and no transport installed by
this branch. The archive receiver supports authenticated host context,
versioned promotion, verified recovery and ledger publication. Its separate
stock-mode entry delegates the actual legacy rsync/sqlite3_rsync wire protocols
to exact installed system executables only within validated staging. The
native binary-frame protocol is separate. See `archive_receive/README.md`
and `archive_cli/fixtures/stock_smoke.py`; no production mount or service
configuration was exercised by these tests.

## Explicit source-home migration

Create a new dedicated 0700 native data directory, separate from both the
original home and the legacy Sess corpus. Place or mount a **detached**
provider snapshot at an explicit path with no symlink components, then run:

```sh
sess-blood sources --source-home fixture-host=/canonical/snapshot/home
sess-blood --data-dir /canonical/new-native-corpus index \
  --source-home fixture-host=/canonical/snapshot/home
```

Inventory schema `sess.source-inventory.v1` reports host, home, and entries
with provider, relative path and `file` or `sqlite` kind. The indexer rediscovers
against the actual pinned direct home descriptor rather than replaying stale
absolute paths from the JSON. Known layouts include Codex active/archived,
Claude projects, Cursor agent-transcript trees, the Pi derivatives, S2 export
files, and supported detached OpenCode, Hermes and Antigravity SQLite.
SQLite input is loaded from the guarded descriptor and deserialized into
private process memory; the importer refuses sidecars and WAL-header files.
An explicit readonly online snapshot API is separate and not yet wired into
this migration command. No unlink, cleanup, archive conversion or clone of
private real transcript data is performed by the test.

`python3 benchmarks/source_home_smoke.py /absolute/scratch/sess-blood`
generates synthetic provider data and checks cross-provider search, repeat
import, symlink/WAL refusal and unchanged source hashes.

## Detached hybrid search

`search QUERY --host HOST --embedding-snapshot /canonical/vectors.json`
validates a single `sess.native-embedding-snapshot.v1` envelope with the exact
host and query, explicit model label, query_vector, and rows of native numeric
conversation IDs with float vectors. It computes scoped top-50 cosine
neighbors and adds their reciprocal rank to already matching lexical results
before pagination, with ties retaining lexical order. Filters still apply and
cannot be bypassed by vector input. It deliberately refuses lexical sets over
1,000 rather than pretending to have globally ranked the truncated window.
This detached mode does not infer or fetch embeddings. An independent
[opt-in native MiniLM model path](minilm/README.md) builds cached embeddings
and generates query vectors locally, tested against original FastEmbed on
Darwin ARM64 with exact public weights. It does not auto-download assets.


See [PARITY.md](PARITY.md) for acceptance scope before any migration. Generate
release and dynamic-link receipts from the exact locally built candidate;
site-specific receipts and corpus data do not belong in the source repository.

### Local project scope

When started in a Git checkout/worktree or linked jj workspace, local search,
stats, usage, and the TUI infer the project from the actual process cwd.
Registered Git sibling worktrees and the main jj workspace are included.
Unknown workspace rows remain visible, like stock Sess. Use `--all` to
disable the inference. The original CLI differs by command: search, stats,
and the TUI match recorded lexical workspace prefixes, while usage resolves
existing filesystem aliases. The candidate reproduces that split in a
synthetic differential including outward, inward and dangling symlinks.
This is a local display filter, not a remote authorization grant. Metadata
pointers are bounded, Git sibling pointers must be reciprocal, and an
oversized index workspace set fails rather than broadening the filter.

### Auditing and rewriting a detached redaction candidate

`sess --data-dir DETACHED redact --migrate --dry-run` scans existing titles,
messages, usage tasks and billing URLs without writing the corpus or counting
matches by displaying sensitive values. The supported stock text summary and
per-type counts are verified against the original binary; optional `--json`
adds the explicit usage-row count.

For the mutating workflow, supply a *different*, owner-only 0700 directory with
`--redact-output`. Only detached private SQLite with no sidecars is supported.
The source is opened read-only. Only already-scrubbed rows are streamed into the new file; rows
are re-audited, FTS and native lexical postings are rebuilt, and embeddings
are removed; usage measures and validated receipt records persist. The clean
copy is compacted and published atomically at a new leaf, refusing overwrite
or symlinks. The original is never replaced. Verify and regenerate embeddings
explicitly before any staged acceptance. See the streaming limits below. This does not claim erasure of originals or backups.

### Streaming maintenance copy

Native detached redaction now writes sanitized rows directly to a newly
reserved private SQLite candidate, rather than buffering the entire DB.
Exact primary IDs, transcripts, usage facts, and known source provenance are
preserved, while embeddings are dropped and lexical structures rebuilt. The
candidate runs a foreign-key and integrity check before atomic publication
to the user-named private directory. No existing destination is overwritten;
automatic refresh is explicitly kept off in detached output. Unknown schema
extensions fail closed. Per-item bounds remain, with aggregate upper bounds
of 16 GiB typed text, ten million rows and 100,000 conversations; lexical
rebuild also has a per-conversation bound. The old 64 MiB memory-image limit
does not apply to this path. See MIGRATION.md for the separate exact stock v7
staging importer and its intentionally unresolved publication/attestation gates.
