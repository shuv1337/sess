# Native conversation-level lexical ranking

Fresh Blood indexes maintain native postings in the same SQLite transaction
as conversation/messages changes. New SQLite schema v3 avoids building
the obsolete duplicate message/title FTS indexes. Native v1/v2 readers and
older detached snapshots keep their original fallback; no existing index is
automatically stripped or converted. Pre-v3 binaries must keep their prior
index and should not open a v3 write directory. Rollback means restoring
the previous executable/data pair, not downgrading a SQLite schema. Normal search, grouping, and hybrid lexical
candidates use those postings. Older preview databases lacking these tables
keep their prior FTS path until an explicit one-time rebuild. Ordinary query
never creates the index. Out-of-band text edits to a native-postings database
mark the side index dirty; rebuild rather than quietly use stale rankings.

Build the separate native helper from this workspace:

    blood build sess.tantivy_cli.main --release -o /absolute/private/sess-lexical

On an explicitly selected private Blood SQLite file, the helper can rebuild
postings or inspect independent scores without the ordinary JSON envelope:

    sess-lexical build /absolute/private/sess-blood.sqlite3
    sess-lexical search /absolute/private/sess-blood.sqlite3 relevance 't_foo' 0 20

The index never reads Rust Tantivy files. No Rust library or process runs
under either native command. The test harness uses the original stock binary
only as an oracle against entirely synthetic archived home data.

## Scoring and tested scope

- One document per conversation. Separate title and full-transcript role
  prefixed fields; stock title derivation, length limits and UTF-8 truncation.
- UTF-8 Unicode 17 alphanumeric runs; discard original byte lengths at or
  above 40 without closing positional gaps; lowercase each indexed scalar.
  Whitespace split literal query terms are case-sensitive, like stock
  TermQuery. Underscore queries additionally score the adjacent lowercase
  components; punctuation is not interpreted as SQL, FTS syntax or operators.
- Stock Tantivy 0.22.1 uses BM25 with per-field average length, quantized
  per-document fieldnorms, position-counted phrase frequencies, 32-bit
  weights, and title/body accumulation. Native recent/balanced/relevance
  blends the same day-granularity recency. Newest/oldest paginate after
  chronological sorts. Native UI group/semantic wrappers remain downstream.
- Native workspace filters retain the existing explicit subtree behavior;
  stock exact workspace terms and its internal root-scope score constants
  are not represented as every possible native workspace score.
- Exact historical tie ordering cannot be reconstructed from just SQLite:
  stock tie breaks by Tantivy segment/doc address, whereas this port uses a
  stable native conversation ID. Segment tombstones can also affect old
  stock collection statistics. Fresh, unchanged corpus statistics are used.
  Greek contextual lowercasing of an uncommon underscore-query component is
  explicitly outside verified parity; index scalar lowercasing is exact.
- Normal native JSON keeps its established payload fields; the diagnostic
  returns numeric lexical scores for direct stock differential testing.
  Optional legacy SQLite FTS cannot be used as a general candidate filter:
  its diacritic/case tokenizer would change the hit set.

Run the fixture with the pinned Rust stock binary and the two Blood builds:

    python3 benchmarks/tantivy_parity.py /path/to/stock-sess /path/to/sess-blood /path/to/sess-lexical

Inputs include repeated query terms, title/body overlap, phrase separators,
intervening removed long tokens, long-field normalization, case, Unicode,
pagination, and all five ranking modes. Output includes exact match totals,
ordered IDs, diagnostic score deltas and process-launch-inclusive timings.

## Optional packed v4 profile

Choose this only for a separate newly created private index when dense
interactive search matters more than bulk ingest speed:

    mkdir -m 700 /absolute/private/packed-candidate
    sess-lexical init-packed /absolute/private/packed-candidate/sess-blood.sqlite3
    sess-blood --data-dir /absolute/private/packed-candidate index --archive-home 'HOST=/absolute/detached/archive'

The helper rejects an existing destination and the API refuses non-empty
native indexes. It never selects a source or converts old data automatically.
A native index directory without this initialization still uses lean v3.
Subsequent native upsert, diagnostic queries, receipt replay, recall,
redaction, and rebuild use the declared index profile. Read-only legacy
v1/v2 and positional v3 remain supported. Export builds independently
redacted detached data; it does not copy the packed source store or its
raw lexical tables. Rollback is reopening the prior binary and prior
private index pair, with all originals intact. See SCALE-20K.md for the
measured write/interactive tradeoff and the scope and historical rank caveats.
