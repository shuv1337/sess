# Sess 20,000-session synthetic macOS scaling notes

Apple Silicon ARM64, 10 logical CPUs, 16 GiB. Generated
20,000 synthetic Codex sessions, 60,000 messages, 24.7 MiB of archived
JSONL, and exactly 400 edited sessions. No real home, transcript, NAS,
provider calls, or semantic embedding. Commands ran one at a time at
low priority under the host's shared heavy-build lock. Timings include
process launch and use warmed OS caches for search; RSS is macOS
/usr/bin/time -l maximum resident size of the measured process, not heap
allocation or a fleet memory estimate.

## Stock comparison: Rust a4304be vs initial native candidate

| Phase | Stock | Blood |
|---|---:|---:|
| Fresh ingest median, two trials | 9.33 s | 9.73 s |
| Fresh ingest per-run peak RSS median | 211 MiB | 23 MiB |
| Unchanged ingest median, two trials | 1.16 s | 1.62 s |
| 400 changed sessions median, two trials | 0.82 s | 2.52 s |
| Sparse search p50 / p95, 42 calls each | 11.02 / 15.49 ms | 6.89 / 12.00 ms |
| Dense search p50 / p95, 42 calls each | 10.94 / 17.41 ms | 45.52 / 63.96 ms |
| Final standalone data directories | 74.21 MB | 121.53 MB |

Fresh run ordering flipped between the two rounds; these are short
engineering observations, not a reliable ingest speed ranking. Both
stored the exact 20,000 sessions and 60,000 messages and recovered all
400 edits. Sparse order matched 42/42. Dense search deliberately hit
every row; hit counts and all top-20 sets matched 42/42, but order only
30/42. Six date-order/filter/page checks matched exactly. Old Tantivy
segment and deletion state and near-score ties are not claimed to be
reconstructed from native SQLite. A separate 20,001st-source inventory
attempt failed cleanly with no index mutation; no performance claim
above that pinned discovery limit.

## Controlled native A/B: initial vs optimized Blood

| Phase | Prior Blood | Optimized Blood |
|---|---:|---:|
| Fresh ingest median | 7.38 s | 6.14 s |
| Unchanged ingest median | 1.131 s | 1.115 s |
| 400 updates median | 1.425 s | 1.370 s |
| Sparse search p50 / p95 | 4.96 / 5.28 ms | 4.66 / 4.91 ms |
| Dense search p50 / p95 | 38.82 / 45.93 ms | 31.35 / 37.00 ms |
| Final standalone data directories | 121.53 MB | 115.19 MB |

All 84 workload top-20 hit orders and totals matched the prior Blood
build, plus all six pagination checks. Dense latency improved about 19%
and final size about 5%; dense remains slower than separately measured
stock. The full search still needs the candidate score map for correct
coverage and total counting; a bounded heap avoids sorting every dense
hit before selecting a page, and per-term grouped postings now provide
both document frequency and score inputs in one SQLite scan. These
improvements were timed together, not individually isolated.

New schema v3 does not create duplicate FTS indexes on a fresh native
database; old v1/v2 indexes are untouched and can still be read. Exact
unchanged-source proof still hashes all selected bytes: only the extra
small-file EOF read and allocation were removed, with pre/post inode
descriptor size/mtime/ctime checks retained. The ~1% unchanged movement
is too small to call a meaningful speedup. Exact receipt-driven replay
is the preferred way to avoid rerunning a full walk for known positive
changes; this benchmark measured full archive-index invocation and did
not measure a receipt workflow.

Next performance work: profile counted postings, per-row SQLite↔Blood
conversion, and the dense candidate score map separately, and prototype
packed term/frequency/position blocks before considering a native search
daemon. Keep truthful totals, exact prefix ordering, archive guards, and
prior-version read fixtures in every optimization. Use resumable scope
boundaries for >20,000 sessions rather than removing the safety cap.

Synthetic binaries' SHA-256 identities, per-phase samples, and exact-rank
counts are in the two darwin-20k files under benchmarks. Reproduction:
run scale_lexical_darwin.py with pinned stock and native executables on
macOS; pass --compare-native to test a prior Blood executable against a
candidate. No input locations beyond the script's own temporary generated
archive are used.

## Dense profile and explicit packed experiment

49 instrumented 20,000-hit queries on lean v3 spend 18.11 ms median in the
SQLite grouped postings traversal/column transfer/staging, then 0.63 ms
in Blood BM25, 0.28 ms merging title/body scores, 5.62 ms in candidate
filtering/heap, and 0.10 ms hydrating the small page. No transcript
parsing occurs during these queries. This instrument groups the SQLite
step and per-row column transfers; it does not claim to distinguish
each internal SQLite operation or individual FFI cost.

Packed v4 makes one native SQLite row per (term, field, conversation)
with exact frequency, whole-field length, and exact little-endian
positions. Plain-term queries lose the per-hit GROUP BY and document
length join; positional phrase matching decodes the bounded block,
including gaps for dropped long tokens. Both versions score with the
same BM25 and scope filters.

| Phase | Lean positional v3 | Packed experiment |
|---|---:|---:|
| Fresh ingest median, two executions | 7.14 s | 9.30 s |
| 400 edited sessions median | 1.55 s | 1.65 s |
| Sparse query p50 / p95 | 4.56 / 4.90 ms | 4.56 / 5.03 ms |
| Dense query p50 / p95 | 30.25 / 34.88 ms | 17.43 / 18.80 ms |
| Final data directory | 115.19 MB | 115.69 MB |

Matched 84/84 sparse+dense exact orders and total counts, with 6/6
chronological/page checks. Dense benefit is ~42% at p50 against v3;
it is still slower than stock's 10.94 ms in the prior separate run.
Fresh indexing carries an ~2.16-second or 30% premium in this sparse
vocabulary corpus. That tradeoff is why packed is an **opt-in profile**.
Do not convert an existing index because a synthetic fixture was faster.
The measured binary used the packed data path as its fresh default in an
isolated worktree; the delivered interface puts the same layout behind
explicit empty/new-database initialization, tested against the stock
fixture. Raw receipts record distinct binaries by SHA-256.
