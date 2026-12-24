# Rehearse a Sess Rust v7 to Blood SQLite migration

This is an offline rescan plus a narrow parity check, not an in-place migration.
Do not point Blood at the stock data directory or reconfigure any consumer
before reviewing the report and getting explicit cutover approval.

1. Freeze a coherent revision. Use SQLite's online backup API to export the
   stock sess.db, including committed WAL, and freeze matching guarded archive
   views (including .sess-meta/roots.json). Do not copy a running SQLite main
   file with cp, checkpoint the production index for this test, or change
   permissions on the originals. Backups belong in a private directory. On
   each detached DB copy use rollback journal mode, mode 0600 or 0400, and
   no accompanying WAL, SHM or rollback journal.
2. Create a separate private 0700 candidate data directory. Run:

       sess-blood sources --archive-home 'HOST=/absolute/canonical/archive'
       sess-blood --data-dir /absolute/private/new index --archive-home 'HOST=/absolute/canonical/archive' --dry-run

   Investigate rejected rows first. On a clean dry run repeat the command
   without --dry-run. Repeat for each host using the original recorded host
   name. Use a detached view with real files; symlinks are not followed. Use
   an approved equivalent redaction pattern file via --redaction-patterns if
   needed. This dry run does not erase a preexisting candidate index.
3. Freeze a detached backup of the resulting sess-blood.sqlite3. Verify:

       sess-blood verify-migration /absolute/stock-detached.db /absolute/blood-detached.db --archive-home 'HOST=/absolute/canonical/archive'

   Repeat --archive-home per host if needed. The verifier reads immutable
   snapshots and emits only aggregate counts, not text, paths, or IDs.
   Exit 0 means this verifier's covered checks passed; 1 means incomplete
   proof, drift, or an unsupported version; 2 means invalid invocation or
   file permissions. Omitting the archive proof does not waive it.
4. Keep the old build active on mismatches or unverified data. Compare
   representative search, semantic results, usage, recall, and redaction
   separately. Renumbered means provider identity matched but the local
   numeric ID changed; inventory external references to those IDs and keep
   the legacy ones accessible or translate them explicitly.
5. After explicit approval, recapture or replay the final changes, reverify,
   and switch only the consumer/config pointer to the new build and data
   directory. Record the former pointer and keep old binary, settings and
   index together. Roll back by restoring that pointer and using the old
   build, not by opening Blood SQLite with Rust or copying rows back. Keep
   originals through the agreed rollback window. Nothing in the verifier
   switches a pointer, starts a service, or deletes anything.

## What the verifier does and does not prove

- Matches stable (host, agent, external_id) to (host, agent, source) and
  checks conversation metadata, ordered role/content/timestamp messages,
  lineage, recognized provider links, per-session usage count, normalized
  token sums and reported actual cost count/total (rounded USD micros).
  It also compares the supported per-event tuple as a multiset: timestamp,
  provider, model, component totals, reported total, and actual cost. This
  catches misattributed provider usage even if totals are identical.
- Independently hashes a guarded archive file with SHA-256 and BLAKE3. The
  first must match the exact legacy receipt and the second the corresponding
  Blood fingerprint. Earlier data without source receipts, composite DB
  sources, and unrecognized layouts are not a pass just because the
  extracted text matches. For multi-file sources, the native importer must
  bind the complete set of consumed paths and content digests to the exact
  current index fingerprint; old and new sets and independently recomputed
  archive bytes must all agree. A native SQLite store receipt is useful
  evidence but stock v7 did not record raw store hashes, so it cannot prove
  the archived DB is the one that produced the old record. Those sessions
  remain blocked. For the stock redaction-wrapped fingerprint, the exact
  detached receipt table is the authority; the old hash alone is not a
  recomputable raw archive digest.
- Reports old estimated-cost rows, billing metadata, nontrivial usage
  intervals/attempts, and attributed message model rows separately and
  blocks on unrepresented meaningful data. It compares stock and native cost
  status, source, currency, exact stored actual and estimated values against
  matching event token counters, provider, model and timestamp. Equal source
  estimates (including explicit zero) do not block; missing or redistributed
  values do. Reports selected known legacy-only metadata separately; does not claim
  model-family, event-by-event timing, full billing provenance, all provider
  variants or semantic vector/index parity. v1–v6, unknown/future stock
  schemas, and Blood indexes outside v2/v3/v4 are refused rather than guessed.
- The synthetic smoke test invokes the stock Rust CLI solely to produce an
  exact v7 oracle; neither Rust nor Python participates in the Blood CLI.

### Staging an oversized detached stock v7 history

Run the native candidate against a separately authorized, immutable, sidecar-
free stock capture. Use an already-created private output directory, never the
production data directory:

    sess import-legacy-v7 /absolute/private/capture.db /absolute/private/new-stage

The native importer streams bounded rows into an exclusive staging leaf. It
preserves legacy v7 conversation and message identities, source fingerprints,
per-message model and nullable timestamp, all 35 usage fields, source digests,
links, scan cursors, receipt cursors, metadata, and sequence high-water marks
in typed local retention tables. Native query tables are populated separately;
unsupported attribution is not fabricated. Titles, message contents, usage
tasks and billing URLs are redacted before persistence; the exact original
source is never edited. Existing derived embeddings are discarded and named
in the result. Source digest claims retain their original values but are not
promoted to independently authenticated archived-byte proofs.

Unknown table/column-count extensions, invalid identities and collisions fail
instead of rewriting records to fit. Legacy metadata may contain sensitive
historical details: the staging corpus remains private, and publication of
imported legacy hosts is denied. This is a migration/readback artifact, not a
fleet switch. The verifier deliberately still rejects unresolved archived
source proof and unsupported native semantics; the new legacy retention tables
do not by themselves make a result eligible for production cutover.

### Inspecting the retained fields and archived bytes

- Historical per-message model and nullable original timestamp appear in
  native scoped view output: sess --data-dir NEW --json view ID --host HOST.
  Non-imported rows do not invent a legacy attribution. CLI lookups only cover
  the already authorized message page.
- The complete typed archived usage envelope is queryable with:
  sess --data-dir NEW usage --events --legacy-provenance --host HOST.
  Add exact --provider-family, --model-family or --token-semantics filters.
  Ordinary host, agent, model/provider, workspace, pagination and date scopes
  still apply. The v7 event's fields, including original SQL NULL, exact
  explicit estimated zero, inference metadata and pricing version, are
  returned without guessing. The ordinary aggregate report does not thereby
  acquire every stock display and billing dimension.
- Verify the imported claims against an independently authorized materialized,
  detached archive:
  sess prove-legacy-archive /private/new/sess-blood.sqlite3 HOST=/frozen/archive
  This form is read-only. Add --stamp-private only for a designated disposable,
  owner-private candidate: it atomically binds each archived SHA-256 and newly
  derived BLAKE3 to the matching imported session fingerprint and pins the
  root metadata digest. If any conversation has no original claim, a claimed
  byte differs, a SQLite sidecar appears, a path escapes the declared archive
  tree, or the staged claims change before commit, stamp is refused. Stamping
  does not create missing original provenance, validate source-parser
  completeness, or authorize publication. Legacy import remains ineligible
  for publication by design. Do not run it against a live or occupied corpus.

Historical external IDs are not unique in stock v7. For a repeated or
reserved-prefix external ID, the detached native lookup key is derived
from the original integer row ID in an internal namespace. That key does
not replace the retained external ID or canonical logical source key.
Original integer conversation/message/event IDs remain intact and no
rows are merged. Scoped view reports ambiguous legacy identity; the
import report counts all affected rows. Incremental import and receipt
replay are refused for retained historical hosts by design. Historical
archive verification may independently stamp exact old claims onto
the matching preserved row; missing claims cannot be inferred.

Historical verifier matching uses the original integer row ID, host, agent,
canonical logical source key, original external ID and captured fingerprint
together. It does not infer equality from external ID collisions. It counts
messages and titles that exactly match the expected built-in redaction
separately from unexplained drift. Ordinary reindex verification still uses
its original nonhistorical matching semantics. This does not attest missing
raw-source receipts, change the publication guard, or authorize replay.
