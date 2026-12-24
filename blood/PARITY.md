# Native Blood preview: acceptance and cutover gates

The stock comparison baseline is Rust a4304be929983bc2f9ca9dc41391978c1acbb0cf.
This is a parallel native candidate, not an in-place schema upgrade or a
drop-in production cutover. The pinned workspace compiler is Blood 0.0.19.
A release receipt must identify the exact built revision, compiler and host ABI.

## Implemented surface and validation

- Native CLI, full-screen terminal UI, local and remote scoped recall, archive
  receiver, snapshot publisher, deployment planner, lexical and MiniLM tools.
  Native entry points do not execute Rust. The stock binary remains an
  independent comparison oracle in the synthetic harness.
- Explicit source-home and archive views, guarded no-follow path discovery,
  bounded JSONL and compressed S2 exports, detached provider SQLite reads,
  supported Cursor and OpenCode composite sources, source receipts and
  transactional replay. Unsupported layouts and unverifiable claims refuse.
- Native lexical postings with stock-style ranking, supported usage event and
  cost provenance, project scope, explicit native MiniLM and optional packed
  indexing. Historical ranking ties and collection statistics do not imply
  full semantic parity. See TANTIVY-RANK.md and SCALE-20K.md.
- Private, immutable stock v7 migration that retains original integer IDs,
  distinct repeated external IDs, nullable and typed usage/model metadata,
  exact source claims, and expected redactions. Historical raw-source claims
  with missing evidence are not promoted to verified provenance.
- Explicit receipt replay guards prefix, sequence, size, digests and CAS.
  Independent-file mode additionally checks byte-exact child names and
  does not silently handle mixed or compound receipts. Frozen pages revalidate
  observed directory identity/timestamps and held archive root before commit.
  This is not an atomic filesystem/database snapshot.
- Generated-data test runners cover native/stock differential replay, migration,
  redaction, ranking, usage, recall, source classification, no-follow and
  synthetic pathname-replacement refusal. Frozen paired scale runner compares
  page responses, logical table contents, receipt digests, searches, and
  completed-replay immutability; query timing is recorded separately.

Run from the Blood workspace using a newly generated, disposable data
directory. No real home, provider API, archive mount, or credentials are needed
for the fixture suite. See README.md, MIGRATION.md, and deploy/README.md for
commands and explicit limitations. Raw benchmark outputs, binary receipts and
site-local migration evidence are not stored in source control.

## Gates for production activation

1. Build the exact chosen source under its pinned compiler, verify every required
   executable for the target architecture and ABI, independently inspect
   dependency closure, and record trusted host-specific artifact hashes.
2. Capture immutable stock database and matching archive views with approved
   scope. Stage the candidate in an independent private data directory and
   compare exact metadata, event, cost, redaction, lineage, search and source
   digests. Do not infer original provenance from matching extracted content.
3. Historical retained records with unverifiable raw evidence remain
   read-only historical records. Neither refresh, archive publication nor
   automatic source receipt inference is authorized by migration.
4. Test authenticated receiver, publication/revocation, refresh and real host
   ABI on disposable staging first. Preserve prior stock executable, index,
   configuration, service state and routing together.
5. Obtain explicit production activation authority, stage final consistent
   replay, independently check drift, switch only reviewed consumer pointers,
   preserve old state, and verify the actual end-to-end route. Roll back by
   restoring the former executable/data/config pair rather than copying native
   rows into the stock index.
