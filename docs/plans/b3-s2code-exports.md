# B3 judged plan: s2code thread exports, sess `s2code` connector, linked search

Judge: `Lead: Sess *`, 2026-12-14 PST. Inputs (blind): `plan-astra.md` (A), `plan-neon.md` (N), same directory.
Parent plan: `docs/plans/s2code-offload.md` (v2, approved; its section 4 picks are decisions). User decision 54ff22fd: settled child threads first.
Owners: **`Lead: s2 *` builds the s2code side (S1–S4). `Lead: Sess *` builds the sess side (R1–R5).** Section 2 is the whole cross-repo API.

## 1. Goal and non-goals

Every s2code thread becomes a per-thread export file. sess indexes those files, links each thread to its provider transcripts, and shows one grouped result per thread.
Not here: MCP search tools (B4), NAS pipeline (B5), eviction and rehydrate (B6), the write-time tool-output cap (separate s2code work), a headers-only index mode (section 6).

## 2. Interface contract (`s2code-thread-export.v1`), frozen before parallel work

### 2.1 Files
- Directory: `<stateDir>/transcripts/` where `stateDir` is s2code's `ServerConfig.stateDir` (`<S2CODE_HOME>/userdata`). Flat, one file per thread. Mode `0700` on the directory, `0600` on every file from creation (exports are unredacted).
- **File name: one rule for every thread** (agreed with `Lead: s2 *`): `<prefix>__<hash>.jsonl.zst`. `prefix` = first 64 bytes of `threadId` with every byte outside `[A-Za-z0-9._-]` replaced by `_` (a leading `.` also becomes `_`); `hash` = first 32 lowercase hex chars of SHA-256 over the UTF-8 `threadId`. The approved plan's literal `<threadId>.jsonl.zst` is dropped: 7,472 of 7,632 live thread IDs (32–336 bytes, with `:` and `%`) could not use it, upper-case IDs collide on case-insensitive filesystems, and some names are reserved on Windows. A 36-char UUID fits whole in the prefix, so names stay greppable.
- **`header.threadId` is authoritative.** sess never derives the ID from the name. Two files with the same `header.threadId` in one root is a reported conflict; sess keeps the last good row.
- Atomic publish: write under `transcripts/.tmp/`, `chmod 0600`, fsync, rename, fsync the directory. Readers ignore any entry that starts with `.` or does not end in `.jsonl.zst`. s2code removes stale `.tmp/` content on start. Finals are never edited in place and never pruned by age.

### 2.2 Bytes
- One zstd frame of UTF-8 JSON Lines: no BOM, compact, LF after every line including the last.
- **Canonical JSON (N):** every object, including the envelope, has its keys sorted by UTF-16 code unit, recursively. Absent optional values are written as `null` for the envelope fields listed below; inside `payload`, values are kept exactly as stored (nulls and unknown fields included). `-0` becomes `0`; non-finite numbers fail the thread. Timestamps are RFC 3339 UTC with milliseconds. Numbers and string escaping follow ECMAScript `JSON.stringify` (the RFC 8785 rules); payload numbers are whatever `JSON.parse` yields. Strings are well-formed Unicode: s2code writes a lone surrogate as U+FFFD, so the file never contains a `\udXXX` escape that `serde_json` would reject.
- **No churn fields anywhere:** no export time, no visit/pin/snooze/order/PR-sync/issue/share fields. `header.updatedAt` is derived from content (max over thread creation, runs, messages, turn items, settle/archive/delete times), not the thread row's `updated_at`.
- zstd: Node `node:zlib`, level 3, `checksumFlag=1`, `nbWorkers=0`, no dictionary, input fed in fixed 1 MiB chunks. An unchanged thread is never rewritten, including across zstd library upgrades.
- **`exportRevision` (A's definition):** lowercase hex SHA-256 of the uncompressed canonical stream with the header's `exportRevision` value replaced by 64 zeroes. It is a content hash, so no event can change a body without changing it. This is what B6's eviction gate rechecks. sess stores it as an opaque string and does not verify it.
- `exportSha256` = SHA-256 of the final compressed file. Not embedded. B5 receipts use it; sess computes it while reading and uses it as the fingerprint base.

### 2.3 Records, in this order
1. `header` (exactly one, first line): `recordType`, `schemaVersion:"s2code-thread-export.v1"`, `exportRevision`, `threadId`, `projectId`, `projectPath?`, `projectName?`, `title`, `createdAt`, `updatedAt`, `settledAt?`, `settledOverride?`, `archivedAt?`, `deletedAt?`, `providerInstanceId`, `driver?` (derived from the provider instance; null when unknown), `worktreePath?`, `lineage {relationshipToParent?, parentThreadId?, rootThreadId, sideChat, workflowStep?}` (`workflowStep` is null when absent), `delegatedFrom? {environmentId, threadId, title}`, `providerThreads[] {providerThreadId, driver?, nativeId?}` sorted by `providerThreadId`. `nativeId` comes only from the stored `nativeThreadRef.nativeId`; pending placeholders are kept as written.
2. `run`, by `(ordinal, runId)`: `runId`, `ordinal`, `providerInstanceId`, `providerThreadId?`, `driver?`, `model?`, `status`, `requestedAt`, `startedAt?`, `completedAt?`.
3. `message`, by `(createdAt, messageId)`: `messageId`, `runId?`, `role`, `text` (full), `createdBy?`, `scheduledTaskId?`, `streaming`, `createdAt`, `updatedAt`.
4. `turn_item`, by `(runOrdinal nulls last, ordinal, turnItemId)`: `turnItemId`, `runId?`, `runOrdinal?`, `ordinal`, `type`, `status`, `updatedAt`, `payload` = the **entire stored `payload_json`**, canonicalized, never the wire projection.

Rules:
- A tool output already capped at write time is the stored body: export it and its truncation marker verbatim. No second cap in the writer.
- Deleted threads (N): on `thread.deleted`, export immediately with `deletedAt` set while content still exists. A purged, empty tombstone never overwrites an existing export and is not exported on its own. sess keeps the row. (Deleting a thread in s2code therefore does not remove it from search; this matches sess's existing keep-history rule. Flagged to the PM as an FYI.)
- Threads with evicted stubs (B6): never export from stubbed rows. If any stored item has a top-level `evicted` marker, skip and keep the existing file.
- Compatibility: v1 readers ignore unknown fields, unknown record types and unknown item types. An unknown `schemaVersion`, bad JSON, a failed zstd checksum or a missing header fails the whole file: sess keeps its last good row and marks the scan incomplete. **A single line over sess's 32 MiB guard is skipped with a scan warning and the rest of the file is indexed** (s2code does not bound a turn item; image blocks are stored whole), so one huge item never makes a thread unindexable.

### 2.4 `agent-homes.json`
`<stateDir>/agent-homes.json`, compact JSON plus LF, mode `0600`, written atomically and only when bytes change:
`{"schema":"s2code-agent-homes.v1","instances":[{"instanceId":…,"driver":…,"roots":[…]}]}` with instances sorted by `instanceId`, roots sorted, absolute, distinct.
Roots per driver: Claude = `<home>/projects`; Codex = the shared and effective homes (sess expands `sessions` and `archived_sessions`); Antigravity = `<profile>/antigravity-acp`; Pi = the sessions directory; cursor, opencode, grok = `[]`. The transcripts directory is always the manifest's sibling `transcripts/`, so there is no field for it. This stays compatible with `src/connectors/s2code_homes.rs` on sess master.

### 2.5 Shared fixture
Three synthetic threads, committed identically in both repos (`sess: tests/fixtures/s2code-export-v1/`, `s2code: apps/server/src/orchestration-v2/__fixtures__/thread-export-v1/`), plus `agent-homes.json` and `SHA256SUMS`:
1. Top-level settled, UUID-style ID. Two runs; user and assistant messages; one fake secret, written as `DB_PASSWORD="s2code-fixture-Passw0rd-123"` (the sess redactor catches it; GitHub push protection does not); `command_execution` with 12 KB output; `dynamic_tool` with 8 KB output; one already-capped tool output with its marker; `file_change`; `reasoning` with 10 KB text; `user_message`, `assistant_message`, `checkpoint`, `notification` items; one `opencode` provider thread.
2. Subagent child, settled, colon-and-percent ID (exercises the hashed file name), `delegatedFrom` set, one `codex` provider thread.
3. Unsettled, `worktreePath` null, one provider thread per driver (opencode, codex, claudeAgent, antigravity, pi path, cursor `agent-…`, grok) plus one `pending:` placeholder.

**s2code generates the fixture and owns it.** Its regenerate-equals-committed test compares the decompressed canonical stream and `exportRevision`, not compressed bytes (zstd output may change across Node upgrades); `SHA256SUMS` only proves the committed files are intact. Until the fixture exists, sess builds against hand-written uncompressed JSONL that follows 2.2–2.3 (sess checks neither byte stability nor `exportRevision`), then swaps in the real files.

## 3. s2code side (for `Lead: s2 *`; internals are your call within section 2)

- Read each thread in **one short read transaction** on the read-only connection, close it, then serialize, hash, compress and write. No compression or disk I/O inside the transaction. No scan of nodes, events or FTS.
- Triggers: `thread.settled` and `thread.deleted` export at once; otherwise a thread that changed and has been quiet for about 10 minutes (settled or not). A start-up and hourly reconcile catches missed events.
- Skip detection may use the per-thread event sequence as a dirty hint, but only the content hash proves equality. A's version keeps the bookkeeping in a small state file and writes nothing to statev2 in B3; N's adds an integer column and a ledger table. **Recommended: no statev2 schema change in B3** (the ledger table arrives with B6). Your call.
- Backfill, about 7.6k threads, **child threads first** (child = `isDelegatedAppThread`: subagent or `delegatedFrom` set): settled children, then other quiet children, then settled top-level, then the rest. One worker, start at 4 threads per second, pause on foreground latency, WAL pressure or low disk; resumable; progress by cohort. Expect roughly 5–6 GB raw and 1.5 GB or more compressed (about 730 MB of base64 image bodies export verbatim and compress poorly). The largest thread is 44 MB of item payloads, so a whole thread in memory is fine.
- Settings: `history.offload.enabled`, default off, enables exports only. Land dark; enable on shuvdev after the sess reader is installed.
- Manifest writer reuses the existing home resolvers (`AgentSessionScanner.ts`, `managedProviders.ts`, Codex/Antigravity/Pi helpers); never serialize settings, env or auth.
- s2code keeps dirty/last-revision bookkeeping in a small state file beside `transcripts/` (no statev2 schema change in B3). The `history.offload` setting's copy says that deleted threads stay in the export folder.
- Suggested slices: **S1** atomic byte writer + manifest (safe live); **S2** canonical serializer + `exportRevision` + fixture + contract test; **S3** export service (read snapshot, triggers, stub and tombstone guards), dark; **S4** child-first backfill, reconcile, progress, enable.

## 4. sess side (ours)

- **R1 discovery** (~220 lines): `s2code_homes.rs` also yields the sibling `transcripts/` root, Codex homes and Pi session dirs; wire them into `codex.rs` and `pi_agent.rs` through the existing canonical de-dup; `sess sources` reports each root's origin (`default` / `env` / `s2code-manifest` / `glob`).
- **R2 streaming ingest** (~250 lines, no behaviour change): `ConnectorScan` holds every conversation in memory (`src/connectors/mod.rs:14`). Add a per-conversation visitor with a default adapter over today's `scan`, used by full, incremental and dry-run indexing. Needed because the first s2code index is about 7.6k threads of bounded text.
- **R3 `s2code` connector** (~650 lines): `Agent::S2Code`; non-recursive enumeration of `*.jsonl.zst`; `SourceKind::File`, indexable, so `sess sources` feeds B5; unindexed-source backstop for backfilled files with old mtimes. One pass: SHA-256 of the compressed bytes → zstd → line reader with a 32 MiB line guard; each turn item is reduced to bounded text and dropped. Fingerprint `s2code:<parser_revision>:<exportSha256>`, then B2's redactor wrap. Mapping:
  - `external_id = header.threadId`; `record_kind = child_agent` when `relationshipToParent = subagent` or `delegatedFrom` is set, else `top_level`; `parent_external_id = parentThreadId`; `logical_session_id = rootThreadId`; workspace = `worktreePath` else `projectPath`; title untruncated (the redactor runs before truncation); no usage rows.
  - Messages verbatim. Turn items become `Role::Tool` with the 2a caps: `command_execution` = command, exit code, first and last 4 KiB of output; `dynamic_tool` = name, arguments, first 4 KiB of result; `file_change` = paths and counts only; `reasoning` = first 8 KiB. Skipped: `user_message` / `assistant_message` mirrors (already in `message` records), `checkpoint`, `notification`, interrupts, and every type not listed.
  - **Caps cut on a line boundary** (fall back to whitespace, then a hard UTF-8-safe cut), so a secret is not split where the redactor can no longer recognise it.
  - Logs carry path, line number, record type and error category only. Never bodies, titles or native IDs.
- **R4 links** (~350 lines): migration v6 after B2's v5: `conversation_links(conversation_id REFERENCES conversations ON DELETE CASCADE, link_kind, agent, external_id, PRIMARY KEY(conversation_id, link_kind, agent, external_id))`, a reverse index on `(link_kind, agent, external_id)`, and an index on `conversations(agent, external_id)`. Links are replaced in the same transaction as the conversation upsert and key on the provider's `(agent, external_id)`, not its row ID, so index order and provider re-indexing don't matter. No host column yet (B5 adds host identity).
  Native-ID rules (null, blank and `pending:` refs make no link):

  | driver → agent | rule |
  |---|---|
  | opencode → `opencode` | exact `ses_…` |
  | codex → `codex` | exact rollout UUID |
  | claudeAgent → `claude_code` | exact session UUID |
  | antigravity → `antigravity` | exact conversation UUID |
  | pi → `pi_agent` | UUID after the last `_` in the session file stem (checked read-only: 20 of 20 sampled s2code Pi refs match an indexed `pi_agent` `external_id`) |
  | cursor → `cursor` | strip one leading `agent-` |
  | grok, unknown | no link |

- **R5 grouping** (~450 lines): group before the final limit by over-fetching (N): start at `max(60, 3 × (offset + limit))`, double while the grouped count is short and hits remain, cap at `max(2000, 10 × (offset + limit))`. One SQLite lookup per window. Collapse only when exactly one s2code thread claims the key and exactly one provider conversation matches; otherwise leave the hits separate. Rank a group by its best member. The result keeps the matching member's view ID and snippet and shows the s2code thread's title with "matched in `<agent>` `<id>`". The owner's metadata is used only if the owner itself passes the query's scope filters. `--agent X` disables cross-agent collapsing; `--no-group` for debugging. JSON adds optional `matched_agent`, `matched_external_id`, `s2code_thread_id`, `s2code_conversation_id`, `provider_links`. The TUI search thread opens its own read-only SQLite handle. `total_hits` stays the ungrouped Tantivy count (documented).

Order: R1 and R2 can start now. R3 needs R2. R4 needs B2 (PR #13) merged, for the v5 → v6 order. R5 needs R4. R3–R5 are safe to ship before s2code writes anything: no files means no work.

## 5. Invariants

- sess never opens `statev2.sqlite`.
- A reader sees a whole old file or a whole new file, never a mix (rename plus zstd checksum).
- A bad or newer-schema export never deletes an indexed row.
- Links never merge two s2code threads, and never attach a provider transcript claimed by two threads.
- Agents only ever read the redacted index; raw exports are archival and owner-only.
- Either side rolls back alone: s2code by turning the setting off (files stay valid); sess by restoring a pre-v6 data dir or running a v6-aware build.

## 6. Cut from B3, with reasons

| Cut | From | Why |
|---|---|---|
| Header-only deletion tombstones that remove the row from sess | A | Policy change (delete = forget) nobody asked for; N's rule is simpler and keeps history |
| `conversations.host`, `target_host` | A, N | Host identity is B5's design; the links table is small and derivable |
| `s2code_exports` and `s2code_pi_refs` tables | A | B4 gets live state from s2code, B5 hashes files itself, Pi resolves from the file name |
| Tantivy FAST field, schema bump, exact grouped counts, group-aware RRF, token-aware snippets, streaming rebuild | A | Over-fetch gives correct grouping for the pages people read; file as follow-ups if deep paging or snippet slicing bites |
| Durable "dirty" flag for a crash between the SQLite and Tantivy commits | A | Pre-existing, not specific to B3; follow-up issue |
| sess verifying `exportRevision` | A | File hash plus zstd checksum already prove integrity; the revision matters to s2code and B6 |
| Integer `export_revision` column bumped from an event allow-list | N | One missed event type would let B6 evict against a stale export; a content hash cannot miss |
| Extra envelope fields (branch, workflowRun, attachments, link strength, node IDs…) | N | v1 is additive; add when a consumer needs them |
| Headers-only index mode | A, N | Only a fallback. Ship full bounded text, measure growth, design it if needed. `sess.db` is already 4.2 GB, so the plan's "3 GB" trigger means **3 GB of growth from B3**, measured as used pages before and after the backfill |

## 7. Tests

- s2code: fixture exports are byte-identical across shuffled insert orders and repeated runs; `exportRevision` changes on a body edit and not on a visit or pin; stub guard; tombstone guard; edit during export; crash around rename; child-first order and resume; manifest roots.
- sess: fixture ingest (roles, caps on line boundaries, mirrors skipped, fake secret gone from SQL, search and view); truncated and corrupt files, unknown schema, dot-files ignored, duplicate thread IDs; v5 → v6; link replace and cascade; all six linkable drivers, none for grok or `pending:`; grouping before the limit (25 linked pairs with limit 20 gives 20 threads), provider-only match shown under the thread with the provider's view ID, ambiguous link ungrouped, `--agent`, hybrid, TUI; peak RSS on a many-file scratch index.
- Rollout: sess reader installed first; s2code exports enabled on shuvdev; backfill; compare per-cohort counts with s2code's thread counts; measure `sess.db` growth.

## 8. Open items

1. **FYI for Kyle, no action needed:** threads deleted in s2code stay searchable in sess (their export is kept). Say so if delete should mean forget.
2. **Section 2 is frozen** as of 2026-12-14 PST: `Lead: s2 *` confirmed it with the changes now folded in (single hashed file-name rule, JSON number/escape rules, lone-surrogate guard, oversized-line skip, fixture comparison and secret shape). Changes from here need both leads.
3. Review routing for R3 (it parses unredacted exports): Codex Daybreak plus Gemini Neon, per the PM's rule for export trust boundaries.
