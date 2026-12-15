# s2code offload and all-session search (companion to nas-archive.md)

Status: draft v2 (2026-12-14 PST), Astra review applied (section 5). Planning only.

Spec it extends: `docs/plans/nas-archive.md` (v6). State of play:
`docs/plans/handoff.md`.

## 0. Goal (user, 2026-12-14)

Offload session history out of s2code's local DB and give s2code agents a
search tool over an index of ALL sessions. Keep the local dev environment
lighter without limiting searchable history. sess is the engine; today it is
not s2code-aware and misses much recent agent history.

## 1. Coverage audit

Measured on shuvdev 2026-12-14 18:20–18:45 PST, read-only. sess index =
`~/.local/share/sess/sess.db`; s2code DB = `statev2.sqlite` opened `mode=ro`.

### 1.1 s2code threads by provider instance (all time)

| instance | threads | subagent | first → last |
| --- | --- | --- | --- |
| opencode_shuvcode | 3,411 | 3,140 | 10-18 → 12-15 |
| antigravity | 1,412 | 1,242 | 11-10 → 12-15 |
| claudeAgent (default home) | 1,025 | 918 | 09-23 → 12-11 |
| pi | 544 | 269 | 10-25 → 12-07 |
| codex | 396 | 330 | 10-12 → 12-15 |
| claudeAgent_claude_hc (`homePath ~/.claude2`) | 278 | 263 | 10-18 → 11-04 |
| cursor_* (≈20 instances: pool, accounts) | ≈620 | ≈470 | 10-29 → 12-15 |
| grok | 15 | 14 | 10-22 → 11-30 |
| claudeAgent_claude_api | 9 | 7 | 12-11 |

### 1.2 sess index by agent (now)

| agent | rows | top-level | newest (PST) | started last 7d |
| --- | --- | --- | --- | --- |
| opencode | 10,005 | 8,345 | 12-14 17:56 | 1,261 |
| pi_agent | 4,117 | 3,491 | 12-09 17:17 | 1 |
| codex | 2,815 | 1,614 | 12-14 17:00 | 316 |
| hermes (retired) | 1,515 | 452 | 10-01 | 0 |
| cursor | 821 | 771 | 12-03 03:11 | 0 |
| factory | 727 | 727 | 03-15 | 0 |
| claude_code | 502 | 253 | 12-11 02:37 | 10 |
| shuvlr / prime_agent | 32 / 24 | | 03-07 / 08-13 | 0 |
| antigravity, s2code, grok | 0 | | | |

### 1.3 Per provider: where transcripts live, and the gap

- **opencode_shuvcode: covered.** Transcripts in
  `~/.local/share/shuvcode/opencode.db`; sess `opencode` connector indexes it
  (1,261 conversations started in the last 7 days vs s2code's 1,028 threads /
  4,437 runs). No action beyond the s2code-level link (2a).
- **codex: roots covered, but 1,136 rollouts silently dropped (parser gap).**
  s2code's instance home `providers/codex/codex_<id>/shadow` symlinks
  `sessions/` and `archived_sessions/` back to `~/.codex`, so rollouts land in
  `~/.codex` (sess default root). Disk: 3,951 rollouts (704 in `sessions`,
  3,247 in `archived_sessions`; 3,634 `.zst`). Index: 2,815 distinct. The
  1,136 missing are small (1,128 under 20 KB, 7.9 MB total, 658 from
  2026-07-26) and have no `response_item` messages, but per review (confirmed)
  **1,052 carry a nonblank `event_msg/task_complete.last_agent_message`**
  (1,310 distinct texts, up to 42 KB; e.g. structured work packets) and some
  have `item_completed` `UserMessage` records. `src/connectors/codex.rs`
  (~428–451, 544) ignores these forms and returns `None`. Fix: per-turn
  fallback to `task_complete.last_agent_message` / `item_completed` when no
  canonical message exists for that turn (test against double counting),
  bump `parser_revision`. (The plan's "3,635" was the `.zst` count.)
- **claudeAgent (default home): covered, but losing history.** Writes to
  `~/.claude/projects` (303 JSONL on disk now; Claude Code prunes at ~30 days).
  Index holds 502 rows because stale cleanup is now off. s2code has 1,025
  claudeAgent threads since 09-23 and Claude prunes at ~30 days, so for older
  ones s2code's DB is likely the only surviving copy. (The 106 unmatched
  provider IDs in 1.4 are not yet proven lost: reconcile against `~/.claude2`
  first.)
- **claudeAgent_claude_hc: NOT covered.** `homePath ~/.claude2` →
  `~/.claude2/projects` has 276 JSONL; sess claude connector only reads
  `~/.claude/projects` (`src/connectors/claude_code.rs:35`) and has 0 rows from
  `.claude2`. Fix: extra roots (CLAUDE_CONFIG_DIR-style, or discovered from
  s2code `providerInstances.*.config.homePath`, 2b).
- **antigravity: NOT covered (largest gap).** s2code runs
  `agy acp --gemini-dir <userdata>/providers/antigravity/<hash> --app-data-dir antigravity-acp`
  (`apps/server/src/provider/antigravityAuthSupport.ts` ~787). Two profile
  dirs: `ac0a3dfd…` (15 GB: 1,475 conversation DBs + `conversation_summaries.db`,
  543 modified since 12-07) and `a788ba1a…` (1.2 MB). Plus the non-s2code
  `~/.gemini/antigravity{,-cli,-ide}` roots (plan 3.10). 1,412 s2code threads,
  zero searchable. **The ACP profiles' `conversation_summaries.db` has only
  the `conversation_summaries` table** (1,535 rows, 1,417 with previews); the
  `conversations_fts*` chunk tables plan 3.10 relies on exist only in the CLI
  dir. So for s2code Antigravity work, a summary connector yields titles and
  previews only; full text has to come from the s2code export (2a) until
  step-payload decoding exists.
- **cursor: covered; not stale, usage just stopped.** s2code's Cursor SDK
  runs (`runtime: "local"`) write the normal
  `~/.cursor/projects/<mangled cwd>/agent-transcripts/` JSONL: 196 project dirs
  are s2code worktrees (299 transcripts: 272 in Nov, 27 in Dec). Disk 826 vs
  index 821; only 1 file newer than 12-03 (a 12-14 `repos-reeper` chat, picked
  up next run) and s2code created only 1 Cursor thread since 12-04.
  `~/.config/cursor/{chats,acp-sessions}` (4 stores, 10 ACP sessions, 22 MB)
  are the `cursor-agent` CLI's; out of scope as in plan 3.10.
- **pi: covered.** s2code `pi` last thread 12-07; sess `pi_agent` newest 12-09.
- **grok: NOT covered**, 15 threads; no sess connector. Low priority; the
  s2code connector (2a) covers it at thread level.

### 1.4 Linking s2code threads to provider transcripts

`orchestration_v2_projection_provider_threads.payload_json.nativeThreadRef.nativeId`
holds the provider's own session ID (pending placeholders aside: 13 of 3,736
opencode, 9 of 1,471 antigravity). Format per driver: opencode `ses_…`
(= sess opencode `external_id`), codex rollout UUID, claudeAgent session UUID,
antigravity conversation UUID (= `conversations/<uuid>.db` file name), pi the
absolute session JSONL path, cursor `agent-<uuid>`.

Join against the sess index today (native ID = `external_id`):

| driver | provider threads | found in sess |
| --- | --- | --- |
| opencode | 3,723 | 3,723 (100%) |
| codex | 411 | 411 (100%) |
| claudeAgent | 350 | 244 (70%; rest pruned by Claude or in `~/.claude2`) |
| antigravity | 1,462 | 0 (no connector) |

So provider-level transcripts already exist in sess for most s2code work; what
s2code alone adds is thread structure (project, title, lineage, delegation,
workflow step, worktree, settled state) and the turns whose provider transcript
is gone (Claude prune) or unindexed (Antigravity, grok).

### 1.5 Summary of gaps

1. Antigravity under s2code: 1,412 threads / 1,475 DBs / 15 GB, unsearchable;
   provider-side only titles/previews are cheaply readable.
2. Codex parser gap: 1,136 rollouts with `task_complete` text unindexed.
3. `~/.claude2` (claude_hc instance): 276 transcripts, unindexed.
4. Claude transcripts pruned after ~30 days: older s2code Claude threads
   likely survive only in statev2; more every day.
5. No s2code-level view: thread titles, projects, subagent trees and delegated
   tasks are not searchable anywhere but s2code's own FTS.
6. grok (15 threads): no connector; s2code-level only.
7. Cursor: no real gap.

### 1.6 statev2 bytes by settle age (payload `length()`, MB, 2026-12-14)

Threads: unsettled 54; settled <7 d 1,742; 7–30 d 3,862; >30 d 1,974.
(`settledAt` from `payload_json`; s2code v2 history starts ~2026-10.)

| table | unsettled | settled <7 d | 7–30 d | >30 d | total |
| --- | --- | --- | --- | --- | --- |
| turn_items: command_execution | 32 | 597 | 1,022 | 336 | 1,987 |
| turn_items: dynamic_tool | 46 | 384 | 878 | 426 | 1,734 |
| turn_items: reasoning | 7 | 122 | 277 | 121 | 527 |
| turn_items: everything else | 18 | 106 | 290 | 87 | 501 |
| nodes | 25 | 342 | 704 | 230 | 1,301 |
| messages (payload + search_text) | 9 | 44 | 102 | 25 | 180 |

Payload bytes (~6.2 GB) are well under the 14.7 GB file: page overhead and
~3.5 GB of indexes scale with row count and stay when bodies are stubbed in
place. Buckets are by *settle* age, not write time, so they are not a growth
rate; growth has to be measured over time. Node payloads are graph/status
metadata, not body copies (review finding 2), so they are not eviction
candidates.

## 2. Design

### 2a. sess `s2code` connector

**Source: per-thread export files written by s2code, not the live DB.**

Options considered:

| | A. s2code writes export files (recommended) | B. sess reads a statev2 replica |
| --- | --- | --- |
| What sess reads | `<S2CODE_HOME>/userdata/transcripts/<threadId>.jsonl.zst`, one per thread, rewritten on settle and on post-settle change | `.backup`/`sqlite3_rsync` copy of the 14.7 GB DB |
| Coupling | A small, versioned export schema owned by s2code | sess tracks s2code's internal tables across migrations (now >90) |
| Archive fit | Plain file transcripts: rsync, receipts, `versions/`, sha256 ledger (plan 3.3–3.5, 3.8) all apply unchanged | A 15 GB SQLite store: replica + hourly borg; whole-DB churn |
| Eviction proof (2d) | Exact bytes of a thread are hashed and receipted | No per-thread proof; the replica changes when bodies are evicted |
| Cost | s2code export writer + backfill job | A 15 GB local copy every cycle (or sqlite3_rsync), schema-chasing parser |

Export record (JSON lines, zstd, schema `s2code-thread-export.v1`):
1. header: `threadId`, `projectId` + project path/name, `title`, created /
   updated / settled / archived / deleted times, `providerInstanceId`, driver,
   `worktreePath`, lineage (`relationshipToParent`, `parentThreadId`,
   `rootThreadId`, `sideChat`, `workflowStep`), `delegatedFrom`, and
   `providerThreads[]` = `{providerThreadId, driver, nativeId}`;
2. one record per run (ordinal, provider, model, status, times);
3. messages (user / assistant, full text, createdBy, scheduledTaskId);
4. turn items in `(run, ordinal)` order, full payload (this file is the
   archival copy of the bodies that 2d evicts).

Writer: s2code, for any thread that changed and has been idle ~10 minutes
(settled or not, so active work is searchable too), on the `settled`
transition, and as a one-off backfill of all 7,632 threads. Each export is
built from one consistent read transaction and carries the thread's
projection revision (`exportRevision`) in its header. Write to temp + rename;
stable byte output for unchanged content (so rsync `--checksum` does not
churn `versions/`). **An export is never regenerated from stubbed rows**: once
a thread has stubs, a re-export first rehydrates (2d) or is skipped.
Exports stay on local disk compressed (~zstd) at least as long as any stub
references them (2d); they are excluded from plan 3.8 pruning.

Connector mapping:
- Identity `(host, "s2code", threadId)`; `external_id = threadId`;
  `record_kind = child_agent` for `relationshipToParent = subagent`,
  else `top_level`; `parent_external_id = parentThreadId`;
  `logical_session_id = rootThreadId`; workspace = worktree path, else project
  path; title from the thread.
- Messages: user / assistant verbatim. Turn items → `Role::Tool` messages with
  bounded text: `command_execution` = command + exit code + first/last 4 KB of
  output; `dynamic_tool` = server/tool name + arguments + first 4 KB of result;
  `file_change` = paths + summary; `reasoning` included, capped at 8 KB;
  `checkpoint`, `notification`, interrupt records skipped. Caps are a
  connector constant folded into the fingerprint (`parser_revision`).
- Redaction as plan 3.6 (same indexer path).
- Fingerprint = export sha256 + parser revision.

**Relationship to provider transcripts (link, then dedupe at query time).**
Provider transcripts stay indexed by their own connectors (they cover work
done outside s2code and before s2code imported it). The s2code conversation
records its `providerThreads[].nativeId`; a new `conversation_links` table
`(conversation_id, link_kind = "s2code_provider", agent, external_id)` joins
the two (1.4: 100% for opencode/codex today). Native IDs are normalised per
driver and host before linking (pi: the session header ID, not the stored
path; cursor: strip `agent-`; `src/connectors/pi_agent.rs` ~762, `cursor.rs`
~266); ambiguous or unmatched links stay separate. Search groups linked hits
*before* the final result limit (`src/search/query.rs` ~203) and keeps the
actual matching snippet and view ID of whichever member matched (shown as
the s2code thread, "matched in opencode `ses_…`"). Double storage is accepted at first
(provider text is bounded the same way); if the measured index growth is too
high, the fallback is a per-connector flag to index only messages + tool
headers for threads whose linked provider conversation exists (question 4.3).

### 2b. Antigravity connector and provider-home discovery

**Priority: small, early, but not the main fix for s2code Antigravity.**
The ACP profiles have no summary chunks (1.3), so the connector indexes
`conversation_summaries` title/preview for every root and the CLI's
`conversations_fts` chunks where they exist (plan 3.10). Full text for the
1,412 s2code Antigravity threads comes from the s2code export (2a), which is
why the export connector is the higher-value item. Allowlisted step-payload
decoding stays deferred.

**Root discovery: s2code publishes, sess reads, globs are the fallback.**
- s2code writes `<S2CODE_HOME>/userdata/agent-homes.json` (new, small,
  rewritten when provider instances change): per instance
  `{instanceId, driver, roots: [...]}` with the resolved transcript roots:
  Claude `homePath/projects`, Codex `homePath` + `shadowHomePath`, Antigravity
  `<geminiHome>/antigravity-acp`, pi session dir, Cursor (none: uses
  `~/.cursor`). `AgentSessionScanner.ts` and `managedProviders.ts` already
  compute these; the manifest reuses them.
- sess: new discovery step reads every manifest it finds (`$S2CODE_HOME`,
  else `~/.shuv2code*/userdata/`, `~/.t3/userdata/`), feeds the roots to the
  matching connector (`claude_code`, `codex`, `antigravity`, `pi_agent`), and
  falls back to globbing `providers/antigravity/*/antigravity-acp` and
  settings `providerInstances.*.config.homePath` when no manifest exists.
- Roots are canonicalised before scanning, so Codex's `shadow/sessions →
  ~/.codex/sessions` symlink does not create duplicates.
- `sess sources` lists discovered roots with their origin
  (`default` / `env` / `s2code-manifest` / `glob`), so the push list follows
  automatically (plan 3.2).
- Immediate effect: `~/.claude2` (276 transcripts) and both Antigravity
  profiles become indexed.

Antigravity archiving: the conversation DBs are SQLite stores (never pruned,
plan 3.8). Most are settled and stop changing, so `sqlite3_rsync` per changed
DB (DB + WAL mtime) is cheap after the first full copy (15 GB once).

### 2c. Agent-facing search tool inside s2code

| Option | For | Against |
| --- | --- | --- |
| **1. s2code MCP tool calling `sess-recall` (recommended)** | Every provider s2code runs already gets s2code's MCP toolkit, shell or not; s2code can attach thread links and open/rehydrate them | s2code spawns a process per call (cold start; measure) |
| 2. Agents run `sess-recall` from the shell + skill | Zero s2code work; already the plan 3.9 contract | Not for providers without a shell; no s2code links; easy to forget |
| 3. HTTP hub service (`sess serve` on shuvdev) | Warm Tantivy + embedding model, fast; reachable from remote device hosts | A new daemon with auth, health and versioning |

Recommendation: 1 now, keeping 2 (it's the same CLI); 3 only if measured
cold-search latency is too high (>2 s p95), and then behind the same
`sess-recall` contract so the tool doesn't change.

Tool shape (thread toolkit, next to `t3_thread_search` in
`apps/server/src/mcp/toolkits/thread/tools.ts`, read-only):
- `t3_session_search { query, host?, agent?, projectPath?, since?, until?, limit≤20, mode: "lexical"|"hybrid" }`
  → `{ corpus: "central"|"local", results: [{ conversationId, host, agent, title, workspace, startedAt, score, snippet, s2code?: { threadId, projectId, link, rootThreadId, relationship, evicted }, providerLinks: [{agent, externalId}] }] }`.
- `t3_session_view { conversationId, offset, limit≤50 messages, maxChars }`
  for reading a hit (bounded pages; agents never get raw files).
- `t3_thread_search` stays as is (live, unarchived s2code threads); its
  description points at `t3_session_search` for history.
- Process call: fixed executable path, allowlisted argv built from typed
  fields (no shell, no pass-through flags), `--json`; across SSH the query
  goes as structured stdin, not argv. Hard limits enforced while streaming:
  query ≤ 1 KB, limit ≤ 20, page ≤ 50 messages, 1 MB output, 10 s timeout;
  stderr dropped from the tool result.
- Scope: default to the caller's project/workspace (as `t3_thread_search`
  does, `mcp/toolkits/thread/handlers.ts` ~234), `scope: "all"` explicit for
  fleet-wide. `t3_session_view` enforces the same scope, and conversation IDs
  are bound to the corpus that returned them (`corpus` + ID), so a local ID
  can't be replayed against central.
- **Raw access is separate.** Agents and `sess-recall` get redacted
  search/view only. Fetching unredacted export bytes for rehydrate (2d) is a
  server-only path (`sess-archive-fetch`, own SSH forced command / file
  permissions), never exposed as a tool or in the skill.
- Redaction: results come from a redacted index only (plan 3.6). The 3.12
  gate applies: the tool refuses `backend = local` until that index has run
  the redaction migration.
- Fit with 3.9 / 3.12: the tool is just another `sess-recall` caller;
  `recall.toml` picks the corpus. Until the central index exists, shuvdev
  (where s2code runs) uses `backend = local` after redaction lands.

### 2d. Eviction from statev2

**Scope.** Settled threads (`settledAt` older than N days, default 30;
`settledOverride` respected) with no running/pending run, no pending outbox
effect and not open in a client. Never unsettled threads.

**What is evicted in v1** (bodies stubbed in place, rows kept):
`projection_turn_items.payload_json` for `command_execution`, `dynamic_tool`
and `reasoning` only (~80% of turn-item bytes, 1.6). Stub = ids, type,
status, ordinal, a short preview (new helper; `compactTurnItemBodyForWire`
only previews reasoning/subagent bodies, `WireProjection.ts` ~190), plus
`evicted: { exportSha256, exportRevision, at }`. Each type gets a
field-for-field restore test (evict → rehydrate → deep-equal) before it is
enabled. Not evicted: nodes (metadata, not bodies), checkpoints, messages +
FTS, threads, runs, provider_threads, subagents and the remaining item types.

**Gate (per thread):**
1. A local compressed export exists for the thread at its current
   `exportRevision`, and its sha256 matches a fresh hash.
2. The hub confirms that exact `(host, path, sha256)` was received onto the
   NAS (plan 3.4 receipt) and still hashes the same (`versions/` included, so
   an older digest stays restorable after the path is replaced).
3. Then, **in the same write transaction that installs the stubs**, s2code
   re-checks the projection revision equals `exportRevision`, the thread is
   still settled and has no active/pending run. Any mismatch aborts; the next
   export cycle retries.
Indexing in the central index is not part of the gate: it governs search
continuity, not restorability. A local ledger table
`orchestration_v2_body_archive (thread_id, export_sha256, export_revision,
verified_at, evicted_at)` records decisions. First 7 days dry-run (report only).

**Rehydrate.** `getTurnItem` (`Orchestrator.ts` / ThreadManagement /
`ProjectionStore`), the on-demand body path f2da69d uses, learns one rule: an
`evicted` stub is filled from the **local** export (kept while any stub
references it), verified by sha256. The hub copy (server-only fetch, 2c) is
only the fallback when the local export is lost. Resuming a settled thread
(new run, steer, fork, merge-back) first restores all stubs atomically and
clears `evicted_at` *before the run is accepted*. If bytes are missing or
corrupt: previews stay, the run is refused with a retryable error, nothing
else changes. Tests: resume with the NAS disconnected (local export path),
resume with local export deleted and NAS up, older digest restored after path
replacement.

**Reclaiming space.** The DB is `auto_vacuum = NONE` after tonight's
`VACUUM INTO`, so freed pages only go to the freelist. Run s2code's existing
compact path once (`DatabaseMaintenance` → `VACUUM` into
`auto_vacuum = INCREMENTAL`, server stopped, ~2× free space), then
`PRAGMA incremental_vacuum(N)` in small batches after each eviction batch.

**Expected size: measure, don't promise.** Upper bound today with N = 30:
the >30-day bucket holds ~0.9 GB of command/tool/reasoning payload before
stubs; at N = 7, ~3.0 GB more. Index entries, retained rows and local exports
remain. Before enabling, measure on a copy: stub size per type, freelist after
eviction, file size after compaction, and local export footprint, and report
a net number. The legacy v1 `orchestration_events` table is out of scope
(it has live writers and its pruning already runs:
`OrchestrationEventStore.ts` ~346, `ProjectionMaintenance.ts` ~587).

**s2code modules that change**
- `orchestration-v2/ProjectionMaintenance.ts`: new `evictSettledBodies`
  next to `pruneEventStore` / `purgeThreads`.
- `persistence/DatabaseMaintenance.ts`: incremental vacuum step;
  `persistence/Migrations/`: ledger table.
- New `orchestration-v2/ThreadExport.ts`: export writer + backfill, revision
  stamping; scheduled via `storageCleanup.ts`.
- `orchestration-v2/WireProjection.ts`, `Orchestrator.ts` /
  ThreadManagement `getTurnItem`, `ProjectionStore`: stub detection +
  rehydrate; `ProviderTurnStartService.ts` and thread transfer (fork /
  merge-back): restore before accepting work.
- `project/AgentSessionScanner.ts` / `policy/managedProviders.ts`: write
  `agent-homes.json`.
- `mcp/toolkits/thread/tools.ts` + `handlers.ts`: `t3_session_search`,
  `t3_session_view`.
- Settings: `history.offload.enabled`, `history.offload.afterDays`.
- All in the `shuv1337/s2code` fork; no upstream PR.

### 2e. sess changes added by this doc

Codex `task_complete` / `item_completed` fallback (parser revision bump);
`s2code` export connector; Antigravity summary connector (titles/previews +
CLI chunks); s2code manifest + glob root discovery (+ `sess sources` origin);
`conversation_links` with per-driver ID normalisation and grouping before the
result limit; scope/corpus-bound IDs and hard limits in `sess-recall`;
`sess-recall verify` (receipt/hash check). Hub-side, outside `sess-recall`:
server-only `sess-archive-fetch`.

## 3. Sequencing (merged with nas-archive.md section 10)

Two independent tracks.

**Track R (recovery), start now, runs alongside everything else.**
Borg inventory first: `borg list` archives, then list agent transcript paths
in each monthly/weekly/daily archive and diff against today's disk and both
legacy indexes. Extract missing files into local staging
(`~/.cache/agent-ws/recovered/`), read-only on borg, never into `$HOME`, never
while `borg-backup.service` is active. Every nightly prune can drop a
daily/weekly/monthly archive, so the oldest copies are lost a little at a
time, not on one date. The 1,456 figure is a count of deleted index rows,
not paths, so the recoverable number is whatever the diff finds. Folding the
staged files into the NAS archive waits for B5.

**Track B (build).**
1. **sess coverage quick wins (local index, no infra):** Codex fallback
   parsing (+1,136 rollouts); s2code manifest/glob root discovery
   (`~/.claude2` and the Antigravity profiles); Antigravity summary connector.
2. **Redactor** (plan 3.6) + `redact --migrate` on the local index; it gates
   exposing search to agents.
3. **s2code export writer + backfill; sess `s2code` connector +
   `conversation_links`.** Local index now covers all s2code threads,
   including Antigravity bodies and active work.
4. **`t3_session_search` / `t3_session_view`** in s2code with
   `backend = local` on shuvdev. Agents get all-history search here, before
   any NAS work.
5. **NAS pipeline** (nas-archive section 10 steps 4–6), exports and
   Antigravity DBs included as normal sources; fold in Track R output and the
   legacy imports; switch `recall.toml` to `central`.
6. **Eviction** in s2code: size measurement on a copy, restore tests per
   type, 7-day dry run, then on with N = 30; one compact to
   `auto_vacuum = INCREMENTAL`, then incremental vacuums.
7. **Plan 3.8 retention** for file transcripts, unchanged and last.

B1–B4 give the "search all history" goal locally; B5–B6 give the lighter
local DB. Eviction depends on B5 because its gate is verified NAS delivery
(receipt + hash), not on the central index.

## 4. Open questions (each with a recommendation)

1. **Resume the borg recovery now?** Recommend yes, as Track R (read-only
   borg + local staging, independent of all build work).
2. **s2code source: export files or a statev2 replica?** Recommend export
   files (2a, option A).
3. **Index full (bounded) turn-item text for s2code threads even when the
   provider transcript is indexed, or only messages + tool headers?**
   Recommend bounded full text + grouped results; measure index growth on the
   backfill and switch to headers-only if sess.db grows > ~3 GB.
4. **Eviction age and scope.** Recommend N = 30 days after settle; v1 evicts
   only command/tool/reasoning bodies; all settled threads (subagents
   included) once the gate passes.
5. **Search tool transport.** Recommend s2code MCP tool → `sess-recall`
   process; HTTP hub only if cold p95 > 2 s.
6. **Default search scope.** Recommend the caller's project by default,
   `scope: "all"` on request (matches `t3_thread_search`).
7. **Agent search before the central index exists?** Recommend yes on
   shuvdev with `backend = local`, after the redaction migration.
8. **Antigravity: push all 15 GB of conversation DBs to the hub?**
   Recommend yes (once, then changed DBs only); they are the only full
   provider record and s2code may delete profiles.
9. **grok and Cursor CLI ACP sessions:** recommend no provider connectors;
   the s2code connector covers grok's 15 threads; Cursor CLI stays a known gap.
10. **Delete provider-side transcripts after eviction?** Recommend no; plan
    3.8 governs local transcript retention.

## 5. Review log (Astra, 2026-12-14)

Reviewer: `openai/gpt-6.2-astra#high`, read-only, against draft `06ab2af`.

| # | Finding | Resolution |
| --- | --- | --- |
| 1 | Eviction proof could authorize stale bytes (edit after export) | Export revision; recheck revision + settled + no active run in the stub-install transaction; never export from stubs (2a, 2d) |
| 2 | Nodes are metadata, not duplicate bodies | Nodes and checkpoints dropped from eviction; per-type restore tests (1.6, 2d) |
| 3 | Offline resume undefined | Local export kept while stubs reference it; restore before accepting a run; retryable refusal; NAS-down tests (2d) |
| 4 | Codex "content-free" was wrong: 1,052 rollouts have `task_complete` text | Confirmed; fallback parsing added to B1 (1.3, 2e) |
| 5 | ACP summary DBs have no chunk tables | Confirmed; Antigravity bodies come from s2code exports; 106 Claude IDs not proven lost (1.3, 2b) |
| 6 | Raw fetch and agent search shared one CLI; scope undefined | Server-only fetch; project scope default; corpus-bound IDs; hard limits, structured SSH input (2c) |
| 7 | Size forecast overclaimed; legacy events not prunable | Plateau claim dropped; measure-first; legacy events out of scope (1.6, 2d) |
| 8 | Literal-ID collapse misses pi/cursor and hides snippets | Per-driver normalisation; group before limit; keep matching snippet (2a) |
| 9 | Recovery urgency ≠ deadline; active threads missing; eviction gate wrongly tied to the index | Track R independent; idle-debounced exports of unsettled threads; gate = verified delivery (2a, 3) |
