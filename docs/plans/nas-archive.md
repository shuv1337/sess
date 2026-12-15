# Plan: Central session archive on the UNAS, with a fleet-wide sess index

Status: draft v4 (2026-12-04). v2 reviewed by GPT-6.2 Astra; all nine findings
addressed (see section 8). v4: Hermes excluded (retired); Antigravity and
Cursor added (section 3.10). v5: old shuvbot backup tree reviewed (3.11);
local-index switch designed (3.12). v6: second Astra review applied
(section 9); Cursor connector built.
Base: `shuv1337/sess` `master` @ `cb8e631`

Companion (2026-12-14): `docs/plans/s2code-offload.md` widens the goal to
s2code (connector, all-history search tool in s2code, statev2 eviction) and
reorders the build order below; its section 3 supersedes section 10 here.

## 1. Goal

Every coding-agent transcript written on `shuvdev`, `shuvbot` and `shuvmbp`
is copied to the UNAS within minutes, kept there indefinitely, and searchable
by any agent through one command. Local copies of self-contained transcript
files are removed 30 days after they are verified in the archive.

Nothing in sync, indexing, redaction or search calls an LLM.

### Decisions already made

| Decision | Choice |
| --- | --- |
| Copy or move | Copy near real time; remove local copies 30 days after verified archive |
| Index host | `shuvdev`, on local disk (see 3.5) |
| Pushing hosts | `shuvdev`, `shuvbot`, `shuvmbp` |
| Hermes | Retired; excluded from push, index and retention |
| New harnesses | Google Antigravity, Cursor (IDE agent, `cursor-agent` CLI, Cursor SDK) |

### Recovery targets

| Source type | Archive lag | Durable history |
| --- | --- | --- |
| Transcript files (JSONL/JSON) | ≤5 min while the host is awake | Every received version kept; rewritten files keep prior versions |
| SQLite stores (OpenCode, shuvcode, Antigravity, Cursor chat stores) | ≤5 min to the hub replica | Hourly deduplicated snapshots on the NAS. A session created and deleted within the same hour can be lost; accepted because SQLite stores are never pruned by this system |

## 2. Facts this plan rests on (verified 2026-12-02/03)

| Host | OS | Reach | NAS mount | `sqlite3_rsync` |
| --- | --- | --- | --- | --- |
| shuvdev | Linux x86_64 | local | `/mnt/nas/Backups` = `10.0.2.10:/var/nfs/shared/Backups`, NFSv3 via autofs, 1.4 TB free | yes (3.54.1) |
| shuvbot | macOS arm64 | SSH + Tailscale | none | no (system sqlite 3.54.0) |
| shuvmbp | Linux aarch64 | SSH + Tailscale | none | yes (3.54.1) |

- Directory totals (e.g. shuvdev `.codex` 19G, `.local/share/shuvcode` 19G)
  overstate transcript size; most is caches, snapshots and dead databases.
- Connector discovery is broader than any hand-written list: the Pi family
  alone reads `.shuvhelm/pi-agent/sessions` (152 files on shuvdev),
  `.shuvhelm/mate/sessions` (96), `.shuvlr/sessions` (32),
  `.prime/agent/sessions` (137), `.local/share/shiv`, `.openclaw/…`, plus
  env overrides (`src/connectors/pi_agent.rs`). Codex honours `CODEX_HOME`;
  OpenCode reads fork data dirs and immediate `.db` children; Hermes reads base
  and profile `state.db`. `sess agents --json` reports detection only, not roots.
- OpenCode/shuvcode stores are live WAL databases (shuvcode `opencode.db` is
  6.2G). Writes can sit in `-wal` without touching the main file's mtime.
- Hermes is retired. Its 1,511 conversations remain in shuvdev's local index;
  phase 0 still takes one WAL-safe backup of that index before any migration,
  but Hermes gets no connector work or ongoing sync.
- Antigravity and Cursor have no sess connector today (details in 3.10).
- sess identifies conversations by absolute source path. Upsert replaces a
  conversation's messages (`src/storage/sqlite.rs`), and stale cleanup drops
  rows whose source vanished (it already spares incomplete/undetected agents).
  Indexer scan state (completeness, parser revision, roots) is keyed by agent.
- Claude, Codex and Pi connectors already follow symlinks when walking.
- Codex compresses finished rollouts in place (`X.jsonl` → `X.jsonl.zst`).
  sess read only `.jsonl` until `6723293`, so it had indexed 1 of 3,635
  rollouts on shuvdev. The logical key for a Codex rollout strips `.zst`, so
  the compressed and uncompressed copies in `raw/` index as one conversation.
- The NFS export squashes every write to UID 977 (`systemd-oom` on shuvdev).
  Archive files are therefore owned by that UID, not `shuv`.
- The local index's stale cleanup deleted 1,456 conversations between
  2026-12-02 and 12-04 (931 in the first catch-up run after the outage), mostly
  sessions whose source files the harnesses had already removed (Claude Code's
  oldest surviving transcript is from 2026-07-28). Those rows exist only in
  older backups of the local index, if anywhere.
- `/usr/bin/rrsync` rejects any command other than rsync, so it cannot carry
  `sqlite3_rsync`, which needs its own remote executable.
- `rsync --append`/`--append-verify` skip a destination that is already as
  long as the source, so a rewritten (compacted) file would not be re-copied.
- `Backups/shuvbot/` is a dead OpenClaw-era backup (see 3.11).

## 3. Design

### 3.1 Topology

```text
shuvbot ──ssh, host key → sess-archive-receive──┐
shuvmbp ──ssh, host key → sess-archive-receive──┤
shuvdev ──local          → sess-archive-receive──┴─► shuvdev hub
   raw files ─► NAS  sess-archive/raw/<host>/home/<rel>            (+ versions/ on change)
   SQLite    ─► local /var/lib/sess-archive/replica/<host>/home/<rel>.db
                 └─ hourly .backup ─► borg create ─► NAS sess-archive/sqlite-borg (dedup repo)
   receipts  ─► local /var/lib/sess-archive/receipts/<host>.jsonl
   index     ─► local /var/lib/sess-archive/index
```

`shuvdev` is the only writer to the NAS. Other hosts never mount it.

### 3.2 Source inventory: one source of truth

New sess command: `sess sources --json` prints, per connector, every resolved
root and every source file or database it would read, with size, mtime and
whether it is a file transcript or a SQLite store. It reuses connector
discovery, including env overrides and fork data dirs, so the push list can
never drift from what sess indexes.

`sess-push` builds its transfer list from `sess sources --json` on each run.
Excludes still apply defensively (`auth.json`, `*.env`, `*.pem`, `*_key*`,
`credentials*`).

### 3.3 Push (every 2 minutes, `flock` to prevent overlap)

Host-side `sess-push` (bash, `contrib/archive/`), systemd user timer on Linux,
LaunchAgent `StartInterval` on macOS.

**Transcript files:**
`rsync -rt --checksum --no-links --files-from=<list> --backup --backup-dir=versions/<UTC timestamp>`
with normal temp-file-and-rename transfers (no `--append`). A file rewritten
or shortened on the host is re-copied, and the displaced archive version is
moved to `versions/`. Symlinks are never copied; only regular files from
resolved roots.

**SQLite stores:** `sqlite3_rsync <db> shuvdev:<replica path>` through the
receiver (3.4). Change detection checks both the database and its `-wal`
mtime; idle databases are still pushed at least hourly.

### 3.4 Receiver and NAS guard

Each host has its own SSH key on shuvdev with
`command="sess-archive-receive <host>",restrict`. The receiver:

1. Parses `SSH_ORIGINAL_COMMAND` and allows exactly two shapes: an rsync
   server invocation (handed to `rrsync` rooted at `raw/<host>/`) or a
   `sqlite3_rsync` replica invocation rooted at `replica/<host>/`. Anything
   else exits non-zero.
2. Before raw writes, verifies the NAS: `stat` to trigger autofs, then
   `findmnt` source is exactly `10.0.2.10:/var/nfs/shared/Backups`, type
   `nfs`, and `sess-archive/.archive-marker` contains the expected ID. On
   failure it exits non-zero, so the sender records no success.
3. After rsync exits successfully, hashes every installed destination file
   it reported (rsync `--itemize-changes`) and appends a receipt
   (`host`, physical path, logical key, size, sha256 of the installed file,
   received_at). For SQLite, `sqlite3_rsync` success produces a separate
   `replica` receipt carrying the replica file's sha256 (replicas are written
   only by `sqlite3_rsync`, so the file is quiescent when hashed). A nightly reconciler compares
   the NAS tree with the receipt log and re-emits receipts for anything an
   interrupted transfer left unrecorded.

The local shuvdev push goes through the same receiver script, not a bypass.

### 3.5 Central index (shuvdev, local disk)

- `sess index --source-home <host>=<dir>` (repeatable): builds each connector
  with roots rebased onto `<dir>` and stamps conversations with `host`.
  `<dir>` is `view/<host>/`, a tree of symlinks to `raw/<host>/home/…` on the
  NAS and `replica/<host>/home/…` locally. Test that walks stay inside the view.
- Schema: `host` column on conversations; indexer scan state keyed by
  `(host, agent)` instead of agent; host configuration and archive mode are
  persisted in the data dir so every entry point (TUI, search refresh, `index`)
  behaves the same.
- **Archive mode** (persisted): no stale-source cleanup. For file
  transcripts, `versions/` preserves earlier content; the index reflects the
  latest version.
- **Index by receipt:** a 5-minute timer runs
  `sess index --host <h> --paths-from receipts/<h>.jsonl` for receipts newer than
  the last cursor. Replay is idempotent; the cursor advances only after SQLite
  and Tantivy commit. A receipt forces a re-parse of its logical source even if
  size and mtime match the stored fingerprint (the fingerprint includes the
  receipt's sha256). Each indexed row stores the digest(s) it was built from.
- **Source identity:** conversations are keyed by `(host, agent, logical source
  key)`, not by absolute path. The logical key is the sender-relative path
  (`home/<rel>`) for file transcripts and the existing virtual session key for
  database-backed sources. The sender's resolved roots (including env overrides
  outside `$HOME`) are pushed as `roots.json` and mapped into the view, so
  physical transfer paths and logical keys never get confused. A changed part
  file or database routes to its owning connector's whole conversation or store
  family.
- Each host is scanned independently, so identical OpenCode session IDs on two
  hosts stay separate. Tests: same ID on two hosts, one host offline, delayed
  edit to a known path.
- `--host` filtering is applied inside the Tantivy query, before result limits.

### 3.6 Redaction

Implemented once, in the indexer: every `Conversation` passes through a
deterministic redactor before being written to SQLite or Tantivy.

- Built-in patterns: bearer tokens, `sk-…`, `ghp_/gho_/github_pat_…`, AWS
  access keys, PEM blocks, JWTs, `KEY=value` for secret-looking names.
  Optional extra patterns file. Replacement `***REDACTED:<type>***`.
- Same code path for local indexes. Bump `parser_revision()` per connector and
  fold a redactor version into every source fingerprint so existing rows pass
  the upsert gate and are re-parsed.
- Rows with no surviving source (e.g. retired Hermes) cannot be re-parsed:
  `sess redact --migrate` rewrites stored message text in SQLite through the
  redactor, then `sess index --rebuild` regenerates Tantivy. Verify via SQL
  query, `search` and `view`, not binary grep.
- `raw/`, `versions/`, replicas and borg snapshots stay unredacted; agents get no
  instructions pointing at them. NFSv3 `sec=sys` lets root on any client of the
  Backups export read them; accepted for this LAN.

Dropped: JSONL repair (parse errors are 0 today; counts are recorded) and
tool-call dedupe.

### 3.7 SQLite history

Hourly on shuvdev: `sqlite3 <replica> ".backup <tmp>"` per replica (page copy
keeps layout, which deduplicates well), then
`borg create sess-archive/sqlite-borg::<host>-<ts> <tmps>`, then delete temps.
Prune policy: hourly for 7 days, daily for 90, weekly forever. Recovery:
`borg extract`. Phase 0 measures `.backup` time and borg growth per hour before
the policy is final.

### 3.8 Local retention (30 days, file transcripts only)

Scope: Codex rollouts, Claude Code JSONL, Pi-family JSONL, Factory sessions,
Cursor `agent-transcripts` JSONL. Not SQLite stores (including Antigravity and
Cursor `store.db`) and not OpenCode legacy JSON parts (one conversation spans
many files).

The hub keeps a ledger keyed by `(host, path, sha256)` with
`first_verified_at` (set when the receiver first stores those exact bytes;
reset when the hash changes). Daily host-side `sess-prune` deletes a file only
when:

1. The ledger entry for its current hash has `first_verified_at` ≥ 30 days ago,
   and the central index row was built from that same digest.
2. Its local mtime is ≥ 30 days ago.
3. Just before unlink, a fresh local sha256 matches the ledger and the hub
   confirms the NAS copy still hashes the same.
4. The central index has the conversation for `(host, source path)`
   (new `sess view --host <h> --source <path>`).
5. No process has it open.

Any error fails closed and skips the file. `sess-restore` ships and is tested
byte-identical before pruning is enabled; then 7 days of dry-run reports, then
deletion.

### 3.9 Agent access

- `sess-recall` on all three hosts: on shuvdev runs
  `sess --data-dir /var/lib/sess-archive/index --no-auto-index --no-semantic -g search … --json`;
  elsewhere the same over `ssh shuvdev`. Subcommands `search`, `view`, with
  `--host`.
- A `sess-recall` skill: when to use it (prior work, "last time", decisions),
  results are redacted, never read `raw/`.
- One `AGENTS.md` line pointing at the skill.

### 3.10 New harnesses: Antigravity and Cursor

Measured 2026-12-04:

| | shuvdev | shuvbot | shuvmbp |
| --- | --- | --- | --- |
| Antigravity CLI conversations (`~/.gemini/antigravity-cli/conversations/*.db`) | 265 (197M) | 0 | present (`.gemini` 18M) |
| Antigravity IDE/agent (`~/.gemini/antigravity/conversations/*.db`) | 1 | present (12M) | not found |
| Cursor agent transcripts (`~/.cursor/projects/*/agent-transcripts/**/*.jsonl`) | ~825 (19M) | 390 | few (`.cursor` 7.2M) |
| Cursor chat stores (`~/.cursor/chats/<ws>/<id>/store.db` + `meta.json`) | 8 | present (25M) | none |

**Cursor connector** (new, low risk). Cursor IDE agent, `cursor-agent` and
Cursor SDK runs all write the same JSONL transcripts under
`~/.cursor/projects/<project>/agent-transcripts/`, including `subagents/` and
`compaction/` segments; the SDK runs seen here (e.g. pi bridge sessions) land
there too. Records are `{"role", "message": {"content": [...]}}`. The
connector reads these, maps the project directory name and the chat's
`meta.json` `cwd` to a workspace, and attaches subagent files to their parent.
Compacted chats keep only recent turns in the JSONL; earlier history lives in
`<chat>/compaction/segment_NNN.md`, which the connector prepends in order
(and counts as source files of that conversation). Chats with only a `store.db`
(a content-addressed blob store, no JSONL) are archived but not indexed in this
pass. **Cursor IDE-only chats** in `User/globalStorage/state.vscdb` (Linux
`~/.config/Cursor`, macOS `~/Library/Application Support/Cursor`) are mixed
editor state; they are out of scope for this pass and recorded as a known gap.
A compacted Cursor chat is a group of files and is excluded from pruning until
group restore exists. `~/.cursor/projects` is 9–11G because of
`mcps/`, `canvases/`, `node_modules/` etc.; `sess sources` lists only
transcript files, so none of that is pushed.

**Antigravity connector** (new, higher risk). Each conversation is its own
SQLite database (WAL) under `~/.gemini/antigravity*/conversations/`, with
`trajectory_meta` and `steps`; step bodies are protobuf (`step_payload`) with
no published schema. Plan:
- Archive the databases as SQLite stores (3.3, 3.7); they are never pruned.
- First pass indexes Antigravity's own text projection in
  `conversation_summaries.db` (per product dir): `user_body` / `agent_body`
  chunks in chunk order as role-labelled messages, with title/preview and the
  summary's parent and workspace fields. Conversations without chunks fall back
  to title/preview. (shuvdev CLI: 497 chunks across 251 IDs, 265 summary rows.)
- The summary DB and each conversation DB are replicated WAL-safely.
- Exact-turn decoding of `steps.step_payload` is deferred: only allowlisted,
  fixture-tested `(step_type, field path)` pairs, never "every UTF-8 string".
  Observed so far: types 14, 15, 132 → nested fields 19, 20, 140.
- An unknown layout marks the scan incomplete (stale cleanup never fires).
- Phase 0 confirms whether the Antigravity desktop app keeps chats anywhere else
  (`~/.config/Antigravity`, `~/Library/Application Support/Antigravity`,
  `~/.antigravity`); those look like editor state and extensions, not chats.

### 3.11 Old `Backups/shuvbot` tree (reviewed 2026-12-04)

- Contents: `latest/`, `hourly/` (2026-02-01 15:00 → 2026-02-02 15:00),
  `daily/` (2026-01-27 → 2026-02-02), `nick/`, `shuvbot/`, `shuvmini/`; 2.3G.
  `latest/backup-meta.json` says host `shuvmini.local`, 13 sessions, written
  2026-02-02T23:53Z. It backs up `~/clawd` (workspace) and `~/.clawdbot`
  (OpenClaw's predecessor), as directories and as `.tar` files.
- It contains **plaintext credentials** (`clawdbot/credentials/oauth.json`,
  `telegram-*`, `clawd/secrets/`) and 108 Pi-format session JSONL files
  (`clawdbot/agents/main/sessions`, 30M, 2026-01-08 → 01-13).
- Several subdirectories are `root:root` and unreadable as `shuv`.
- The producer is still loaded on shuvbot: LaunchAgent
  `com.fleet-nas-backup` (hourly) runs
  `~/clawd/skills/fleet-nas-backup/backup.sh`, which no longer exists. It
  fails every hour (last exit 78).

Plan:
1. Phase 1: unload and remove the `com.fleet-nas-backup` LaunchAgent (no-op
   job, nothing to lose).
2. Phase 1: import the 108 session files once into
   `sess-archive/raw/shuvbot-legacy/home/.clawdbot/agents/main/sessions/` and
   index them as host `shuvbot-legacy` with the Pi connector, registering
   `.clawdbot/agents/main/sessions` as an explicit root (Pi defaults discover
   `.openclaw`, not `.clawdbot`).
3. After the import is verified searchable, delete the old tree **only on the
   user's explicit go-ahead** (it holds credentials; root-owned parts need
   root on the NAS or a client). Until then it is left untouched.

### 3.12 Local index vs central index: switchable later

Undecided whether hosts keep their own local `sess` index. The design keeps the
switch to a config change, not a rebuild:

- One binary, one code path. The local index is just another data dir; the
  central index differs only by persisted settings (archive mode, source homes).
  Redaction applies to both.
- `sess-recall` reads `~/.config/sess/recall.toml`:
  `backend = "central" | "local"` (default `central`) and prints which corpus
  answered. `both` is deferred: row IDs and scores are index-local.
- Switching to `local` is only allowed once that local index has completed the
  redaction migration (titles, messages and Tantivy), recorded in its data dir;
  otherwise `sess-recall` refuses and says why. A local index covers only that
  host's unpruned history; the central index is the only fleet-wide corpus. Agents and the skill only ever call
  `sess-recall`, never `sess --data-dir …` directly, so switching never
  touches agent instructions.
- The local 15-minute index loop stays as it is (oxmgr on shuvdev). Turning it
  off later is `oxmgr stop sess-index` plus `backend = "central"`; turning it
  on elsewhere is installing the same loop. Neither affects the archive.
- Pushing never depends on the local index: `sess-push` uses
  `sess sources --json`, which reads connector discovery, not an index.

## 4. Phases and exit criteria

**Phase 0: measure and preserve (read-only on hosts).**
- Implement `sess sources --json` and run it on all three hosts; compare against
  `find` for each resolved root. Record file counts and sizes per host.
- One-time backup of today's local index: `sqlite3 sess.db ".backup"`
  (online, WAL-safe) to the NAS `legacy/`, restore to a scratch data dir and
  confirm it opens and searches. This keeps the retired Hermes history.
- Antigravity and Cursor: confirm per host where IDE chats live (see 3.10),
  and decode a sample of Antigravity step payloads to size the connector work.
- Benchmark: one full push per host, repeated pushes of growing JSONLs (to size
  `versions/` growth), one `.backup` + borg run of the 6.2G DB. The fleet-wide
  index benchmark moves to after the phase 2 vertical slice.
- Install `sqlite3_rsync` on shuvbot; test the LaunchAgent environment (PATH,
  file access to the transcript roots, behaviour after sleep and wake).
Exit: size and timing table; verified index backup; Antigravity payload sample decoded; cadences set.

**Phase 1: push, receiver, archive.**
Receiver with forced-command dispatch and NAS guard; `sess-push` on all hosts;
`versions/`; hourly borg.
Exit: planted phrase from each host on the NAS within 5 minutes; rewritten
file produces a `versions/` entry; replica passes `PRAGMA integrity_check`;
receiver rejects an arbitrary command; with the NAS unmounted, the receiver
fails and the sender records no success.

**Phase 2: central index and redaction (sess code).**
Cursor and Antigravity connectors, `--source-home`, `host` column and
`(host, agent)` scan state, archive mode,
index by receipt, `--host` filter, redactor, fingerprint bump,
`sess redact --migrate`, tests listed in 3.5 and 3.6.
Exit: planted phrase searchable by host within 10 minutes; planted secret absent
from central and local indexes by SQL, `search` and `view`.

**Phase 3: agent access.** Wrapper, skill, `AGENTS.md` line.
Exit: an agent on each host finds the planted phrase with one command.

**Phase 4: retention.**
`sess-restore` tested byte-identical, then ledger + `sess-prune` dry-run 7 days,
then enabled.
Exit: a file older than 30 days and verified for 30 days is removed locally,
still searchable centrally, restorable byte-identical; a file whose archive copy
is younger than 30 days is kept.

## 5. Guardrails

- NAS writes only under `sess-archive/`, only via the receiver (or the hub's
  borg/backup jobs), and every one of them only after the NAS guard passes.
- Hermes is excluded explicitly from `sess sources` archive output.
- The sender lock uses `flock` on Linux and `shlock`/`mkdir` locking on macOS
  (tested there, not assumed). Never `borg/`, `unifi/`, vzdump paths.
- No `--delete` and no `--append` in the push path.
- Hub alerts (queue, P1) when an online host (active in `tailscale status`) has
  not pushed for 30 minutes, the NAS share drops below 200 GB free, or borg fails.
- Per-host size caps set from phase 0 measurements.

## 6. Open questions

1. Delete the old `Backups/shuvbot` tree after the legacy import (3.11)?
2. Keep per-host local indexes? Deferred; switchable via `recall.toml` (3.12).

## 7. Code changes in sess (summary)

Cursor connector; Antigravity connector; `sess sources --json`; `--source-home`; `host` column and migration; `(host,
agent)` scan state; persisted archive mode; `index --paths-from`; `--host` filter
in search/stats/view; `view --source`; redactor + fingerprint version;
`redact --migrate`. Scripts in `contrib/archive/`: `sess-push`,
`sess-archive-receive`, `sess-prune`, `sess-restore`, `sess-recall`, unit and
LaunchAgent files.

## 8. Review log (v2 → v3)

| # | Finding | Resolution |
| --- | --- | --- |
| 1 | Include list missed 417 Pi-family files and env-override roots | `sess sources --json` drives the push list (3.2) |
| 2 | `--append-verify` skips rewritten files; `-a` copies symlinks | Normal transfers with `versions/`, `--no-links` (3.3) |
| 3 | Prune clock and identity were wrong | Hash ledger with `first_verified_at`, fresh hash check, file transcripts only, restore before deletion (3.8) |
| 4 | SQLite replica is not durable history; WAL-only writes missed | Hourly borg snapshots with an explicit recovery target; DB+WAL change detection (1, 3.3, 3.7) |
| 5 | rrsync can't carry `sqlite3_rsync`; `mountpoint` can't identify the NAS | Dispatching receiver; findmnt + marker guard; failure blocks success (3.4) |
| 6 | Scan state is agent-keyed; delayed edits hidden by preserved mtimes; filter after limits | `(host, agent)` state, persisted archive mode, index by receipt, filter in query (3.5) |
| 7 | Hermes copy of a live WAL DB; revisions can't scrub source-less rows | Online `.backup` + restore verification; fingerprint bump; `redact --migrate` (3.6, phase 0) |
| 8 | Unmeasured load; full daily generations would fill the NAS | Phase 0 benchmarks; borg dedup; `flock`; LaunchAgent tests; online-host alerting |
| 9 | Symlink-walker change unnecessary | Dropped; containment test only |

## 9. Review log (v5 → v6)

| # | Finding | Resolution |
| --- | --- | --- |
| 1 | Receipts didn't prove which bytes were archived or indexed | `--checksum`, hash of installed file, replica receipts, idempotent replay, digest-forced re-parse, reconciler, indexed-digest prune gate (3.3–3.5, 3.8) |
| 2 | Source identity undefined across hosts/views; `.clawdbot` not a Pi default | `(host, agent, logical key)`, pushed `roots.json`, explicit legacy root, Hermes excluded (3.5, 3.11, 5) |
| 3 | Cursor compaction segments and IDE history missed | Segments prepended (built); IDE `state.vscdb` declared out of scope; compacted chats not pruned (3.10) |
| 4 | Antigravity "all strings" decoding unreliable | Index `conversation_summaries.db` chunks first; allowlisted step decoding later (3.10) |
| 5 | Switching corpus is harder than switching command; `both` unsound; titles unredacted | `central\|local` only, redaction-migration gate, corpus reported (3.12) |
| 6 | Guard scope, `versions/` growth, macOS lock, benchmark ordering | Guard covers borg; repeated-push benchmark; macOS lock; index benchmark after slice (4, 5) |

## 10. Build order (from review)

1. Cursor connector. **Done** (`f22e8e5`): 821 conversations / 40,911
   messages from shuvdev in ~3s.
2. `sess sources --json`. **Done** (`59f34e5`). Run on all three hosts
   (2026-12-04):

   | host | claude | codex | cursor | opencode/shuvcode | pi family | total |
   | --- | --- | --- | --- | --- | --- | --- |
   | shuvdev | 524 (1.3G) | 3,635 after fix | 849 + 11 aux (111M) | 12 DBs + 320,966 legacy files (11.2G) | 3,431 (1.8G) | ~16G |
   | shuvbot | 337 (334M) | 540 (1.1G) | 390 + 10 aux (68M) | 4 DBs (2.0G) | 285 (136M) | ~3.6G |
   | shuvmbp | 46 (59M) | 2 | 0 | 1 DB (117M) | 0 | ~0.2G |

   Also fixed on the way: Codex `.jsonl.zst` (`6723293`).
3. WAL-safe backup and restore test of the existing local index. **Done**:
   `sess-archive/legacy/shuvdev-sess-index-20261204/sess.db` (3.6G,
   `integrity_check` ok, sha256 recorded); restored copy rebuilt Tantivy in 66s
   and searched 15,196 conversations including 1,515 Hermes.
4. One raw file and one SQLite replica through receiver, receipt, retry, restore.
5. Host-aware identity, redaction, receipt-driven indexing; Antigravity summary
   connector; `sess-recall`.
6. Timers after measurements; retention last.
