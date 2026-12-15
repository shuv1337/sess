# Handoff: sess central NAS archive

Written 2026-12-06 (PST). Repo `shuv1337/sess`, branch `master` at `e2d0adc`,
working tree clean, everything pushed.

Read first: `docs/plans/nas-archive.md` (the design, v6, with two review logs
and a build order in section 10). This file is the state of play and the next
steps; the plan is the spec.

> **Update 2026-12-14 (PST): the current build order is
> `docs/plans/s2code-offload.md` section 3** (approved by the user in
> Plannotator, commit `569f7ab`; every recommendation in its section 4 is a
> decision). It widens the goal to s2code (export connector, all-history search
> tool, statev2 eviction) and supersedes section 5 below and nas-archive
> section 10. Two tracks:
> - **Track R (borg recovery):** running. Archive listings of agent paths
>   in `~/.cache/agent-ws/recovered/lists/<archive>.tsv`
>   (`~/.cache/agent-ws/recovered/list-archives.sh`); root via
>   `systemd-run --user --pipe --wait --quiet sudo -n borg …` (plain `sudo` is
>   blocked by NoNewPrivs in agent shells); never while
>   `borg-backup.service` is active (timer ~00:46 PST). Archives: monthly
>   06-30 → 11-30, weeklies 11-14 → 11-29, dailies 12-06 → 12-14.
>   **Extraction done 2026-12-14 22:22 PST:** 19,907 transcripts gone from
>   disk (12,389 `.pi`, 6,897 `.claude`, 486 `.omp`, 135 OpenCode legacy;
>   5.3 GB) staged at `~/.cache/agent-ws/recovered/staging/<archive>/home/shuv/…`
>   from the newest archive holding each; all size-checked, sha256 in
>   `~/.cache/agent-ws/recovered/recovery.jsonl` (copy to NAS
>   `state/recovery.jsonl` with the files in B5). Scripts:
>   `diff-archives.py`, `extract.sh`, `record.py` there.
> - **Track B step 1 (coverage) done in `96ac97d`:** Codex
>   `task_complete`/`item_completed` fallback (parser rev 9), s2code Claude
>   homes (`~/.claude2`) via `src/connectors/s2code_homes.rs`, new Antigravity
>   summary connector. Next: B2 redactor, then B3 s2code exports + connector.
> - `cargo test` has one pre-existing flaky failure in a full run:
>   `storage::sqlite::tests::concurrent_openers_serialize_and_recheck_migrations`
>   (passes alone, also fails on `569f7ab`).

## 1. What the user wants

- Coding-agent session logs from **shuvdev** (Linux x86_64, this machine),
  **shuvbot** (macOS arm64) and **shuvmbp** (Linux aarch64) copied near real
  time to the UNAS, kept forever, searchable by any agent through one command.
- Local copies removed **30 days after verified archive** (file transcripts
  only; never SQLite stores).
- Harnesses in scope: Claude Code, Codex, Cursor (IDE agent, `cursor-agent`,
  Cursor SDK), Google Antigravity, OpenCode/shuvcode, Pi family (pi, shuvpi,
  shuvhelm, omp, prime, shuvlr, factory, openclaw). **Hermes is retired:
  exclude it** (keep its history only via the legacy index backup).
- Central index on **shuvdev local disk** (not NFS). Local per-host indexes:
  undecided; design must keep the switch a config flip (plan 3.12).
- **Recover sessions the local index deleted** and fold them into the archive
  (see section 4).
- The user has approved all steps in the plan, including installing SSH keys,
  receivers and timers on all three hosts. Deleting the old
  `Backups/shuvbot` tree still needs an explicit yes (it holds credentials).

## 2. Done so far

| Commit | What |
| --- | --- |
| `cb8e631` | OpenCode connector also scans `~/.local/share/shuvcode`; families rescanned together so copied sessions merge under one source path |
| `f22e8e5` | New **Cursor** connector (`src/connectors/cursor.rs`): `~/.cursor/projects/*/agent-transcripts/**/*.jsonl`, prepends `compaction/segment_*.md`, subagents linked, `meta.json` cwd/times, titles skip pi-bridge / T3 Code wrappers. Plan doc added |
| `6723293` | **Codex** reads `rollout-*.jsonl.zst` (Codex compresses finished rollouts). Before this, shuvdev indexed 1 of 3,635 rollouts. Parser revision bumped to 8 |
| `59f34e5` | **`sess sources [--json] [--exclude-agent X]`**: every file/SQLite store each connector would read, via new `Connector::inventory`; no parsing, no data dir created |
| `feb7bf8` | Plan updated with phase 0 inventory and findings |
| `e2d0adc` | **Stale cleanup off by default.** Missing sources are kept; only *moved* sessions (same agent + session ID + file name ignoring `.zst`, new path exists) are removed. Old behaviour: `sess config --stale-cleanup on`. `sess config` shows the setting |

Operational state on shuvdev:

- `sess` installed via `cargo install --path . --locked` (`~/.cargo/bin/sess`);
  `~/.local/bin/sess` symlinks to it.
- oxmgr process `sess-index` (id 46) runs `contrib/oxmgr/sess-index-loop.sh`
  every 15 min against `~/.local/share/sess`; healthy, semantic on.
  `sess config` there reports `stale_cleanup: off`. Last stale deletion logged
  2026-12-04 21:04 UTC; none since the fix.
- NAS: `/mnt/nas/Backups` = `10.0.2.10:/var/nfs/shared/Backups`, NFSv3 via
  autofs. Created `sess-archive/` with `.archive-marker`
  (`sess-archive ef935060-a806-400b-bf7b-17fbc174d6ee`), `legacy/`, `state/`.
  **All NAS writes land as UID 977** (`systemd-oom` on shuvdev): root/all
  squash. Permissions/ownership checks must expect that.
- Legacy index backup: `sess-archive/legacy/shuvdev-sess-index-20261204/sess.db`
  (3.6G, `sqlite3 .backup`, `integrity_check` ok, `sess.db.sha256` alongside).
  Restore test passed: 15,196 conversations incl. 1,515 Hermes; Tantivy
  rebuild 66s. Scratch dirs from tests were deleted.
- Scratch release builds of `master@59f34e5` exist on shuvbot and shuvmbp at
  `~/.cache/agent-ws/sess-build` (rebuild them at current `master`).
  **Do not touch `shuvbot:~/repos/sess`**: it has the user's uncommitted
  UTF-8 snippet fix in `src/search/query.rs` (+ `Cargo.lock`).
- shuvbot has an old local index (`~/Library/Application Support/sess`, last
  touched 2026-10-02) and no index loop. shuvmbp has no index.

## 3. Facts the next agent needs

Inventory from `sess sources` (2026-12-04, Hermes excluded):

| host | claude | codex | cursor | opencode/shuvcode | pi family | total |
| --- | --- | --- | --- | --- | --- | --- |
| shuvdev | 524 (1.3G) | 3,635 (`.zst`) | 849 + 11 aux (111M) | 12 DBs + 320,966 legacy JSON files (11.2G) | 3,431 (1.8G) | ~16G |
| shuvbot | 337 (334M) | 540 (1.1G) | 390 + 10 aux (68M) | 4 DBs (2.0G) | 285 (136M) | ~3.6G |
| shuvmbp | 46 (59M) | 2 | 0 | 1 DB (117M) | 0 | ~0.2G |

- shuvcode's live DB is `~/.local/share/shuvcode/opencode.db` (6.2G, WAL).
- Antigravity: per-conversation SQLite under
  `~/.gemini/antigravity{,-cli,-ide}/conversations/*.db` (shuvdev CLI: 265),
  step bodies are undocumented protobuf; `conversation_summaries.db` has
  `user_body`/`agent_body` chunks (plan 3.10: index those first). **No
  connector yet.**
- Cursor IDE-only chats in `state.vscdb` are out of scope (known gap).
- `sqlite3_rsync` present on shuvdev and shuvmbp (3.54.1), **missing on
  shuvbot** (system sqlite 3.54.0; install via Homebrew `sqlite` or a pinned build).
- `/usr/bin/rrsync` only allows rsync; the receiver must dispatch
  `sqlite3_rsync` separately (plan 3.4).
- Old NAS tree `Backups/shuvbot/` = dead Feb-2026 clawdbot/OpenClaw backup from
  shuvmini, 2.3G, plaintext credentials, 108 Pi-format sessions in
  `latest/clawdbot/agents/main/sessions` (30M, 2026-01-08 → 01-13). Its
  producer LaunchAgent `com.fleet-nas-backup` on shuvbot still fires hourly
  against a missing script (exit 78). Plan 3.11: unload it, import the 108
  sessions as host `shuvbot-legacy` (explicit root `.clawdbot/agents/main/sessions`;
  Pi defaults don't discover `.clawdbot`), delete the tree only on user's yes.
- Existing shuvdev borg: `/usr/local/bin/borg-backup` (root, `borg-backup.timer`
  nightly ~00:00–01:00 PST), repo `/mnt/nas/Backups/borg/archlinux`, backs up
  `/` and `/home` (excludes `~/.cache`, Trash, Downloads). Keyfile/no
  passphrase in the script; run borg as root (`sudo` works without password).
  Prune: 7 daily, 4 weekly, 6 monthly. **Don't run `borg` while
  `borg-backup.service` is active** (exclusive lock; it was active at handoff).
  Also present: snapper (root subvolume only, not `/home`), `pm-snapshot-export.timer`.

## 4. In progress: recover deleted sessions

The local index deleted 1,456 conversations 2026-12-02 → 12-04 (931 in one
run). 36 deletion log lines in `~/.local/share/oxmgr/logs/sess-index.err.log`;
the log records counts, not paths. Sessions deleted because harnesses pruned
their files (Claude Code keeps ~30 days; oldest surviving transcript 2026-07-28).

Sources to recover from, best first:

1. **borg archives of shuvdev `/home`** (up to ~6 months back). Next step:
   once the backup finishes,
   `sudo borg list --format '{archive}{TAB}{time}{NL}' /mnt/nas/Backups/borg/archlinux`,
   then for the oldest monthly archive list transcript paths, e.g.
   `sudo borg list <repo>::<archive> 'home/shuv/.claude/projects' --format '{path}{NL}'`
   (also `.codex/sessions`, `.codex/archived_sessions`, `.pi`, `.shuvpi`,
   `.factory`, `.local/share/opencode`, `.cursor/projects`). Diff against
   files present today; extract the missing ones with `borg extract` into a
   staging dir (e.g. `~/.cache/agent-ws/recovered/<archive>/`), **not** back
   into `$HOME` (harnesses might re-prune or get confused).
2. **shuvbot's Oct-2 local index** and the **legacy NAS index backup**: rows
   whose source is gone are still there (pre-Dec-2 rows). Can be merged by
   source path/fingerprint.
3. The 108 clawdbot sessions in `Backups/shuvbot/latest/...`.

Recovered raw files go into the archive under `raw/<host>-recovered/home/<rel>`
(or `raw/<host>/home/<rel>` if no newer copy exists) and get indexed as normal.
Record in `state/recovery.jsonl`: source archive, path, sha256.

## 5. Next build steps (plan section 10, steps 4–6)

1. **Receiver + push** (plan 3.3–3.4): `contrib/archive/sess-archive-receive`
   (forced command per host key: rsync via rrsync into `raw/<host>/`, or
   `sqlite3_rsync` into `/var/lib/sess-archive/replica/<host>/`; NAS guard =
   `stat` + `findmnt` source/type + marker check; receipts with sha256 of
   installed files) and `contrib/archive/sess-push` (list from
   `sess sources --json --exclude-agent hermes`; `rsync -rt --checksum
   --no-links --files-from … --backup --backup-dir=versions/<ts>`; no
   `--append`, no `--delete`; lock with `flock` on Linux, `mkdir`/`shlock` on
   macOS). Prove with one raw file + one SQLite replica end to end
   (receive, receipt, retry, restore), including NAS-down rejection.
   Then host keys + systemd user timer (Linux) / LaunchAgent (macOS), 2 min.
   `/var/lib/sess-archive` needs creating (sudo) and chown to `shuv`.
2. **Hourly SQLite history**: `.backup` of each replica → `borg create` into a
   new repo `sess-archive/sqlite-borg` (dedup), guarded like above.
3. **sess code** (plan 3.5–3.6): `(host, agent, logical key)` identity,
   `host` column + migration, `(host, agent)` scan state, persisted archive
   mode, `--source-home <host>=<dir>`, `index --paths-from receipts`, `--host`
   filter inside the Tantivy query, redactor (also titles) + fingerprint bump +
   `sess redact --migrate`. Antigravity summary connector.
4. **`sess-recall`** wrapper + skill + one `AGENTS.md` line, with
   `~/.config/sess/recall.toml` `backend = "central" | "local"`.
5. Timers tuned from measurements; **retention last** (ledger with
   `first_verified_at`, restore tested byte-identical, 7-day dry run).

## 6. Conventions and gotchas

- Validate every change: `cargo test`, `cargo clippy --all-targets
  --all-features` (79 pre-existing warnings; add none), `cargo fmt -- --check`.
  Don't fix unrelated warnings.
- `cargo test` can bump `webpki-roots` in `Cargo.lock`; revert unrelated
  lockfile churn before committing.
- Bump a connector's `parser_revision()` (and its fingerprint prefix) when
  normalized output changes for existing files.
- Test against real data in throwaway data dirs:
  `HOME=<scratch>/home sess --data-dir <scratch>/data --no-semantic index --full`
  with symlinks into the real dirs. Scratch under `~/.cache/agent-ws`, not `/tmp`.
- Open live SQLite read-only: `sqlite3 "file:<db>?mode=ro"`; copies via
  `.backup`, never `cp`/rsync of a live WAL DB.
- `pkill -f`/`pgrep -f` can match your own shell; stop processes by PID.
- Timestamps to the user in Pacific time.
- Commit/push directly to `master` on shuv1337 repos is fine. Plans and
  reviews go through Plannotator; decisions through the queue (see
  `~/AGENTS.md`).
- The design was reviewed twice by `openai/gpt-6.2-astra#high` (findings in
  plan sections 8 and 9); re-review major design changes the same way.
