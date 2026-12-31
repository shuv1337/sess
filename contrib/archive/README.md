# sess archive scripts and templates

Nothing here installs itself. The scripts run only when you start them, and the
systemd and launchd files are templates to copy by hand once the hub, the NAS
and the SSH keys are ready.

| File | Runs on | Does |
| --- | --- | --- |
| `sess-push` | each host | ships transcripts and SQLite stores to the hub |
| `sess-push-rsh` | each host | the single-executable transport `sess-push` gives rsync and sqlite3_rsync |
| `sess-sqlite-backup` | hub | hourly `.backup` copies of SQLite replicas into Borg |
| `systemd/sess-push.{service,timer}` | Linux hosts | `sess-push` every 2 minutes (user unit) |
| `launchd/com.shuv.sess-push.plist` | macOS hosts | `sess-push` every 120 seconds (LaunchAgent) |
| `systemd/sess-central-index.{service,timer}` | hub | `sess index --host H --paths-from receipts/H.jsonl` every 5 minutes |
| `systemd/sess-sqlite-borg.{service,timer}` | hub | `sess-sqlite-backup` hourly |
| `systemd/sess-archive-reconcile.{service,timer}` | hub | daily reconcile, NAS free space and host staleness checks |

The hub units are user units for the account that owns `/var/lib/sess-archive`;
enable lingering (`loginctl enable-linger`) so they run while it is logged out.

The monotonic timer templates include `OnActiveSec=` alongside `OnStartupSec=`
and `OnUnitActiveSec=` so timer starts and restarts arm cleanly instead of
stalling in `active (elapsed)`. Systemd can preserve an already-elapsed timer
state across a reload, so restart the timer after editing drop-ins. In a
systemd `[Timer]` drop-in, any empty timer assignment resets the entire
monotonic list: start with a single empty `OnUnitActiveSec=` reset, then include
`OnActiveSec=` with the other monotonic values.

## sess-push

Needs bash 3.2 or later, `python3` (standard library only), `rsync`, and
`sqlite3_rsync` when the host has SQLite stores. Install `sess-push` and
`sess-push-rsh` side by side, or point `SESS_PUSH_RSH` at the wrapper.

| Variable | Default | Meaning |
| --- | --- | --- |
| `SESS_PUSH_HOST` | (required) | host label, `[a-z0-9][a-z0-9_-]*` |
| `SESS_PUSH_MODE` | `ssh` | `ssh`, or `local` on the hub itself |
| `SESS_PUSH_REMOTE` | (ssh mode) | e.g. `shuv@shuvdev` |
| `SESS_PUSH_SSH_KEY` | (ssh mode) | key whose `authorized_keys` entry forces `sess-archive-receive receive HOST` |
| `SESS_PUSH_RECEIVE_BIN` | `sess-archive-receive` | receiver for local mode (`--local-rsh HOST`) |
| `SESS_PUSH_STATE_DIR` | `${XDG_STATE_HOME:-~/.local/state}/sess-push` | lock and push state |
| `SESS_PUSH_LOCK_MODE` | `auto` | `flock` where available, else an atomic `mkdir` lock |
| `SESS_PUSH_MAX_BATCH_BYTES` | unset | refuse a run whose new or changed transcript bytes exceed this (unchanged files re-checked by a full pass do not count); leave unset for the first seed |
| `SESS_PUSH_FULL_INTERVAL` | `86400` | seconds between passes that re-check every file with `--checksum` |
| `SESS_PUSH_SQLITE_INTERVAL` | `3600` | re-push an unchanged indexable SQLite store after this many seconds |
| `SESS_PUSH_ARCHIVE_ONLY_SQLITE_INTERVAL` | `2592000` | slow recovery re-push interval (30 days) for unchanged `archive_only` SQLite stores |
| `SESS_BIN`, `RSYNC_BIN`, `SQLITE3_RSYNC_BIN`, `PYTHON3_BIN` | on `PATH` | tool overrides |

Each run:

1. Takes the overlap lock. A second run exits 0 without doing anything. A
   `mkdir` lock whose owner is gone, or is no longer `sess-push`, is removed.
2. Reads `sess sources --json --exclude-agent hermes`. Agents reporting
   `complete: false` are skipped, the rest are still pushed, and the run exits 3.
3. Drops files whose **basename** looks like a secret (`auth.json`, `.env`,
   `.env.*`, `*.env`, `*.pem`, `*.key`, `*_key`, `*_key.*`, `credentials*`,
   `id_rsa*`, `id_ed25519*`, `*.p12`, `*.pfx`, `*.kdbx`, `.netrc`), symlinks and
   anything that is not a regular file. Directory names never exclude a file,
   so `-home-u-repos-api-key-service/s1.jsonl` is kept.
4. Maps paths under `$HOME` to `home/<rel>` and other roots to
   `ext/<blake2s-4-byte-hex>/<rel>`, and writes `.sess-meta/roots.json`
   (`sess-roots.v1`) describing them.
5. Sends files whose size or mtime changed since the last successful push (or
   all of them once per `SESS_PUSH_FULL_INTERVAL`) with
   `rsync -rt --checksum --no-links --no-implied-dirs --from0
   --files-from=LIST --backup --backup-dir=versions/<UTC timestamp>`. It never
   uses `--delete*`, `--append*`, `-a`, `-l`/`--links`, `--inplace` or
   `--itemize-changes` (which would send `--log-format` to the hub). Backup
   directory names strictly increase, even within one second.
6. Pushes each SQLite store whose archive target, destination, or DB/WAL
   size/mtime changed, an indexable store not pushed for
   `SESS_PUSH_SQLITE_INTERVAL`, or an `archive_only` store not pushed for
   `SESS_PUSH_ARCHIVE_ONLY_SQLITE_INTERVAL`, with `sqlite3_rsync`. A store's
   entry in `sqlite-state.json` advances only after `sqlite3_rsync` exits 0.

Exit status: 0 done, 1 a transfer failed, 2 misconfigured, 3 degraded (an
incomplete inventory, an unsafe path, a missing `sqlite3_rsync`, or another
problem left data unpushed).

## sess-sqlite-backup

1. Runs `sess-archive-receive check-nas-guard` and stops if it fails.
2. Takes `locks/sqlite-borg.lock`; a second run exits 0.
3. For each `replica/<host>/**/*.db`, holds `locks/<host>.lock` (the receiver's
   per-host lock) while `sqlite3 .backup` copies it to a private temp directory,
   then requires `PRAGMA quick_check` to print `ok`.
4. Re-checks the NAS guard, then
   `borg create --stats --compression zstd,3 REPO::sqlite-<UTC timestamp> .`
   from inside the temp directory.
5. `borg prune --keep-hourly=168 --keep-daily=90 --keep-weekly=-1 REPO`.

The temp directory is removed on every exit. `SESS_SQLITE_BORG_REPO` defaults to
`$SESS_ARCHIVE_NAS_MOUNT/sess-archive/sqlite-borg` (mount default
`/mnt/nas/Backups`). The script refuses a repository that is not inside
`$SESS_ARCHIVE_NAS_MOUNT/sess-archive`, before and after resolving symlinks, so
it can never write to the host's system Borg repository. `sqlite3` runs with
`-init /dev/null`, so a `.sqliterc` cannot change `quick_check` output.

## One-shot imports

Both run on the hub, never under SSH, take `--dry-run` and `--json`, and
verify every source before writing anything: one bad record fails the batch
with nothing written. A real run requires the NAS guard and the host lock; a
dry run reports `nas_guard_ok` instead. The guard is checked again once the
lock is held, before any directory or ledger is created. Installs use
`link(2)` (or `renameat2(RENAME_NOREPLACE)`) and fail rather than replace. Neither ever replaces an archive file,
and a rerun only restores a missing ledger row, receipt or view link.

```sh
sess-archive-receive import-recovery --manifest recovery.jsonl \
  --staging-root /path/to/recovered/staging --host shuvdev --sender-home /home/shuv
sess-archive-receive import-legacy-dir --host shuvbot-legacy \
  --source-dir /path/to/.clawdbot/agents/main/sessions \
  --logical-prefix home/.clawdbot/agents/main/sessions --agent pi_agent \
  [--sender-home /Users/old]
```

`import-recovery` reads Track R's `recovery.jsonl`. Each `staged` file must be
a regular file inside `--staging-root` whose size and SHA-256 match its line;
`path` must be under `--sender-home` and lands at `raw/<host>/home/<rel>` with
the staged file's mtime, `source = "recovery"`. When a different live file is
already there, the recovered copy goes to
`raw/<host>/versions/recovered-<archive>/home/<rel>`, recorded in the ledger
only (no live receipt or view link) and listed as a collision. A successful
run keeps the manifest at `state/recovery.jsonl` with
`state/recovery.jsonl.sha256`.

`import-legacy-dir` copies only the top-level `*.jsonl` regular files of
`--source-dir` (never symlinks, subdirectories, `oauth*`, `auth*`, `telegram-*`,
dotfiles, or names containing `credential`, `secret`, `token` or `_key`) to
`raw/<host>/<logical-prefix>/`, with `source = "legacy_import"`, and registers
the prefix as an explicit `--agent` root in `raw/<host>/.sess-meta/roots.json`
(published to the view before any receipt names a file under it).
It never changes `--source-dir`.

## Tests

`cargo test --test recovery_import` covers both imports against a synthetic
staging tree and legacy directory.

`cargo test --test archive_scripts` checks every script with `bash -n` and runs
them in temp directories against stub `sess`, `rsync`, `sqlite3_rsync`,
`sess-archive-receive`, `sqlite3` and `borg` binaries.
