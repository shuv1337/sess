# Native Sess archive promotion and detached remote recall

The additive native receiver takes an already-authenticated host and one
bounded binary frame: BE32 JSON header length, a strict
`sess-native-receive.v1` envelope, then an exact-size blob. The explicit
`recover` op carries no body. Every request validates the host against the
independent access context, the exact logical path, a transaction ID and
content SHA-256. The existing upstream SSH transfer intent parser is still
separate; this frame is not stock rsync or sqlite3_rsync wire format.

It acquires the familiar state `locks/<host>.lock`, uses no-follow dirfd walks
and immutable staged payload/plan, preserves replaced bytes under an exact
transaction-specific version, then installs live bytes and synchronizes the
directories. A native per-transaction receipt is atomically published only
when new and old digests match. Repeated recovery can finish an interrupted
commit without replaying another write. A separately idempotent
`reconcile_native_receipt` writes verified live/version claims using the
upstream SQLite ledger schema; superseded transactions only republish valid
versioned data and cannot overwrite current ledger state. SQLite publication
can be retried after a successful native receipt. This is not a migration
proof for existing legacy receipt JSONL/source-home views, NAS snapshot import
or a stock transport daemon. The current body limit is 16 MiB.

Deployment layers take real authority separately. `PinnedArchive` checks
trusted root device/inode and a no-follow marker hash. From an administrator
verified Linux mountinfo snapshot, the parser can attest exact mountpoint,
source, NFS filesystem and device; duplicate/overmounted entries are refused.
A mount record supplied by a sender is not authority. No NAS is opened by
the fixture suite.

Build the opt-in remote stdio executable using
`blood build sess.remote_cli.main --release -o sess-remote-blood`.
The server operator configures a private snapshot directory in a literal
forced-command argument: `--snapshot-root /absolute/private/directory`. Do
not accept that argument from remote users. Directory must be current-owner
0700; its `manifest.json` and `snapshot.db` must be current-owner 0600,
regular single-link files. The trusted publisher supplies an actual detached
native SQLite DB (versions 1 or 2, at most 64 MiB) plus a
`sess-redacted-snapshot.v1` manifest with exact digest, host, optional
project, expected review profile, completed migration flag and short expiry.
Any manifest change revokes its old grant. The read-only process checks the
full digest, deserializes SQLite into a disposable in-memory connection and
scrubs each outbound free-text field before clipping. It rejects truncated
source messages and suppresses pre-clipped FTS snippets. No local corpus or
unredacted fallback; forced remote verify remains an explicit unsupported
operation, with archive verify available only through its scoped native
adapter. Transport stdin has a ten-second first-request bound.

Only synthetic tests and a synthetic standalone CLI invocation are covered.
The scratch host linked the Homebrew PCRE2 native dylib; deployment target must
supply an ABI-compatible PCRE2 and SQLite with deserialize support. Nothing
installed a forced command, opened a production archive or read transcripts.
