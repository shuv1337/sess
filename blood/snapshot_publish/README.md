# Detached recall snapshots

This native utility is opt-in. It does not create an SSH account, an
authorized key, or a production schedule. Provision a dedicated owner-only
0700 directory for each allowed host/project. Use a canonical absolute path
with no symlink components, writable only by the publishing identity.
The server must run under that identity so it can read the 0600 published
files. Use a dedicated restricted SSH entry with no shell, PTY, forwarding,
agent forwarding, or user startup files. Configure and audit SSH outside
this program. The forced command arguments are administrative configuration,
not values received over SSH.

```sh
sess-snapshot-publish publish --snapshot-root /private/grant-dir \
  --index /private/native-index.sqlite --host lab \
  --project /workspace/fixture --ttl-seconds 900

sess-remote-serve --serve-stdin --snapshot-root /private/grant-dir \
  --scope-host lab --scope-project /workspace/fixture

sess-snapshot-publish revoke --snapshot-root /private/grant-dir
```

The stock central SSH client requests no remote command and sends one JSON
request on stdin. Client-requested command strings are refused. Host-wide
access requires explicit `--host-wide` on both commands and a separate grant.
Guarded archive Verify additionally requires independent administrator
configured archive mount/source/type/ledger and is never granted by a
project snapshot.

The publisher uses a consistent read-only source transaction. It creates a
fresh database, preserves native conversation IDs, omits original source
paths/IDs and auxiliary tables, and redacts content and public metadata
before creating detached search tables. No raw source pages are copied.
The immutable bytes are written owner-only, then the digest-pinned manifest
becomes the single commit point. Readers re-read the current grant on each
request and again before output, and never fall back to the source.
Revoke invalidates a running publisher's epoch and removes the grant before
cleaning up published bytes. A killed process may leave an inert private
generation file; it is never used without the matching current manifest.
The 64 MiB generation and bounded input limits are intentional. The native
redaction policy must be approved independently before enabling a real
corpus; this code does not assert redaction parity for unrecognized formats.
