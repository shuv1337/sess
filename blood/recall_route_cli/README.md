# Native recall coordinator (local fixed endpoints)

Stock Sess a4304be supports one central backend, either direct or SSH.
There is no stock distributed ranking oracle. This coordinator offers
stock sess-recall-rpc.v1 semantics for a single pinned central backend
and a separately bounded rank merge for multiple detached endpoints.
The normal executable accepts only native local sess-remote-serve or
sess-remote. The separate sess.recall_stock_fixture.main can invoke stock
solely to verify the protocol against disposable fixtures.

## Native use

Build sess.recall_route_cli.main and publish each scoped snapshot with
sess-snapshot-publish. Save the following as an owner-only 0600 regular
file inside an owner-only 0700 directory, without symlink components.
Executable and file hashes are administrative pins, not request fields.

    {
      "schema":"sess-recall-routing.v1",
      "endpoints":[
        {"route":{"endpoint":"a","slot":1,"host":"a","project":null,"priority":0,"verify":false},
         "profile":"native","program":"/private/canonical/sess-remote-serve",
         "program_sha256":"<exact executable SHA-256>",
         "binding_file":"/private/canonical/snapshot/manifest.json",
         "binding_sha256":"<exact manifest SHA-256>",
         "revision_file":"/private/canonical/snapshot/manifest.json",
         "revision_sha256":"<same exact manifest SHA-256>"}
      ]
    }

Run sess-recall-route --router-config PRIVATE_JSON search --json with a
search body on stdin, with view --json for a continuation, or --rpc-v1
for the stock JSON envelope. The project field is null for host-wide or
an exact canonical absolute path. An exact project grant takes precedence
over a wider grant for the same host. Slots are stable nonzero numbers
below 1024. Do not reuse a slot for another data authority. Replicas
sharing a slot are pinned by the operator and only the lowest priority
value participates. There is no automated failover.

After publication changes generation, the registry must explicitly
authorize the new manifest. In-flight revocation, an unavailable shard,
out-of-scope results, duplicate page IDs, changed totals, or oversize
responses suppress the whole response. Even earlier shards are checked
again before emitting payload.

A single configured central slot preserves stock IDs, scores, order, and
payload. Multiple configured slots always return globally routable IDs
central:(1024 * local_id + slot), even for a host-filtered query. Avoid
changing single vs sharded mode while users hold active ID references.
The coordinator reads stock 20-row pages, verifies scope and completeness,
merges by within-shard rank, then newest timestamp and stable slot/ID,
and slices the merged sequence. Raw upstream scores are retained, but
not compared across independently scored corpora. No cross-host
provider-ID/content deduplication is inferred. Nested server-local S2
metadata and query echo are omitted in federated output.
The limits are 16 routes, 1,000 hits per route, 16 MiB merge memory, 1 MiB
output, and 10 seconds. Reads use fixed local children, one at a time,
to bound resources; no SSH or remote fallback. Archive Verify uses the
separate guarded entry point and is not enabled in this router.

## Synthetic verification

- blood test --engine native recall recall_route_cli
- python3 recall_route_cli/fixtures/stock_compare.py STOCK_SESS STOCK_RECALL STOCK_FIXTURE_ROUTER
- python3 recall_route_cli/fixtures/native_children.py NATIVE_SESS NATIVE_PUBLISH NATIVE_SERVE NATIVE_ROUTER

The fixture scripts generate invented transcripts in new private temp
directories and never reach a real host, SSH service, or archive.
