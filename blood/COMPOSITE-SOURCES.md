# Native grouped provider sources

Use an explicit private detached home/archive view with normal native
sources/index. These additional inventory kinds explain which rows become
conversations and which are companions:

- cursor-compound: Cursor agent transcripts. The native importer derives a
  chat ID, keeps subagent parent/logical linkage, prefixes ordered compaction
  segments as system messages, joins the matching chat meta.json from the
  same rooted Cursor data tree, and preserves stock cwd/start/end and title
  behavior for that layout. Unknown or duplicate eligible metadata is not
  invented. Cursor store.db is archive-only, not read by this importer.
- opencode-legacy: OpenCode/Shuvcode storage/session (or an allowed declared
  extra source root), using bounded message/<session-id> and part/<message-id>
  acquisition. Message and part IDs must actually belong to the selected
  session/message; each file is type/size checked before parsing. Native
  output retains stock virtual source key, stable part ordering, rendered
  text/tool/subtask, normalized token counts, and source-estimated rather
  than billed costs.
- companion/ archive-only: do not index independently. For an archive
  grouped input, exactly the consumed file set is committed together with
  the conversation, usage, and fingerprints. Migration verification reopens
  the same guarded grouped input and checks that whole receipt set.

Acquisition does not follow symlinks. A relevant symlink, cross-session part,
duplicate Cursor chat metadata, or qualifying malformed leaf causes a
rejected group. Hard limits apply to files/count/aggregate bytes. Test
against a detached copy; the grouped proof is not a transactionally frozen
capture of a live multi-file directory. An unsupported or changed group
does not silently replace its previously indexed representation.

Plain same-family OpenCode JSON/SQLite copies with a single detached
database, exact parsed attribution-free turns, and agreeing parent identity
use stock's deterministic content union, dedup, and title/workspace
preference rules. Multiple candidate databases or any usage/model-bearing,
cross-family, or otherwise ambiguous collision are explicitly refused and
never replace an already indexed group. Native and historical stock digests
remain separate; old indexes did not retain SHA receipts for SQLite stores.

With an explicitly selected private --source-home or --archive-home, use
--recover-opencode-orphans to reconstruct eligible ordinary legacy
message-only groups. This has no ambient environment/default behavior and
does not create a fake on-disk session header. Stock local recovery proved
the shape, but archived old orphan receipts requiring a directory hash
cannot be manufactured retrospectively. Unknown orphan IDs are not guessed.
Bounded surrogate repair is applied only to OpenCode JSON part strings;
Cursor continues to reject unpaired escapes to match the stock parser.

Known scope limits: companion Cursor roots outside the default rooted chat
tree, transitive OpenCode lineage through multiple parent rows, or Cursor
workspace inference by walking an arbitrary filesystem are not implemented. Cursor companion metadata and the explicit
bridge cwd are supported; the bridge cwd is descriptive and not opened.
See the exact compound receipt-log rules below. No Rust/Python helper
participates in the native runtime; the pinned stock CLI and Python are only
test oracles.

    python3 benchmarks/composite_layout_parity.py /path/to/stock-sess /path/to/native-sess

## Receipt log replay

An explicit archive-view index with an append-only receipt log can replay
normal Cursor and legacy JSON OpenCode compound groups. First import needs
positive exact receipts for every parser-consumed file in the group.
Subsequent batches only need new receipts for changed/added companions;
unchanged files must match previously persisted SHA-256 and BLAKE3 for this
same host, provider, stable session ID, and old conversation fingerprint.
A membership change cannot be inferred from a missing file or a different
group; without an authenticated deletion receipt it is refused. Rebuild
a newly reviewed detached copy rather than editing old receipt history.

The candidate rules are deliberately bounded. Cursor target, chat metadata,
and compaction events are matched to eligible groups. OpenCode message
receipts resolve to the known legacy session directory, while part receipts
may need to examine multiple candidate groups in the same store; actual
parser consumption decides which session(s), not a filename guess. At most
256 selected groups/sessions and 64 MiB candidate parsing are permitted per
batch. Exceeding a cap leaves the cursor untouched. Detached archive views
must remain stable throughout each invocation.

A claimed path must be in the rooted connector inventory, traversal or
symlinks are not accepted, and sender physical paths cannot select reads.
The verified batch, complete source receipts, exact conversation fingerprint
compare-and-swap, optional persistent custom redaction fence, and append
cursor commit in one SQLite transaction. An incomplete trailing line waits;
prefix rewrites and forged/foreign-host claims fail before indexing. A
failed transaction leaves prior rows/evidence/cursor unchanged.

Plain mixed SQLite/legacy families may replay when a batch positively
receipts the single applicable detached SQLite database. A changed legacy
companion alone is insufficient for a mixed family; include a fresh receipt
for the database (its bytes may be unchanged). The existing merged receipt
scope must also match every unchanged companion. More than one DB, unknown
attribution, or an unsupported authority/transition fails closed. No replay
reverts a reconciled row to only one source. Recovery of an orphan with no
session receipt remains an explicit opt-in archive/source-home operation,
not automatic log behavior.

### Frozen single-file archive bootstrap

For an explicit migration into a new detached host partition, `sess index
--host HOST --archive-home HOST=/canonical/frozen/snapshot
--paths-from /canonical/receipt-plan.jsonl --receipt-page-size 256` consumes
one exact page. Repeat the same command with the same immutable plan until
JSON says `plan_complete: true`. The fixed plan must contain consecutive
integer sequence values starting at 1, one complete newline-terminated claim
per logical file, no duplicate files or session IDs. Read-only scope
classification checks the pinned host and existing archive metadata/layout;
the actual reader verifies the file SHA-256 and byte count using a no-follow
directory witness. No full inventory traversal is performed. Re-running a
completed plan is a read-only no-op.

Each transaction commits the prefix cursor, plan binding, rows and exact
receipts together. The binding covers the full log digest, root path/inode
and metadata, parser/redactor versions and extra rules. A different plan,
unverified file, scope boundary, duplicate, or changed rules fails without
advancing. Non-page writes for the same host are blocked, and detached
snapshot publication refuses a host before its final page is committed.
This mode is for independent file sources. Existing bounded compound/SQLite
receipt batches remain separate; do not split a compound group across pages.
A completed import proves the exact accepted bytes, not that the underlying
archive did not change afterwards. Never rotate or append this frozen plan.
Limits: 64 MiB plan, up to 256 validated claims and 64 MiB of source bytes per
page. This is not an implicit mount, production service, or cutover.
