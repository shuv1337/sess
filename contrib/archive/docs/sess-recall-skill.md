# sess-recall: redacted transcript recall

Use `sess-recall` when an agent needs to find prior work, decisions, or what happened “last time.” Send a JSON request on stdin to `sess-recall search --json`, then inspect a returned corpus-bound ID with `sess-recall view --json`. Include `projectPath` for project scope; use `scope: "all"` only when fleet-wide recall is intended.

```sh
printf '%s\n' '{"query":"deployment decision","projectPath":"/home/shuv/repos/example"}' | sess-recall search --json
printf '%s\n' '{"corpus":"central","conversationId":"central:123","projectPath":"/home/shuv/repos/example"}' | sess-recall view --json
```

`sess-recall --help` and `sess-recall <search|view|verify> --help` list every camelCase request field. Failures print `{"error":{"code":"...","message":"..."}}` and exit 1; an `invalid_request` message names the offending flag or field and its expected format, but never echoes the submitted value.

The local and central search/view surfaces serve only indexes that passed the redaction migration gate. Responses are redacted again before emission and never include `source_path`. Central IDs start with `central:` and cannot be replayed against the local corpus.

For offload eviction, send `{ "host": "...", "logicalPath": "home/...", "sha256": "<64 lowercase hex>" }` to `sess-recall verify --json`. A true `verified` means the hub checked the NAS guard, ledger claim, and current file digest. `indexedDigestMatch` is informational and does not replace archive verification.

**Never read `raw/` directly.** Do not request raw archive bytes through recall. The hub's dedicated server-only fetch tool is a separate trust boundary and must not be exposed to agents.

Remote hosts use `backend = "central"` with SSH structured stdin. The hub's recall key should be forced to `command="/usr/local/bin/sess-recall --serve-stdin",restrict`.
