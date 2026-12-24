# Native Sess deployment staging and readiness

The tool never installs or enables services, adds private or public keys,
changes sshd, creates mounts, calls the NAS, or edits a live index. Its
stage mode generates immutable files in a new operator-owned 0700
directory and fsyncs the stage receipt last. It checks the SHA-256,
expected entry label, filename, executable bit, file size, and ELF/Mach-O
architecture of the four actual release tools from their owner-private
native-candidate.json. This receipt must come from the trusted build; the
tool does not sign or authenticate a third-party download. The operator
must provide a trusted pinned build receipt and private release directory.
A fixture profile allows exact binary verification on the build host, but
never attests a Linux host, usable NAS, key, or systemd configuration.

Build sess.deploy.main as sess-deploy-plan; then run:

    sess-deploy-plan stage --plan PRIVATE_JSON --release-dir PRIVATE_RELEASE --output-dir EMPTY_PRIVATE_STAGE
    sess-deploy-plan readiness --release-dir PRIVATE_RELEASE --stage-dir PRIVATE_STAGE
    sess-deploy-plan rollback --from-release NEW_RELEASE --from-stage NEW_STAGE --to-release PREVIOUS_RELEASE --to-stage PREVIOUS_STAGE

Store the plan JSON in a 0700 directory as a 0600 file. Paths are strict
absolute paths without shell syntax, whitespace or symlinks. Release
commands reference INSTALL_ROOT/releases/COMMIT, not PATH or a mutable
current symlink. Copy the checked four release tools to that exact slot
and stage receiver.toml as SLOT/etc/receiver.toml only if approving actual
installation later. Plan schema example (invented targets):

    {
      "schema":"sess-deployment-plan.v1",
      "deployment":"lab",
      "profile":"stage",
      "platform":"Linux-aarch64",
      "commit":"<exact lowercase 40-character Git object>",
      "install_root":"/opt/sess-native",
      "local_index":"/private-state/sess",
      "local_source":"/fixtures/home",
      "local_host":"lab",
      "archive_index":"/private-state/central",
      "archive":{
        "mount":"/mnt/fixture", "raw_root":"/mnt/fixture/sess-archive",
        "state":"/private-state/archive", "nfs_source":"fixture.invalid:/export",
        "nfs_type":"nfs4", "marker":"lab archive", "hosts":["lab"]
      },
      "recall":[{
        "name":"lab-project", "host":"lab", "project":"/fixtures/project",
        "snapshot_dir":"/private-state/grants/lab-project"
      }]
    }

Archive may be null and recall may be empty. A null recall project is
an explicit host-wide grant. For isolated testing use profile fixture
and the candidate receipt's exact platform label. The original optional
user timer uses 2 min initial / 15 min repeat; central receipt indexing
uses 5 min, and archive reconcile daily with randomized delay. These
shell-free native templates intentionally exclude stock sender/Borg
backup jobs, probe scripts, NAS headroom/staleness hooks and lingering
configuration; do not infer those are deployed. The archive receiver
still needs the approved stock rsync/sqlite3_rsync protocol engines
available separately for those compatibility modes.

The receiver requires explicit site-local mount identity, filesystem type,
marker, state directory and mount path. Supply these through the staged private
configuration; no installation-specific defaults are compiled in.

## Before a human activates anything

- Copy only manifest-listed generated files. The stage directory is not
  itself an installation source path or service unit directory.
- Validate the target release ABI and pinned library closure in its real
  environment. Check Linux user-unit support, exact owner/state paths and
  runtime timer policy; user units may require host-specific sandboxing.
- For archive, after separate authorization, run the exact staged receiver
  guard against the configured real NFS mount; no receiver or maintenance
  timer should start if it fails. This stage does not prove the mount.
- For recall, first publish a dedicated detached scoped snapshot. Replay
  a known harmless local request with the exact argv; then separately
  authorize key rotation/test. Templates have non-key placeholders and
  restrict SSH into one forced command. Maintain separate per-host ingest
  and scoped recall keys, validate sshd's actual effective restrictions,
  and do not add an interactive shell or forwarding.
- Readiness is integrity/shape only. It re-renders every expected
  staged file and compares the receipt and binary bytes. A partial stage
  has no receipt; prepare a fresh private directory rather than retrying
  over untrusted edits. Additional operator review is still required.
- Rollback independently checks both generations, emits no changes and
  preserves NAS data, snapshot contents, keys, SQLite and service state.
  Keep prior units and grants; restore only the intended previous routes
  under operator control. Check actual data-schema compatibility before
  re-enabling the previous binary.

## Proof

The stage fixture runner accepts exact built native release directories
for distinct commits. It exercises actual staged index and fixed scoped
recall argv with invented sessions, verifies missing test mount denial,
detects template and binary modifications, refuses restaging in place,
and emits a rollback plan. No real systemd operation or SSH connection
is needed.

    python3 deploy/fixtures/staging_smoke.py /private/bin/sess-deploy-plan /private/recent /private/previous
