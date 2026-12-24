"""Synthetic Rust CLI oracle for the Blood reindex/migration verifier. No live paths."""
import hashlib
import json
import os
import pathlib
import sqlite3
import subprocess
import sys
import tempfile

legacy, native = map(lambda p: pathlib.Path(p).resolve(), sys.argv[1:3])
with tempfile.TemporaryDirectory(prefix="sess-migration-oracle-") as work:
    root = pathlib.Path(work).resolve()
    old = root / "old"
    new = root / "new"
    view = root / "view"
    testing_home = root / "isolated-home"
    for p in (old, new, view, testing_home):
        p.mkdir(mode=0o700)
    env = dict(os.environ, HOME=str(testing_home), XDG_CONFIG_HOME=str(testing_home / "config"),
               XDG_DATA_HOME=str(testing_home / "data"), XDG_CACHE_HOME=str(testing_home / "cache"))
    for key in list(env):
        if key.startswith(("SESS_", "CODEX_", "CLAUDE_", "HERMES_", "OPENCODE_", "PI_", "S2CODE_")):
            del env[key]

    def call(exe, *args, status=0):
        r = subprocess.run([exe, *map(str, args)], cwd=root, env=env, capture_output=True, text=True)
        assert r.returncode == status, (args, r.returncode, r.stdout, r.stderr)
        return r.stdout

    path = view / "home/.codex/sessions/2026/12/22/rollout-invented.jsonl"
    path.parent.mkdir(parents=True)
    origin = "2026-12-22T15:00:00Z"
    iso = "2026-12-22T15:00:01Z"
    rows = [
        {"timestamp":origin,"type":"session_meta","payload":{"id":"a9b784a9-67e9-4fc8-91ca-1b339a72b1af","timestamp":origin,"cwd":"/synthetic","model_provider":"fictitious"}},
        {"timestamp":origin,"type":"response_item","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":"Migration sample"}]}},
        {"timestamp":iso,"type":"response_item","payload":{"type":"message","role":"assistant","content":[{"type":"output_text","text":"Bounded native reply"}]}},
        {"timestamp":iso,"type":"event_msg","payload":{"type":"token_count","info":{"total_token_usage":{"input_tokens":20,"cached_input_tokens":3,"output_tokens":9,"reasoning_output_tokens":2,"total_tokens":29},"last_token_usage":{"input_tokens":20,"cached_input_tokens":3,"output_tokens":9,"reasoning_output_tokens":2,"total_tokens":29}}}},
    ]
    path.write_text("".join(json.dumps(v)+"\n" for v in rows))
    meta = view / ".sess-meta/roots.json"
    meta.parent.mkdir()
    meta.write_text(json.dumps(dict(schema="sess-roots.v1",host="fixture",sender_home="/synthetic",extra_roots=[])))
    archive = f"fixture={view}"
    call(legacy, "--data-dir", old, "--no-semantic", "index", "--source-home", archive)
    if os.environ.get("SESS_TEST_PACKED_INITIALIZER"):
        call(os.environ["SESS_TEST_PACKED_INITIALIZER"],"init-packed",new/"sess-blood.sqlite3")
    call(native, "--data-dir", new, "index", "--archive-home", archive)
    # Freeze independent copies, not in-place checkpoints of any source DB.
    def freeze(db, dest):
        with sqlite3.connect(db.as_uri()+"?mode=ro", uri=True) as src, sqlite3.connect(dest) as out:
            src.backup(out)
            out.execute("PRAGMA journal_mode=DELETE").fetchone()
        del src, out
        dest.chmod(0o400)
    lhs, rhs = root/"stock-detached.db", root/"blood-detached.db"
    freeze(old/"sess.db", lhs)
    freeze(new/"sess-blood.sqlite3", rhs)
    stamp = lambda p: hashlib.sha256(p.read_bytes()).hexdigest()
    snapshot = {p:stamp(p) for p in (lhs, rhs, path)}
    base = ["verify-migration", lhs, rhs]
    unproven = json.loads(call(native, *base, status=1))
    assert unproven["matched"] == 1 and unproven["unverified_source"] == 1, unproven
    checked = subprocess.run([native,*map(str,base),"--archive-home",archive],cwd=root,env=env,capture_output=True,text=True)
    report = json.loads(checked.stdout)
    assert report["matched"] == 1 and report["missing"] == 0 and report["additional"] == 0, report
    assert report["message_drift"] == 0 and report["source_digests_verified"] == 1, report
    assert checked.returncode == (0 if report["ready"] else 1), report
    print("actual-stock-oracle",json.dumps(report,sort_keys=True))
    assert snapshot == {p:stamp(p) for p in snapshot}
    drift = root/"native-drift.db"
    freeze(rhs,drift)
    drift.chmod(0o600)
    with sqlite3.connect(drift) as c:
        assert c.execute("SELECT count(*) FROM usage_events").fetchone()[0] > 0
        c.execute("UPDATE usage_events SET total=total+1")
        c.execute("UPDATE messages SET content='altered by test' WHERE id=(SELECT min(id) FROM messages)")
    del c
    diff = json.loads(call(native,"verify-migration",lhs,drift,"--archive-home",archive,status=1))
    assert diff["usage_drift"] == 1 and diff["usage_event_drift"] == 1 and diff["message_drift"] == 1 and diff["source_digests_verified"] == 1, diff
    grouped = root/"native-provider-drift.db"
    freeze(rhs,grouped)
    grouped.chmod(0o600)
    with sqlite3.connect(grouped) as c:
        c.execute("UPDATE usage_events SET provider='substituted-provider' WHERE event=(SELECT min(event) FROM usage_events)")
    del c
    misattributed = json.loads(call(native,"verify-migration",lhs,grouped,"--archive-home",archive,status=1))
    assert misattributed["usage_drift"] == 0 and misattributed["usage_event_drift"] == 1, misattributed
    rich = root/"old-estimates.db"
    freeze(lhs,rich)
    rich.chmod(0o600)
    with sqlite3.connect(rich) as c:
        c.execute("UPDATE usage_events SET estimated_cost_usd=0.125, cost_status='source_estimated', billing_mode='test-fixture'")
    del c
    unsupported = json.loads(call(native,"verify-migration",rich,rhs,"--archive-home",archive,status=1))
    assert unsupported["legacy_estimated_cost_rows"] > 0 and unsupported["legacy_rich_usage_rows"] > 0, unsupported
    assert unsupported["usage_cost_provenance_drift"] == 1, unsupported
    # Equal typed estimates can pass; losing a zero-valued estimate cannot.
    estimate_old, estimate_new = root/"estimated-stock.db", root/"estimated-native.db"
    freeze(lhs,estimate_old)
    freeze(rhs,estimate_new)
    for db in (estimate_old,estimate_new):
        db.chmod(0o600)
    with sqlite3.connect(estimate_old) as c:
        c.execute("UPDATE usage_events SET estimated_cost_usd=0, cost_status='source_estimated',cost_source='fixture-source',cost_currency='USD'")
    del c
    with sqlite3.connect(estimate_new) as c:
        assert c.execute("SELECT count(*) FROM usage_facts").fetchone()[0] > 0
        c.execute("UPDATE usage_facts SET estimated_usd=0,cost_status='source_estimated',cost_source='fixture-source',cost_currency='USD'")
    del c
    estimate_base = ["verify-migration",estimate_old,estimate_new,"--archive-home",archive]
    identical = json.loads(call(native,*estimate_base))
    assert identical["ready"] and identical["legacy_estimated_cost_rows"] and identical["usage_cost_provenance_drift"] == 0, identical
    with sqlite3.connect(estimate_new) as c:
        c.execute("UPDATE usage_facts SET estimated_usd=NULL")
    del c
    lost_zero = json.loads(call(native,*estimate_base,status=1))
    assert not lost_zero["ready"] and lost_zero["usage_cost_provenance_drift"] == 1, lost_zero
    (root/"native-link.db").symlink_to(rhs)
    call(native,"verify-migration",lhs,root/"native-link.db",status=2)
    (root/"stock-detached.db-wal").touch()
    call(native,*base,status=1)
    (root/"stock-detached.db-wal").unlink()
    # A source revision without a matching reindex must not receive a pass.
    path.write_bytes(path.read_bytes().replace(b"Bounded",b"Changed"))
    changed = json.loads(call(native,*base,"--archive-home",archive,status=1))
    assert not changed["ready"] and changed["unverified_source"] == 1 and not changed["source_digests_verified"], changed
    # Exact unsupported stock schema refusal, leaving prior snapshot untouched.
    unknown = root/"future.db"
    freeze(lhs,unknown)
    unknown.chmod(0o600)
    with sqlite3.connect(unknown) as c:
        c.execute("INSERT INTO schema_migrations VALUES(8,0)")
    del c
    call(native,"verify-migration",unknown,rhs,status=1)
    assert snapshot[lhs] == stamp(lhs) and snapshot[rhs] == stamp(rhs)
