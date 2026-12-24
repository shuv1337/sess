"""Stock dry-run differential and byte-safe detached native migration, synthetic only."""
import hashlib, json, os, pathlib, sqlite3, subprocess, sys, tempfile

rust, blood = [pathlib.Path(p).resolve(strict=True) for p in sys.argv[1:3]]
def sha(p):
    return hashlib.sha256(p.read_bytes()).hexdigest()
with tempfile.TemporaryDirectory(prefix="sess-redact-detached-") as scratch:
    root=pathlib.Path(scratch).resolve()
    source=root/"source"
    archive=source/"home/.codex/sessions/2026/12/22"
    archive.mkdir(parents=True)
    (source/".sess-meta").mkdir()
    (source/".sess-meta/roots.json").write_text(json.dumps(
        {"schema":"sess-roots.v1","host":"fixture","sender_home":"/synthetic","extra_roots":[]}))
    fixture=archive/"rollout-2026-12-22-fixture-00.jsonl"
    ts="2026-12-22T15:00:00Z"
    toks={"input_tokens":7,"output_tokens":10,"total_tokens":17}
    fixture.write_text("\n".join(map(json.dumps,[
        dict(type="session_meta",timestamp=ts,payload={"id":"fixture-redaction","cwd":"/synthetic"}),
        dict(type="response_item",timestamp=ts,payload=dict(type="message",role="user",content=[
            dict(type="input_text",text="background synthetic message")])),
        dict(type="event_msg",timestamp=ts,payload=dict(type="token_count",
                    info=dict(total_token_usage=toks,last_token_usage=toks))),
    ]))+"\n")
    old, native, result, failure, home=[root/n for n in ("stock","native","result","failure","home")]
    for p in (old,native,result,failure,home):p.mkdir(mode=0o700)
    env={"PATH":os.defpath,"HOME":str(home),"XDG_CONFIG_HOME":str(home/"config"),"TZ":"UTC"}
    def call(*args,ok=True):
        run=subprocess.run(args,cwd=root,env=env,capture_output=True,text=True)
        assert (run.returncode==0)==ok,(args,run.returncode,run.stdout,run.stderr)
        return run.stdout
    old_base=[rust,"--data-dir",old,"--no-semantic","--no-auto-index"]
    new_base=[blood,"--data-dir",native,"--no-semantic","--no-auto-index"]
    call(*old_base,"index","--source-home",f"fixture={source}")
    if os.environ.get("SESS_TEST_PACKED_INITIALIZER"):
        call(os.environ["SESS_TEST_PACKED_INITIALIZER"],"init-packed",native/"sess-blood.sqlite3")
    call(*new_base,"index","--archive-home",f"fixture={source}")
    stores=[old/"sess.db",native/"sess-blood.sqlite3"]
    secret="ghp_SyntheticLetters0123456789"
    password="Fixture200000Only"
    os.chmod(stores[0],0o600);os.chmod(stores[1],0o600)
    for db in stores:
        with sqlite3.connect(db) as c:
            c.execute("PRAGMA journal_mode=DELETE")
            c.execute("UPDATE conversations SET title=?",("retainedtitle "+secret,))
            c.execute("UPDATE messages SET content=?",("retainedmessage "+secret,))
            table="usage_events" if db==stores[0] else "usage_facts"
            c.execute(f"UPDATE {table} SET billing_base_url=?",(f"https://fixture:{password}@example.invalid",))
        c.close()
    with sqlite3.connect(stores[1]) as c:
        # Add a parser-consumed synthetic raw receipt, verify preservation.
        row=c.execute("SELECT id,fingerprint FROM conversations").fetchone()
        c.execute("CREATE TABLE migration_source_receipts(conversation INTEGER NOT NULL REFERENCES conversations(id) ON DELETE CASCADE,fingerprint TEXT NOT NULL,path TEXT NOT NULL,sha256 TEXT NOT NULL,blake3 TEXT NOT NULL,kind TEXT NOT NULL CHECK(kind IN('file','sqlite')),PRIMARY KEY(conversation,path)) WITHOUT ROWID")

        c.execute("INSERT INTO migration_source_receipts(conversation,fingerprint,path,sha256,blake3,kind) VALUES(?,?,?,?,?,?)",
                  (row[0],row[1],"invented/source.jsonl","f"*64,"a"*64,"file"))
    c.close()
    before={p:sha(p) for p in stores}
    old_audit=call(*old_base,"redact","--migrate","--dry-run")
    new_audit=call(*new_base,"redact","--migrate","--dry-run")
    assert old_audit==new_audit,(old_audit,new_audit)
    assert before=={p:sha(p) for p in stores}
    report=json.loads(call(*new_base,"redact","--migrate","--dry-run","--json"))
    assert (report["scanned"],report["changed"],report["titles"],report["messages"],report["usage"])==(1,1,1,1,1),report
    rewrite=call(*new_base,"redact","--migrate","--redact-output",result)
    assert "original untouched" in rewrite and secret not in rewrite and password not in rewrite
    output=result/"sess-blood.sqlite3"
    assert list(result.iterdir())==[output]
    assert secret.encode() not in output.read_bytes() and password.encode() not in output.read_bytes()
    run_audit=call(blood,"--data-dir",result,"redact","--migrate","--dry-run","--json")
    assert json.loads(run_audit)["changed"]==0
    for word,expect in (("retainedmessage",1),("retainedtitle",1),("syntheticletters0123456789",0)):
        found=json.loads(call(blood,"--data-dir",result,"search",word,"--json"))
        assert found["total_hits"]==expect,found
    with sqlite3.connect(output) as c:
        assert c.execute("SELECT sum(total) FROM usage_events").fetchone()==(17,)
        assert c.execute("SELECT count(*) FROM migration_source_receipts").fetchone()==(1,)
        assert c.execute("SELECT billing_base_url FROM usage_facts").fetchone()==(
                "https://fixture:***REDACTED:url_password***@example.invalid",)
        assert c.execute("PRAGMA integrity_check").fetchone()==("ok",)
    c.close()
    out_sha=sha(output)
    call(*new_base,"redact","--migrate","--redact-output",result,ok=False)
    assert list(result.iterdir())==[output] and sha(output)==out_sha
    (failure/"sess-blood.sqlite3").symlink_to(output)
    call(*new_base,"redact","--migrate","--redact-output",failure,ok=False)
    assert list(failure.iterdir())==[failure/"sess-blood.sqlite3"] and sha(output)==out_sha
    assert before=={p:sha(p) for p in stores}
    print("stock dry-run byte-identical; detached native rewrite preserves usage/receipts, rebuilds search, leaves source and existing targets byte-identical")
