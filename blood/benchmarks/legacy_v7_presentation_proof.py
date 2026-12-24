"""Stock CLI as controlled v7 seed; synthetic presentation and proof only."""
import hashlib, json, os, pathlib, sqlite3, subprocess, sys, tempfile
import time
stock,native=[pathlib.Path(p).resolve(strict=True) for p in sys.argv[1:3]]
def digest(p):return hashlib.sha256(p.read_bytes()).hexdigest()
with tempfile.TemporaryDirectory(prefix="sess-v7-present-") as t:
    r=pathlib.Path(t).resolve()
    old,new,fake,archive=[r/n for n in ("old","new","fake","archive")]
    for d in (old,new,fake,archive):d.mkdir(mode=0o700)
    host="fixture"
    events=archive/"home/.codex/sessions/2026/12/22"
    events.mkdir(parents=True)
    (archive/".sess-meta").mkdir()
    (archive/".sess-meta/roots.json").write_text(json.dumps(
        {"schema":"sess-roots.v1","host":host,"sender_home":"/synthetic","extra_roots":[]}))
    f=events/"rollout-2026-12-22-test.jsonl"
    time0="2026-12-22T00:00:00Z"
    content=[
        {"timestamp":time0,"type":"session_meta","payload":{"id":"fiction-schema-v7","timestamp":time0,"cwd":"/project","model_provider":"fiction"}},
        {"timestamp":time0,"type":"turn_context","payload":{"model":"fiction-model"}},
        {"timestamp":time0,"type":"response_item","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":"archive proof invented"}]}},
        {"timestamp":time0,"type":"event_msg","payload":{"type":"token_count","info":{
            "total_token_usage":{"input_tokens":33,"output_tokens":5,"total_tokens":38},
            "last_token_usage":{"input_tokens":33,"output_tokens":5,"total_tokens":38}}}}]
    f.write_text("\n".join(map(json.dumps,content))+"\n")
    env={"PATH":os.defpath,"HOME":str(fake),"XDG_CONFIG_HOME":str(fake/"config"),"LANG":"C","TZ":"UTC"}
    def run(*argv,ok=True):
        x=subprocess.run(argv,cwd=r,env=env,capture_output=True,text=True)
        assert (x.returncode==0)==ok,(argv,x.stdout,x.stderr)
        return x
    source=old/"sess.db"
    run(stock,"--data-dir",old,"--all","--no-semantic","index","--source-home",f"{host}={archive}")
    source.chmod(0o600)
    sha=digest(f)
    with sqlite3.connect(source) as c:
        c.execute("PRAGMA journal_mode=DELETE")
        # Capture actual original table schema and values; enrich only
        # fictitious stock rows so every query variant is exercised.
        id,=c.execute("SELECT id FROM conversations").fetchone()
        c.execute("UPDATE messages SET model='fiction-model',timestamp=NULL")
        c.execute("""UPDATE usage_events SET model='fiction-model',provider_family='invented-provider-family',
              model_family='invented-model-family',token_semantics='source-counted',estimated_cost_usd=0,
              cost_status='source_estimated',cost_source='fiction',request_attempts=2,pricing_version='invented-v7',
              interval_start=6,interval_end=8,component_total_tokens=45,task='fiction-task'""")
        assert c.execute("SELECT conversation_id,host,logical_path,sha256 FROM conversation_source_digests").fetchone()==(id,host,str(f.relative_to(archive)),sha)
        fields=[x[1] for x in c.execute("PRAGMA table_info(usage_events)")]
        stock_event=dict(zip(fields,c.execute("SELECT * FROM usage_events").fetchone()))
    c.close()
    stock_sha=digest(source)
    run(native,"import-legacy-v7",source,new)
    idx=new/"sess-blood.sqlite3"
    before=digest(idx)
    shown=json.loads(run(native,"--data-dir",new,"view",str(id),"--host",host,"--json").stdout)
    assert shown["messages"][0]["model"]=="fiction-model"
    assert shown["messages"][0]["legacy"]["original_timestamp"] is None
    common=[native,"--data-dir",new,"usage","--events","--legacy-provenance","--host",host]
    e=json.loads(run(*common,"--provider-family","invented-provider-family","--model-family","invented-model-family",
        "--token-semantics","source-counted").stdout)["events"]
    assert len(e)==1 and {k:e[0][k] for k in fields}==stock_event,e
    deny=json.loads(run(*common,"--provider-family","missing").stdout)
    assert deny["events"]==[]
    argv=[native,"prove-legacy-archive",idx,f"{host}={archive}"]
    proof=json.loads(run(*argv).stdout)
    assert proof=={"claimed_byte_proof":True,"conversations":1,"verified_rows":1,"stamped":False,"publish_authorized":False},proof
    assert digest(idx)==before
    normal=f.read_bytes()
    f.write_bytes(normal+b"changed")
    before_failed=digest(idx)
    run(*argv,"--stamp-private",ok=False)
    assert digest(idx)==before_failed # no partial proof storage
    f.write_bytes(normal)
    got=json.loads(run(*argv,"--stamp-private").stdout)
    assert got["stamped"] and not got["publish_authorized"],got
    with sqlite3.connect(idx.as_uri()+"?mode=ro",uri=True) as c:
        hit=c.execute("SELECT conversation,path,sha256,blake3,kind FROM migration_source_receipts").fetchone()
        assert (hit[0],hit[1],hit[2],len(hit[3]),hit[4])==(id,str(f.relative_to(archive)),sha,64,"file")
        assert c.execute("SELECT verified_rows FROM legacy_v7_claim_proof").fetchone()==(1,)
    c.close()
    assert digest(source)==stock_sha
    missing=new/"missing-synthetic.db"
    missing.write_bytes(idx.read_bytes());missing.chmod(0o600)
    with sqlite3.connect(missing) as c:
        c.execute("DELETE FROM legacy_v7_digests")
    c.close()
    absent=digest(missing)
    refused=json.loads(run(native,"prove-legacy-archive",missing,f"{host}={archive}","--stamp-private",ok=False).stdout)
    assert refused["missing_claims"]==1 and not refused["stamped"] and digest(missing)==absent
    print("original stock v7 fields matched in native scoped view/usage (including nullable timestamps and explicit estimated zero); SHA proof read-only/digest failure atomic; exact native detached receipts stamped without enabling publication")
