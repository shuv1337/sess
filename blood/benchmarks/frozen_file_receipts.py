"""Synthetic frozen Receipt Plan proof, without scanning a real source tree."""
import argparse, hashlib, json, os, pathlib, sqlite3, subprocess, tempfile, time

p=argparse.ArgumentParser()
p.add_argument("native",type=pathlib.Path)
p.add_argument("--count",type=int,default=23)
p.add_argument("--page",type=int,default=7)
p.add_argument("--unclaimed",type=int,default=0)
a=p.parse_args()
exe=a.native.resolve(strict=True)
assert a.count>=3 and 2<=a.page<=256 and 0<=a.unclaimed<=30000
def sha(data):return hashlib.sha256(data).hexdigest()
with tempfile.TemporaryDirectory(prefix="sess-frozen-receipts-") as t:
    base=pathlib.Path(t).resolve()
    stage,root,fake=[base/k for k in ("staged","archive","home")]
    for d in (stage,root,fake):d.mkdir(mode=0o700)
    # Single directory with >20,000 entries proves this is not a paged
    # wrapper over either old inventory cap.
    md=root/".sess-meta";md.mkdir()
    meta=md/"roots.json";meta.write_text(json.dumps(
        {"schema":"sess-roots.v1","host":"fixture","sender_home":"/synthetic","extra_roots":[]}))
    logs=root/"home/.codex/sessions/2026/12/22";logs.mkdir(parents=True)
    for i in range(a.unclaimed):
        (logs/f"rollout-unclaimed-{i:06}.jsonl").write_bytes(b"not claimed\n")
    receipts=base/"frozen.jsonl"
    text_rows=[]
    samples={}
    for i in range(a.count):
        name=f"rollout-2026-12-22-invented-{i:06}.jsonl"
        ref=logs/name
        lines=[
            {"type":"session_meta","timestamp":"2026-12-22T00:00:00Z","payload":{"id":f"invented-{i}","cwd":"/fixture"}},
            {"type":"response_item","payload":{"type":"message","role":"user","content":[
                {"type":"input_text","text":f"synthetic page corpus {i}"}]}}]
        raw=("\n".join(map(json.dumps,lines))+"\n").encode()
        ref.write_bytes(raw)
        if i<=a.page: samples[i]=(ref,raw)
        text_rows.append(json.dumps({"schema":"sess-receipt.v1","host":"fixture","logical_path":str(ref.relative_to(root)),
                                     "sha256":sha(raw),"size_bytes":len(raw),"seq":i+1,"physical_path":"/not-authorized"}))
    log=("\n".join(text_rows)+"\n").encode()
    receipts.write_bytes(log)
    env={"PATH":os.defpath,"HOME":str(fake),"XDG_CONFIG_HOME":str(fake/"config"),"LANG":"C.UTF-8"}
    if os.environ.get("SESS_TEST_PACKED_INITIALIZER"):
        subprocess.run([os.environ["SESS_TEST_PACKED_INITIALIZER"],"init-packed",stage/"sess-blood.sqlite3"],cwd=base,env=env,check=True,capture_output=True)
    prefix=[exe,"--data-dir",stage,"index","--archive-home",f"fixture={root}","--host","fixture","--paths-from",receipts]
    def call(*args,ok=True):
        r=subprocess.run([*prefix,*args],cwd=base,env=env,capture_output=True,text=True,timeout=30)
        assert (r.returncode==0)==ok,(r.returncode,r.stdout,r.stderr,args)
        return json.loads(r.stdout) if r.stdout else None
    db=stage/"sess-blood.sqlite3"
    started=time.monotonic()
    page=["--receipt-page-size",str(a.page)]
    first=call(*page)
    assert first["sequence"]==min(a.page,a.count),first
    assert first["plan_sha256"]==sha(log),first
    if not first["plan_complete"]:
        old=db.read_bytes()
        receipts.write_bytes(log[:4]+b"x"+log[5:])
        call(*page,ok=False)
        receipts.write_bytes(log)
        assert db.read_bytes()==old
        with sqlite3.connect(db.as_uri()+"?mode=ro",uri=True) as c:
            assert c.execute("SELECT complete FROM receipt_file_plans").fetchone()==(0,)
        root_state=meta.read_bytes()
        meta.write_bytes(root_state+b"\n")
        call(*page,ok=False)
        meta.write_bytes(root_state)
        assert db.read_bytes()==old
        name,body=samples[a.page]
        name.write_bytes(body.replace(b"synthetic",b"modified!"))
        call(*page,ok=False)
        name.write_bytes(body)
        assert db.read_bytes()==old
        call(ok=False) # ordinary append replay cannot take over a frozen run
        assert db.read_bytes()==old
    last=first
    pages=1
    while not last["plan_complete"]:
        following=call(*page)
        assert following["start_offset"]==last["end_offset"]
        assert following["indexed"]==following["sequence"]-last["sequence"]
        assert following["sequence"]>last["sequence"]
        last=following;pages+=1
    assert last["sequence"]==a.count and last["end_offset"]==len(log)
    saved=db.read_bytes()
    again=call(*page)
    assert again["indexed"]==0 and again["plan_complete"] and again["sequence"]==a.count
    assert db.read_bytes()==saved
    with sqlite3.connect(db.as_uri()+"?mode=ro",uri=True) as c:
        assert c.execute("SELECT count(*) FROM conversations").fetchone()==(a.count,)
        assert c.execute("SELECT count(*) FROM stock_lexical_docs").fetchone()==(a.count,)
        assert c.execute("SELECT count(*) FROM receipt_file_plan_seen").fetchone()==(a.count,)
        assert c.execute("SELECT count(*) FROM migration_source_receipts").fetchone()==(a.count,)
        assert c.execute("SELECT last_seq FROM receipt_cursors").fetchone()==(a.count,)
        assert c.execute("SELECT complete FROM receipt_file_plans").fetchone()==(1,)
    elapsed=time.monotonic()-started
    print(f"frozen exact-file resume: {a.count} source rows, {a.unclaimed} unclaimed, {pages} atomic pages, {elapsed:.2f}s; frozen prefix/meta/content fail-closed and full receipts retained")
