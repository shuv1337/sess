"""Explicit independent-file receipt replay parity and synthetic sparse active timings."""
import argparse, hashlib, json, os, pathlib, sqlite3, statistics, subprocess, tempfile, time

p=argparse.ArgumentParser()
p.add_argument("exe",type=pathlib.Path)
p.add_argument("--count",type=int,default=8000)
p.add_argument("--pairs",type=int,default=13)
a=p.parse_args()
assert 4 <= a.count <= 16000 and 3 <= a.pairs <= 51
exe=a.exe.resolve(strict=True)
def sha(f): return hashlib.sha256(f.read_bytes()).hexdigest()
flag="--receipt-independent-only"
with tempfile.TemporaryDirectory(prefix="sess-independent-") as tmp:
    root=pathlib.Path(tmp).resolve()
    archive=root/"archive"
    logs=archive/"home/.codex/sessions"
    ext=archive/"ext/declared"
    meta=archive/".sess-meta/roots.json"
    for d in [logs,ext,meta.parent]: d.mkdir(parents=True)
    metadata=dict(schema="sess-roots.v1",host="fixture",sender_home="/unused",extra_roots=[
        dict(id="declared",agent="codex",sender_path="/unused",view_rel="ext/declared",origin=None)])
    meta.write_text(json.dumps(metadata))
    def source(i,body="synthetic text",folder=logs):
        f=folder/f"rollout-invented-{i:06}.jsonl"
        f.write_text("".join(json.dumps(v)+"\n" for v in [
            dict(type="session_meta",payload=dict(id=f"invented-{i}",timestamp="2026-12-24T00:00:00Z")),
            dict(type="response_item",timestamp="2026-12-24T00:00:01Z",
                 payload=dict(type="message",role="user",content=[dict(type="input_text",text=body)]))]))
        return f
    for i in range(a.count): source(i)
    first=source(0); second=source(1); third=source(a.count,folder=ext)
    log=root/"receipts.jsonl"; prefix=b""; seq=0
    def receipt(f,n,**edits):
        row=dict(schema="sess-receipt.v1",host="fixture",logical_path=str(f.relative_to(archive)),
                 physical_path="/not/trusted",sha256=sha(f),size_bytes=f.stat().st_size,seq=n)
        row.update(edits)
        return (json.dumps(row)+"\n").encode()
    home=root/"fake-home";home.mkdir(mode=0o700)
    env=dict(PATH="/usr/bin:/bin",HOME=str(home),XDG_DATA_HOME=str(home/"data"),
             XDG_CONFIG_HOME=str(home/"config"),LANG="C")
    modes=["inventory","independent"]; db={m:root/m for m in modes}
    for d in db.values(): d.mkdir(mode=0o700)
    def invoke(m,okay=True,override=None):
        args=["index","--archive-home",f"fixture={archive}","--host","fixture","--paths-from",log]
        if m=="independent": args.append(flag)
        cmd=[exe,"--data-dir",db[m],*(args if override is None else override)]
        if pathlib.Path("/usr/bin/sandbox-exec").is_file():
            cmd=["/usr/bin/sandbox-exec","-p","(version 1) (allow default) (deny network*)",*cmd]
        start=time.perf_counter_ns()
        proc=subprocess.run(cmd,cwd=root,env=env,capture_output=True,text=True,timeout=30)
        elapsed=(time.perf_counter_ns()-start)/1e6
        assert (proc.returncode==0)==okay,(m,proc.returncode,proc.stderr[-500:])
        return json.loads(proc.stdout) if okay else None,elapsed
    def state(m):
        f=db[m]/"sess-blood.sqlite3"
        with sqlite3.connect(f.as_uri()+"?mode=ro",uri=True) as c:
            return {t:c.execute(f"SELECT * FROM {t} ORDER BY 1,2").fetchall()
                    for t in ["conversations","messages","migration_source_receipts","receipt_cursors",
                              "source_lineage","usage_events","provider_links"]}
    def same():
        assert state(modes[0])==state(modes[1]),"logical DB mismatch"
    def unchanged(m):
        return sha(db[m]/"sess-blood.sqlite3")
    cases=[]
    def accept(name,new,partial=b""):
        global prefix,seq
        log.write_bytes(prefix+new+partial)
        values=[invoke(m)[0] for m in modes];assert values[0]==values[1],(name,values)
        prefix+=new;same()
        cases.append(dict(case=name,values=values[0]))
    seq=1; accept("bootstrap",receipt(first,seq))
    seq+=1; accept("declared-extra",receipt(third,seq))
    old={m:unchanged(m) for m in modes}
    def reject(name,raw,which=modes):
        log.write_bytes(raw)
        for m in which:
            invoke(m,False);assert unchanged(m)==old[m],name
        cases.append(dict(case=name,rejected=which,unchanged=True))
    accept("partial-tail",b"",receipt(second,seq+1)[:20])
    reject("rewritten-prefix",prefix.replace(b"not/trusted",b"bad/trusted")+receipt(second,seq+1))
    reject("bad-size",prefix+receipt(second,seq+1,size_bytes=1))
    reject("bad-sha",prefix+receipt(second,seq+1,sha256="0"*64))
    reject("unknown-path",prefix+receipt(second,seq+1,logical_path="home/not/a/source.jsonl"))
    alias=second.with_name(second.name.upper().replace("ROLLOUT-","rollout-").replace(".JSONL",".jsonl"))
    if alias.exists() and alias!=second:
        reject("case-aliased-leaf",prefix+receipt(second,seq+1,logical_path=str(alias.relative_to(archive))))
    for loc,phase in [("home/.local/share/opencode/opencode.db","sqlite"),
                      ("home/.cursor/projects/p/agent-transcripts/chat.jsonl","compound"),
                      ("home/.cursor/chats/a/b/store.db","archive-only")]:
        unsupported=archive/loc;unsupported.parent.mkdir(parents=True,exist_ok=True);unsupported.write_text("not independent")
        reject("mixed-"+phase,prefix+receipt(second,seq+1)+receipt(unsupported,seq+2),["independent"])
    original=second.with_suffix(".bak");second.rename(original);second.symlink_to(original)
    try: reject("source-symlink",prefix+receipt(second,seq+1),["independent"])
    finally: second.unlink();original.rename(second)
    meta.write_text(json.dumps({**metadata,"host":"foreign"}))
    try: reject("foreign-roots",prefix+receipt(second,seq+1))
    finally: meta.write_text(json.dumps(metadata))
    meta.write_text(json.dumps({**metadata,"extra_roots":metadata["extra_roots"]*2}))
    try: reject("duplicate-roots",prefix+receipt(second,seq+1))
    finally: meta.write_text(json.dumps(metadata))
    real=ext.with_name("moved");ext.rename(real);ext.symlink_to(real,target_is_directory=True)
    try: reject("ext-symlink",prefix+receipt(second,seq+1))
    finally: ext.unlink();real.rename(ext)
    log.write_bytes(prefix)
    for override in [["index","--host","fixture","--paths-from",log,flag],
         ["index","--archive-home",f"fixture={archive}","--host","fixture","--paths-from",log,
          "--receipt-page-size","2",flag],["stats","--host","fixture",flag]]:
        invoke("independent",False,override);assert unchanged("independent")==old["independent"]
    cases.append(dict(case="explicit-scope-guards",rejected=3,unchanged=True))
    seq+=1; row=receipt(second,seq);seq+=1
    accept("duplicate-path-latest",row+receipt(second,seq))
    times={m:[] for m in modes}
    for i in range(a.pairs):
        source(1,f"synthetic changed {i}")
        seq+=1;new=receipt(second,seq);log.write_bytes(prefix+new)
        vals={}
        for m in (modes if i%2==0 else modes[::-1]):
            value,ms=invoke(m);vals[m]=value;times[m].append(ms)
        assert vals[modes[0]]==vals[modes[1]] and vals[modes[0]]["indexed"]==1
        prefix+=new;same()
    s=state("independent")
    assert len(s["conversations"])==3 and len(s["migration_source_receipts"])==3
    assert s["receipt_cursors"][0][2]==len(prefix) and s["receipt_cursors"][0][4]==seq
    print(json.dumps(dict(source_files=a.count+1,pairs=a.pairs,exe_sha256=sha(exe),
        timings_ms=times,p50_ms={m:statistics.median(t) for m,t in times.items()},
        exact_active_pairs=a.pairs,logical_rows={t:len(v) for t,v in s.items()},cases=cases),indent=2))
