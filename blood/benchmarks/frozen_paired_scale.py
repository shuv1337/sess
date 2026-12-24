"""Paired frozen page replay on a generated same-root receipt plan, no real data."""
import argparse, hashlib, json, pathlib, sqlite3, statistics, subprocess, tempfile, time
p=argparse.ArgumentParser()
p.add_argument("baseline",type=pathlib.Path)
p.add_argument("candidate",type=pathlib.Path)
p.add_argument("--count",type=int,default=25000)
p.add_argument("--page",type=int,default=256)
p.add_argument("--unclaimed",type=int,default=0)
a=p.parse_args()
assert 3<=a.count<=25000 and 2<=a.page<=256 and 0<=a.unclaimed<=30000
executables=[a.baseline.resolve(strict=True),a.candidate.resolve(strict=True)]
def digest(b): return hashlib.sha256(b).hexdigest()
with tempfile.TemporaryDirectory(prefix="sess-frozen-paired-") as t:
    root=pathlib.Path(t).resolve();archive=root/"archive";home=root/"fake-home";home.mkdir(mode=0o700)
    logs=archive/"home/.codex/sessions/2026/12/24";logs.mkdir(parents=True)
    meta=archive/".sess-meta/roots.json";meta.parent.mkdir()
    meta.write_text(json.dumps(dict(schema="sess-roots.v1",host="fixture",sender_home="/invented",extra_roots=[])))
    log=root/"frozen.jsonl";offsets=[0];expected=[]
    with log.open("wb") as stream:
        for i in range(a.count):
            f=logs/f"rollout-invented-{i:06}.jsonl"
            raw=("".join(json.dumps(v)+"\n" for v in [
                dict(type="session_meta",timestamp="2026-12-24T00:00:00Z",payload=dict(id=f"invented-{i}",cwd="/fixture")),
                dict(type="response_item",timestamp="2026-12-24T00:00:01Z",payload=dict(type="message",role="user",
                    content=[dict(type="input_text",text=f"invented frozen alpha group{i%17} value{i}")]))])).encode()
            f.write_bytes(raw);key=str(f.relative_to(archive));sha=digest(raw);expected.append((key,sha))
            row=(json.dumps(dict(schema="sess-receipt.v1",host="fixture",logical_path=key,sha256=sha,size_bytes=len(raw),seq=i+1,physical_path="/not-used"))+"\n").encode()
            stream.write(row);offsets.append(offsets[-1]+len(row))
    for i in range(a.unclaimed):(logs/f"rollout-unclaimed-{i:06}.jsonl").write_bytes(b"unclaimed, never parse\n")
    plan=digest(log.read_bytes());modes=["baseline","candidate"];db={m:root/m for m in modes}
    for d in db.values():d.mkdir(mode=0o700)
    env=dict(PATH="/usr/bin:/bin",HOME=str(home),XDG_DATA_HOME=str(home/"data"),XDG_CONFIG_HOME=str(home/"cfg"),LANG="C")
    def invoke(m,args):
        e=executables[modes.index(m)];cmd=[e,"--data-dir",db[m],*args]
        if pathlib.Path("/usr/bin/sandbox-exec").is_file():cmd=["/usr/bin/sandbox-exec","-p","(version 1) (allow default) (deny network*)",*cmd]
        start=time.perf_counter_ns();r=subprocess.run(cmd,cwd=root,env=env,capture_output=True,text=True,timeout=30)
        ms=(time.perf_counter_ns()-start)/1e6
        assert r.returncode==0,(m,r.returncode,r.stderr[-500:])
        return json.loads(r.stdout),ms
    args=["index","--archive-home",f"fixture={archive}","--host","fixture","--paths-from",log,"--receipt-page-size",str(a.page)]
    samples={m:[] for m in modes};pages=[];seq=0
    while seq<a.count:
        vals={}
        for m in (modes if len(pages)%2==0 else modes[::-1]):
            vals[m],ms=invoke(m,args);samples[m].append(ms)
        expected_seq=min(seq+a.page,a.count);v=vals["candidate"]
        assert v==vals["baseline"] and v["sequence"]==expected_seq and v["indexed"]==expected_seq-seq
        assert v["plan_sha256"]==plan and v["start_offset"]==offsets[seq] and v["end_offset"]==offsets[expected_seq]
        assert v["plan_complete"]==(expected_seq==a.count)
        pages.append(v);seq=expected_seq
    dbs={m:db[m]/"sess-blood.sqlite3" for m in modes}
    for m in modes:
        before=digest(dbs[m].read_bytes());v,_=invoke(m,args)
        assert v["indexed"]==0 and v["plan_complete"] and v["sequence"]==a.count
        assert digest(dbs[m].read_bytes())==before
    tables=["conversations","messages","usage_events","source_lineage","provider_links","migration_source_receipts",
        "receipt_cursors","receipt_file_plans","receipt_file_plan_seen","stock_lexical_docs","stock_lexical_meta","stock_lexical_terms"]
    proof={}
    with sqlite3.connect(dbs["baseline"].as_uri()+"?mode=ro",uri=True) as l, sqlite3.connect(dbs["candidate"].as_uri()+"?mode=ro",uri=True) as r:
        for c in [l,r]:
            assert c.execute("PRAGMA quick_check").fetchone()==("ok",)
            assert c.execute("SELECT count(*) FROM conversations").fetchone()==(a.count,)
            assert c.execute("SELECT path,sha256 FROM migration_source_receipts ORDER BY path").fetchall()==expected
            assert c.execute("SELECT byte_offset,last_seq FROM receipt_cursors").fetchone()==(len(log.read_bytes()),a.count)
            assert c.execute("SELECT complete FROM receipt_file_plans").fetchone()==(1,)
        for table in tables:
            cols=[x[1] for x in l.execute(f"PRAGMA table_info({table})")];assert cols and cols==[x[1] for x in r.execute(f"PRAGMA table_info({table})")]
            q=f"SELECT * FROM {table} ORDER BY "+",".join(str(i+1) for i in range(len(cols)))
            left,right=l.execute(q),r.execute(q)
            h=hashlib.sha256();n=0
            while True:
                x,y=left.fetchmany(1024),right.fetchmany(1024);assert x==y,table
                if not x:break
                for row in x:
                    h.update(json.dumps(row,ensure_ascii=False,default=lambda v:{"hex":v.hex()},separators=(",",":")).encode()+b"\n")
                n+=len(x)
            proof[table]=dict(rows=n,sha256=h.hexdigest())
    searches=[]
    for query in ["alpha","group7","value17","absentword"]:
        argv=["search",query,"--host","fixture","--all","--no-auto-index","--json","--limit","20"]
        left,_=invoke("baseline",argv);right,_=invoke("candidate",argv)
        # The CLI reports independently measured wall-clock query time.
        # Compare every other field exactly, and retain both raw timings.
        clocks={m:doc["query_time_ms"] for m,doc in (("baseline",left),("candidate",right))}
        assert all(type(v) is int and v>=0 for v in clocks.values())
        semantic_left={k:v for k,v in left.items() if k!="query_time_ms"}
        semantic_right={k:v for k,v in right.items() if k!="query_time_ms"}
        assert semantic_left==semantic_right,query
        searches.append(dict(query=query,sha256=digest(json.dumps(semantic_left,sort_keys=True).encode()),
            hits=left.get("total_hits"),query_time_ms=clocks))
    print(json.dumps(dict(claimed=a.count,unclaimed=a.unclaimed,page_size=a.page,plan_sha256=plan,
        exe_sha256={m:digest(executables[i].read_bytes()) for i,m in enumerate(modes)},pages=len(pages),atomic_pages=pages,
        timings_ms=samples,total_ms={m:sum(v) for m,v in samples.items()},p50_ms={m:statistics.median(v) for m,v in samples.items()},
        frozen_completion_replay_unchanged=True,logical_tables=proof,searches=searches),indent=2))
