#!/usr/bin/env python3
"""Run pinned Sess binaries on a bounded, generated archive; no live sources."""
import argparse
import collections
import datetime as dt
import hashlib
import json
import math
import os
import pathlib
import platform
import re
import sqlite3
import statistics
import subprocess
import tempfile
import time

p=argparse.ArgumentParser(description=__doc__)
p.add_argument("stock",type=pathlib.Path)
p.add_argument("blood",type=pathlib.Path)
p.add_argument("--stock-commit",required=True)
p.add_argument("--blood-commit",required=True)
p.add_argument("--sessions",type=int,default=20_000)
p.add_argument("--rounds",type=int,default=2)
p.add_argument("--samples",type=int,default=42)
p.add_argument("--compare-native",action="store_true",help="Use the first binary as a prior Blood build, not stock Rust")
p.add_argument("--output",type=pathlib.Path,required=True)
p.add_argument("--check-next-file-is-rejected",action="store_true")
a=p.parse_args()
assert platform.system()=="Darwin","this harness measures Darwin time -l RSS"
assert 100<=a.sessions<=50_000 and 1<=a.rounds<=3 and 10<=a.samples<=80
reference="prior_blood" if a.compare_native else "stock"
bins={reference:a.stock.resolve(strict=True),"blood":a.blood.resolve(strict=True)}
label={reference:a.stock_commit,"blood":a.blood_commit}
a.output=a.output.resolve()
def sha(path): return hashlib.sha256(path.read_bytes()).hexdigest()
def kib_tree(path): return sum(row.stat().st_size for row in path.rglob("*") if row.is_file())

def percentile(values,p):
    return sorted(values)[max(0,math.ceil(len(values)*p)-1)]
def summary(values):
    return dict(n=len(values),p50=statistics.median(values),p95=percentile(values,.95),maximum=max(values))
def measured(items):
    return {"wall_ms":summary([x["wall_ms"] for x in items]),
            "peak_rss_mib":summary([x["rss_bytes"]/(1024*1024) for x in items])}
def words(id):
    return " ".join(f"token{((id*19+i*11)%131):03}" for i in range(10+(id%89)))

with tempfile.TemporaryDirectory(prefix="sess-scaling-oracle-") as name:
    work=pathlib.Path(name).resolve()
    safe_home=work/"fake-home";safe_home.mkdir(mode=0o700)
    archive=work/"archive";archive.mkdir(mode=0o700)
    meta=archive/".sess-meta/roots.json";meta.parent.mkdir()
    meta.write_text(json.dumps(dict(schema="sess-roots.v1",host="scale-fixture",sender_home="/scale-synthetic",extra_roots=[])))
    env=dict(os.environ,HOME=str(safe_home),XDG_DATA_HOME=str(safe_home/"data"),XDG_CONFIG_HOME=str(safe_home/"config"),
             XDG_CACHE_HOME=str(safe_home/"cache"))
    for key in list(env):
        if key.startswith(("SESS_","CODEX_","CLAUDE_","OPENCODE_","CURSOR_","S2CODE_","HERMES_","PI_")):
            del env[key]
    now=dt.datetime.now(dt.timezone.utc).replace(microsecond=0)
    t0=now-dt.timedelta(days=340)
    identity=lambda i:f"e9237000-{i//1000:04x}-4000-8000-{i:012x}"
    root=lambda i:archive/"home/.codex/sessions/2026/12"/f"{(1+i//1000):02}"
    def file(i): return root(i)/f"rollout-{i:06}-{identity(i)}.jsonl"
    for i in range(0,a.sessions+1,1000):
        root(i).mkdir(parents=True,exist_ok=True)
    def source(i,edited=False):
        started=t0+dt.timedelta(minutes=24*i)
        when=lambda s:(started+dt.timedelta(seconds=s)).isoformat().replace("+00:00","Z")
        prompt=f"runbook synthetic cloudmark session {i} coverage topic{(i*13)%97:02} needle{i:06}"
        if i%7==0: prompt+=" focusedcore"
        body=f"{words(i)} "+("cloudmark "*(1+i%11))+" rotating marker"
        if edited: body+=" editobserved cohortx"
        entries=[
            {"timestamp":when(0),"type":"session_meta","payload":{"id":identity(i),"cwd":"/scale-synthetic/engineering","timestamp":when(0)}},
            {"timestamp":when(0),"type":"response_item","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":prompt}]}},
            {"timestamp":when(2),"type":"response_item","payload":{"type":"message","role":"assistant","content":[{"type":"output_text","text":body}]}},
            {"timestamp":when(4),"type":"response_item","payload":{"type":"message","role":"assistant","content":[{"type":"output_text","text":"final session artifact"}]}},
        ]
        file(i).write_text("".join(json.dumps(v,separators=(",",":"))+"\n" for v in entries))
    begin=time.perf_counter()
    for i in range(a.sessions): source(i)
    gen_s=time.perf_counter()-begin
    source_bytes=kib_tree(archive)
    print(f"Generated {a.sessions} synthetic sessions / {source_bytes/1024**2:.1f} MiB in {gen_s:.2f}s",flush=True)
    fixture=f"scale-fixture={archive}"
    inv={}
    phases={x:{name:[] for name in ("fresh","unchanged","incremental","sparse","dense")} for x in bins}
    dirs={}
    def run(engine,argv,status=0):
        t=time.perf_counter_ns()
        result=subprocess.run(["/usr/bin/time","-l",bins[engine],*map(str,argv)],env=env,cwd=work,
           capture_output=True,text=True,timeout=180,check=False)
        wall=(time.perf_counter_ns()-t)/1e6
        if result.returncode!=status:
            raise RuntimeError(json.dumps(dict(engine=engine,argv=argv,exit=result.returncode,out=result.stdout[-1400:],stderr=result.stderr[-2400:]),default=str))
        m=re.search(r"(?m)^\s*(\d+)\s+maximum resident set size\s*$",result.stderr)
        assert m,result.stderr
        return {"wall_ms":wall,"rss_bytes":int(m[1]),"stdout":result.stdout[-640:],"output":result.stdout}
    def clean_measure(row):
        return {k:v for k,v in row.items() if k!="output"}
    pinned_hash={x:sha(y) for x,y in bins.items()}
    for mode in bins:
        inv[mode]=dict(path=str(bins[mode]),sha256=pinned_hash[mode],commit=label[mode],
                       version=run(mode,["--version"])["output"].strip())
    def index_args(engine,where):
        return ["--data-dir",where,*(["--no-semantic"] if engine=="stock" else []),"index",
                "--source-home" if engine=="stock" else "--archive-home",fixture]
    for r in range(a.rounds):
        order=[reference,"blood"] if r%2==0 else ["blood",reference]
        for engine in order:
            target=work/f"{engine}-{r}"
            target.mkdir(mode=0o700)
            dirs[(engine,r)]=target
            phases[engine]["fresh"].append(clean_measure(run(engine,index_args(engine,target))))
            print(f"{engine} fresh round {r+1}: {phases[engine]['fresh'][-1]['wall_ms']:.0f} ms",flush=True)
        for engine in reversed(order):
            runlog=clean_measure(run(engine,index_args(engine,dirs[(engine,r)])))
            phases[engine]["unchanged"].append(runlog)
            print(f"{engine} unchanged round {r+1}: {runlog['wall_ms']:.0f} ms",flush=True)
    edited_ids=list(range(13,a.sessions,50))
    before={engine:kib_tree(dirs[(engine,a.rounds-1)]) for engine in bins}
    for i in edited_ids: source(i,edited=True)
    for r in range(a.rounds):
        order=["blood",reference] if r%2==0 else [reference,"blood"]
        for engine in order:
            log=clean_measure(run(engine,index_args(engine,dirs[(engine,r)])))
            phases[engine]["incremental"].append(log)
            print(f"{engine} incremental round {r+1}: {log['wall_ms']:.0f} ms",flush=True)
    def indexed(engine,at):
        db=at/("sess.db" if engine=="stock" else "sess-blood.sqlite3")
        with sqlite3.connect(db.as_uri()+"?mode=ro",uri=True) as c:
            result=dict(sessions=c.execute("SELECT count(*) FROM conversations").fetchone()[0],
                msgs=c.execute("SELECT count(*) FROM messages").fetchone()[0],
                edited=c.execute("SELECT count(*) FROM messages WHERE content LIKE '%editobserved cohortx%'").fetchone()[0])
        assert result==dict(sessions=a.sessions,msgs=a.sessions*3,edited=len(edited_ids)),(engine,result)
        return result
    counts={engine:indexed(engine,dirs[(engine,a.rounds-1)]) for engine in bins}
    after={engine:kib_tree(dirs[(engine,a.rounds-1)]) for engine in bins}
    corpus={"sessions":a.sessions,"messages":a.sessions*3,"modified_sessions":len(edited_ids),"archived_bytes_pre_edit":source_bytes,"generation_seconds":gen_s}
    nd=lambda source:pathlib.Path(source).name
    def search(engine,query,rank="relevance",limit=20,offset=0):
        opts=["--data-dir",dirs[(engine,a.rounds-1)],"--all","--no-auto-index","--no-semantic",
              "search",query,"--ranking",rank,"--limit",limit,"--offset",offset,"--json","--no-group"]
        row=run(engine,opts)
        result=json.loads(row["output"])
        assert "hits" in result and "total_hits" in result
        return result,clean_measure(row)
    def outcome(s,b):
        si=[nd(x["source_path"]) for x in s["hits"]];bi=[nd(x["source_path"]) for x in b["hits"]]
        return dict(total_equal=s["total_hits"]==b["total_hits"],old_total=s["total_hits"],new_total=b["total_hits"],
                    exact_top=si==bi,overlap=len(set(si)&set(bi)),returned=len(si))
    comparisons={"sparse":[],"dense":[]}
    dense=("cloudmark","cloudmark final","coverage cloudmark","runbook cloudmark","cloudmark focusedcore","cloudmark rotating","cloudmark session")
    for workload in ("sparse","dense"):
        for j in range(a.samples):
            q=f"needle{((173*j+7)%a.sessions):06}" if workload=="sparse" else dense[j%len(dense)]
            answers={}
            for engine in ([reference,"blood"] if j%2==0 else ["blood",reference]):
                answers[engine],obs=search(engine,q)
                phases[engine][workload].append(obs)
            comparisons[workload].append(outcome(answers[reference],answers["blood"]))
        print(f"{workload}: ran {a.samples} matched queries per engine",flush=True)
    pagination=[]
    for q,mode,offset in [("cloudmark","newest",0),("cloudmark","newest",100),("cloudmark","oldest",0),
                          ("cloudmark","oldest",100),("editobserved","newest",0),("needle000013","relevance",0)]:
        left,_=search(reference,q,mode,20,offset);right,_=search("blood",q,mode,20,offset)
        result=outcome(left,right)
        assert result["total_equal"] and result["exact_top"],(q,mode,offset,result)
        pagination.append(dict(q=q,sort=mode,offset=offset,**result))

    boundary=None
    if a.check_next_file_is_rejected:
        source(a.sessions)
        trial=subprocess.run([bins["blood"],"sources","--archive-home",fixture],env=env,cwd=work,
              capture_output=True,text=True,timeout=60)
        boundary=dict(sessions=a.sessions+1,exit=trial.returncode,stderr=trial.stderr[-320:],safe_no_write=indexed("blood",dirs[("blood",a.rounds-1)])==counts["blood"])
    if a.compare_native:
        assert all(row["total_equal"] and row["exact_top"] for rows in comparisons.values() for row in rows),comparisons
    assert {x:sha(y) for x,y in bins.items()}==pinned_hash
    out=dict(schema="sess.performance.synthetic.v1",software=inv,
        host=dict(model=subprocess.check_output(["/usr/sbin/sysctl","-n","hw.model"],text=True).strip(),
                  logical_cpus=int(subprocess.check_output(["/usr/sbin/sysctl","-n","hw.logicalcpu"],text=True)),
                  ram_bytes=int(subprocess.check_output(["/usr/sbin/sysctl","-n","hw.memsize"],text=True)),
                  os=subprocess.check_output(["/usr/bin/sw_vers","-productVersion"],text=True).strip(),arch=platform.machine()),
        order="sequential niceness 10 via host build lock, phase order alternated; no model, no ordinary auto-refresh",
        corpus=corpus,sqlite_counts=counts,index_bytes=dict(pre_edit=before,post_edit=after),boundary=boundary,
        measures={e:{p:measured(rows) for p,rows in phases[e].items()} for e in phases},
        raw_phases={e:{p:rows for p,rows in phases[e].items() if p in ("fresh","unchanged","incremental")} for e in phases},
        rank=dict(pagination=pagination,workloads={k:dict(
            tests=len(v),exact_top=sum(x["exact_top"] for x in v),exact_totals=sum(x["total_equal"] for x in v),
            worst_overlap=min(x["overlap"] for x in v),median_overlap=statistics.median(x["overlap"] for x in v),
            mean_total=statistics.mean(x["old_total"] for x in v),records=v) for k,v in comparisons.items()}))
    a.output.write_text(json.dumps(out,indent=2)+"\n")
