"""Fresh synthetic Rust Tantivy vs Blood lexical differential; no actual home."""
import datetime as dt
import json
import os
import pathlib
import random
import statistics
import subprocess
import sys
import tempfile
import time
import uuid

stock, importer, rank = map(lambda p: pathlib.Path(p).resolve(), sys.argv[1:4])
with tempfile.TemporaryDirectory(prefix="sess-lexical-parity-") as directory:
    root = pathlib.Path(directory).resolve()
    arc, raw, native, fake = [root / n for n in ("archive", "stock", "native", "fake")]
    for p in (arc, raw, native, fake):
        p.mkdir(mode=0o700)
    env = dict(os.environ, HOME=str(fake), XDG_CONFIG_HOME=str(fake/"config"),
               XDG_DATA_HOME=str(fake/"data"), XDG_CACHE_HOME=str(fake/"cache"))
    for key in list(env):
        if key.startswith(("SESS_", "CODEX_", "CLAUDE_", "HERMES_", "OPENCODE_", "PI_", "S2CODE_")):
            del env[key]

    def run(exe, *args, status=0):
        t = time.perf_counter_ns()
        p = subprocess.run([exe,*map(str,args)],env=env,cwd=root,capture_output=True,text=True,check=False)
        elapsed = (time.perf_counter_ns()-t)/1e6
        assert p.returncode==status, (args,p.returncode,p.stdout,p.stderr)
        return p.stdout,elapsed

    dt0=dt.datetime.now(dt.timezone.utc).replace(hour=1,minute=0,second=0,microsecond=0)
    roll=arc/"home/.codex/sessions/2026/12/22"
    roll.mkdir(parents=True)
    label = "fixture=" + str(arc)
    meta = arc/".sess-meta/roots.json"
    meta.parent.mkdir()
    meta.write_text(json.dumps(dict(schema="sess-roots.v1",host="fixture",sender_home="/synthetic",extra_roots=[])))

    def add(i,title,content,days,hour):
        identity=str(uuid.uuid5(uuid.NAMESPACE_DNS,f"lexical-parity-{i}"))
        started=(dt0-dt.timedelta(days=days)+dt.timedelta(hours=hour)).isoformat()
        rows = [dict(type="session_meta",timestamp=started,payload=dict(id=identity,cwd="/synthetic",timestamp=started))]
        for role,text in (("user",title),("assistant",content)):
            rows.append(dict(type="response_item",timestamp=started,
                 payload=dict(type="message",role=role,content=[dict(type="input_text" if role=="user" else "output_text",text=text)])))
        (roll/f"rollout-{i:05}-{identity}.jsonl").write_text("".join(map(lambda row:json.dumps(row)+"\n",rows)))

    r=random.Random(3917)
    add(0,"fish alpha title","zebra alpha alpha"+" noodle"*64,11,1)
    add(1,"different short","alpha alpha alpha alpha",31,2)
    add(2,"Fish beta title","café ÄRGER 東京",90,1)
    add(3,"hello friend","prefix t-join then t used elsewhere join",21,1)
    add(4,"underscore example","prefix t"+("a"*40)+" join",31,1)
    add(5,"cafe alpha","prefix t "+("a"*40)+" join",41,1)
    add(6,"fixture sample","phrase FooBAR contains t-join t:join, other fish",60,1)
    add(7,"punctuation cola","alpha:rare word",61,2)
    add(8,"Long document ","body "+"z"*39+" "+"q"*40,6,2)
    add(9,"repeat rare rare","rare "+"alpha "*2,12,2)
    n_docs=next((int(x) for x in sys.argv[4:] if x.isdigit()),250)
    for i in range(10,n_docs):
        title="Noise "+" ".join(r.choices(["alpine","haddock","triage","fable","kraken"],k=(i%4)+1)) + f" {i}"
        words=" ".join(r.choices(["quasar","golf","durian","haddock","sill","kinesis"],k=(i%43)+1))
        add(i,title,words,1+(i%365),i%12)

    _, stock_build=run(stock,"--data-dir",raw,"--no-semantic","index","--source-home",label)
    if "--packed-profile" in sys.argv:
        packed=run(rank,"init-packed",native/"sess-blood.sqlite3")[0]
        assert json.loads(packed)["schema_version"]==4
        denied=subprocess.run([rank,"init-packed",native/"sess-blood.sqlite3"],capture_output=True)
        assert denied.returncode==2
    _, native_import=run(importer,"--data-dir",native,"index","--archive-home",label)
    store=native/"sess-blood.sqlite3"
    def default(query,mode,off,lim):
        out,elapsed=run(importer,"--data-dir",native,"--all","--no-semantic","search",query,
                         "--ranking",mode,"--offset",off,"--limit",lim,"--json")
        return json.loads(out),elapsed
    def s(query,mode,off=0,lim=20):
        out,elapsed=run(stock,"--data-dir",raw,"--no-semantic","--no-auto-index","-g","search",query,
                        "--ranking",mode,"--offset",off,"--limit",lim,"--json","--no-group")
        return json.loads(out),elapsed
    def n(query,mode,off=0,lim=20):
        out,elapsed=run(rank,"search",store,mode,query,off,lim)
        return json.loads(out),elapsed
    def identity(hit):
        return pathlib.Path(hit["source_path"]).name
    def h(out):
        return [identity(v) for v in out["hits"]]
    cases=[
        ("alpha","relevance",0,9),("alpha","balanced",0,9),("alpha","recent",0,9),
        ("alpha","newest",0,9),("alpha","oldest",0,9),("alpha","relevance",1,2),
        ("alpha fish","relevance",0,9),("alpha alpha","relevance",0,9),
        ("t_join","relevance",0,9),("T_JOIN","relevance",0,9),
        ("café","relevance",0,9),("cafe","relevance",0,9),("東京","relevance",0,9),
        ("Fish","relevance",0,9),("fish::pond","relevance",0,9),("z"*39,"relevance",0,9),("q"*40,"relevance",0,9),
        ("alpha\u00a0fish","relevance",0,9),
    ]
    outcomes=[];times={"rust":[],"blood":[],"blood_default":[]};mismatch=[]
    for terms,mode,off,lim in cases:
        old,a=s(terms,mode,off,lim);new,b=n(terms,mode,off,lim)
        regular,c=default(terms,mode,off,lim)
        times["rust"].append(a);times["blood"].append(b);times["blood_default"].append(c)
        oh,nh=h(old),h(new)
        field=next((k for k in ["total_hits","total"] if k in old),None)
        assert field,(old,new)
        errors=[] if old[field]==new["total_hits"] and oh==nh else [oh,nh]
        deltas=[abs(p["score"]-q["score"]) for p,q in zip(old["hits"],new["hits"]) if identity(p)==identity(q) and "score" in p]
        if regular["total_hits"]!=new["total_hits"] or h(regular)!=nh:
            errors.append(h(regular))
        if errors: mismatch.append((terms,mode,old[field],new["total_hits"],errors))
        outcomes.append(dict(query=terms,mode=mode,expected=old[field],actual=new["total_hits"],same_ranks=not errors,max_score_delta=max(deltas,default=None)))
    warmed={"rust":[],"blood":[]}
    for _ in range(11):
        warmed["rust"].append(s("haddock quasar","relevance",0,20)[1])
        warmed["blood"].append(n("haddock quasar","relevance",0,20)[1])
    built,native_build=run(rank,"build",store)
    assert json.loads(built)["lexical_documents"]==n_docs
    print(json.dumps(dict(rows=n_docs,stock_build_ms=stock_build,blood_import_with_rank_ms=native_import,
        blood_rank_build_ms=native_build,stock_index_bytes=sum(x.stat().st_size for x in raw.rglob("*") if x.is_file()),
        blood_index_bytes=store.stat().st_size,case_median_ms={k:statistics.median(v) for k,v in times.items()},
        warm_dense_median_ms={k:statistics.median(v) for k,v in warmed.items()},outcomes=outcomes,mismatch=mismatch),ensure_ascii=False,indent=2))
    assert not mismatch,mismatch
