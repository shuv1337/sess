"""Read original stock and native event fields on exactly the same invented Pi source."""
import json,os,pathlib,sqlite3,subprocess,sys,tempfile
stock,native=map(lambda p:pathlib.Path(p).resolve(),sys.argv[1:])
def invoke(args,env,wd=None):
    result=subprocess.run(args,env=env,cwd=wd,capture_output=True,text=True,timeout=40)
    assert result.returncode==0,result.stderr[-4000:]
    return result.stdout
with tempfile.TemporaryDirectory() as t:
    root=pathlib.Path(t).resolve()
    old=root/"stock";old.mkdir(mode=0o700)
    new=root/"blood";new.mkdir(mode=0o700)
    empty=root/"fake-home";empty.mkdir(mode=0o700)
    archive=root/"view"
    meta=archive/".sess-meta";meta.mkdir(parents=True)
    (meta/"roots.json").write_text(json.dumps(dict(schema="sess-roots.v1",host="fixture",sender_home="/invented",extra_roots=[])))
    pi=archive/"home/.pi/agent/sessions/--invented--/2026-12-22T00-00-00-000Z_fixture.jsonl";pi.parent.mkdir(parents=True)
    rows=[dict(type="session",id="synthetic-pi-usage",timestamp="2026-12-22T00:00:00Z",cwd="/invented")]
    for i,cost in enumerate([0,0.25,None],1):
        usage=dict(input=3,output=5,cacheRead=2,totalTokens=10)
        if cost is not None: usage["cost"]=dict(total=cost)
        rows.append(dict(type="message",id=f"event-{i}",timestamp=f"2026-12-22T00:00:0{i}Z",
                        message=dict(role="assistant",provider="openai",model="invented-model",content=[dict(type="text",text=f"harmless {i}")],usage=usage)))
    pi.write_text("\n".join(map(json.dumps,rows))+"\n")
    env=dict(PATH="/usr/bin:/bin",LANG="C",HOME=str(empty),RAYON_NUM_THREADS="2")
    invoke([stock,"--data-dir",old,"--all","--no-semantic","--no-auto-index","index","--full","--source-home",f"fixture={archive}","--host","fixture"],env,empty)
    invoke([native,"--data-dir",new,"index","--archive-home",f"fixture={archive}","--host","fixture"],env,empty)
    a=sqlite3.connect((old/"sess.db").as_uri()+"?mode=ro",uri=True)
    fields=("timestamp,provider,model,input_tokens,output_tokens,cache_read_tokens,cache_write_tokens,total_tokens,"
        "api_calls,request_attempts,actual_cost_usd,estimated_cost_usd,cost_status,cost_source,cost_currency")
    expected=a.execute(f"SELECT {fields} FROM usage_events ORDER BY timestamp").fetchall()
    actual=json.loads(invoke([native,"--data-dir",new,"usage","--host","fixture","--events","--limit","10"],env,empty))
    keys=("at_ms","provider","model","input","output","cache_read","cache_write","total",
        "api_calls","request_attempts","actual_usd","source_estimated_usd","cost_status","cost_source","currency")
    got=[tuple(r[k] for k in keys) for r in actual["events"]]
    assert len(expected)==3 and expected==got,(expected,got)
    assert got[0][10] is None and got[0][11]==0 and got[2][10] is None and got[2][11] is None
print("Original stock v7 vs native Pi event ledger: 3/3 rows, exact 15 fields per row; billed ≠ estimates ≠ unknown")
