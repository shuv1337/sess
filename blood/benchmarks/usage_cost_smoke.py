"""Check actual zero, estimate-only, and unknown costs stay distinct."""
import json,pathlib,sqlite3,subprocess,sys,tempfile
exe=pathlib.Path(sys.argv[1]).resolve()
with tempfile.TemporaryDirectory() as t:
    p=pathlib.Path(t).resolve(); db=p/"native";db.mkdir(mode=0o700)
    home=p/"home"; home.mkdir(mode=0o700)
    pi=home/".pi/agent/sessions/fixture/2026-12-22_pi.jsonl";pi.parent.mkdir(parents=True)
    rows=[
        dict(type="session",id="pi",timestamp="2026-12-22T00:00:00Z",provider="openai"),
        dict(type="message",id="request",timestamp="2026-12-22T00:00:01Z",message=dict(role="assistant",model="fake",content="fictional billing",usage=dict(input=5,output=5,totalTokens=10,cost=dict(total=0.25)))),
    ]
    pi.write_text("\n".join(map(json.dumps,rows))+"\n")
    hermes=home/".hermes/state.db";hermes.parent.mkdir()
    with sqlite3.connect(hermes) as h:
        h.executescript("""
        CREATE TABLE sessions(id,started_at,ended_at,input_tokens,output_tokens,actual_cost_usd,estimated_cost_usd,cost_status,cost_source,billing_mode);
        CREATE TABLE messages(id,session_id,role,content,timestamp);
        INSERT INTO sessions VALUES('h',1,2,1,2,0.0,0.125,'reported_actual','invoice-emulator','scenario');
        INSERT INTO sessions VALUES('unknown',3,4,1,1,NULL,NULL,NULL,NULL,NULL);
        INSERT INTO messages VALUES(1,'h','user','zero billed',1.1);
        INSERT INTO messages VALUES(2,'unknown','user','not reported',3.2);
        """)
    def run(*a):
        q=subprocess.run([exe,"--data-dir",db,*a],capture_output=True,text=True)
        assert q.returncode==0,(q.stdout,q.stderr)
        return json.loads(q.stdout)
    assert run("index","--source-home",f"fixture={home}")["indexed"]==3
    got=run("usage","--host","fixture","--json")
    total=got["totals"][0]
    assert total["cost_events"]==1 and total["actual_reported_usd_micros"]==0,total
    assert total["estimate_events"]==2 and total["source_estimated_usd_micros"]==375000,total
    assert {x["key"] for x in got["by_cost_status"]}=={"source_estimated","reported_actual","unknown"},got["by_cost_status"]
    pi_only=run("usage","--agent","pi_agent","--host","fixture","--json")
    assert pi_only["totals"][0]["actual_reported_usd_micros"] is None and pi_only["totals"][0]["source_estimated_usd_micros"]==250000
    events=run("usage","--host","fixture","--events","--limit","10")
    assert events["schema"]=="sess.native-usage-events.v1"
    e=next(row for row in events["events"] if row["agent"]=="pi_agent")
    assert e["actual_usd"] is None and e["source_estimated_usd"]==0.25 and e["request_attempts"]==1
    h=next(row for row in events["events"] if row["cost_status"]=="reported_actual")
    assert h["actual_usd"]==0 and h["source_estimated_usd"]==0.125 and h["cost_source"]=="invoice-emulator"
    with sqlite3.connect((db/"sess-blood.sqlite3").as_uri()+"?mode=ro",uri=True) as v:
        seen=v.execute("SELECT cost_status,actual_usd,estimated_usd,cost_currency FROM usage_facts ORDER BY cost_status").fetchall()
        assert seen==[("reported_actual",0.0,0.125,"USD"),("source_estimated",None,0.25,"USD"),("unknown",None,None,None)],seen
print("Native cost provenance verified: explicit billed zero ≠ source estimate ≠ unknown")
