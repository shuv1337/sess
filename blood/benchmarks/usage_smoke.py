"""Native usage report coverage on fabricated usage and safely escaped output."""
import json,pathlib,stat,subprocess,sys,tempfile
exe=pathlib.Path(sys.argv[1]).resolve()
with tempfile.TemporaryDirectory() as t:
    p=pathlib.Path(t).resolve()
    db=p/"native";db.mkdir(mode=0o700)
    fixture=p/"synthetic-rollout.jsonl"
    rows=[
        dict(type="session_meta",payload=dict(id="synthetic",model_provider="openai",cwd="/test")),
        dict(type="turn_context",payload=dict(model="<script>toy</script>")),
        dict(type="response_item",payload=dict(type="message",role="user",content=[dict(type="input_text",text="fictitious usage")])),
        dict(type="event_msg",timestamp="2026-12-22T00:00:00Z",payload=dict(type="token_count",info=dict(
             last_token_usage=dict(input_tokens=13,cached_input_tokens=8,output_tokens=3,total_tokens=16)))),
    ]
    fixture.write_text("\n".join(map(json.dumps,rows)))
    manifest=p/"manifest.json"
    manifest.write_text(json.dumps(dict(schema="sess.synthetic-manifest.v1",entries=[dict(provider="codex",path=str(fixture))])))
    def app(*args,okay=True):
        r=subprocess.run([exe,"--data-dir",db,*args],capture_output=True,text=True)
        assert (r.returncode==0)==okay,(args,r.stdout,r.stderr)
        return json.loads(r.stdout) if r.stdout else None
    assert app("index","--manifest",manifest,"--host","fixture")["indexed"]==1
    f=app("usage","--host","fixture","--host","none","--agent","codex","--workspace","/test","--provider","openai","--bucket","week","--top","1","--json")
    assert f["schema"]=="sess.native-usage-report.v1" and f["totals"][0]["total"]==16
    assert f["totals"][0]["actual_reported_usd_micros"] is None and f["totals"][0]["logical_sessions"]==1
    assert f["trend"][0]["key"]=="2026-12-21",f
    assert app("usage","--host","wrong","--json")["totals"][0]["events"]==0
    target=p/"summary.html"
    assert app("usage","--host","fixture","--html",target)["wrote_html"]
    body=target.read_text()
    assert "<script>toy</script>" not in body and "&lt;script&gt;toy&lt;/script&gt;" in body and "Unknown" in body
    assert stat.S_IMODE(target.stat().st_mode)==0o600
    app("usage","--host","fixture","--html",target,okay=False)
    assert target.read_text()==body
print("Native usage multi-filter, weekly report, unknown cost, escaped private HTML and no overwrite verified")
