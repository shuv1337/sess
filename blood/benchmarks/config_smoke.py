"""Only generated provider fixtures. Prove native configuration/refresh boundaries."""
import json,os,pathlib,subprocess,sys,tempfile,hashlib
exe=pathlib.Path(sys.argv[1]).resolve()
with tempfile.TemporaryDirectory() as t:
    p=pathlib.Path(t).resolve()
    db=p/"native";db.mkdir(mode=0o700)
    home=p/"home";home.mkdir(mode=0o700)
    envelope=home/".codex/sessions/rollout-config.jsonl";envelope.parent.mkdir(parents=True)
    def write(text):
        envelope.write_text("\n".join(map(json.dumps,[
            {"type":"session_meta","payload":{"id":"only-invented"}},
            {"type":"response_item","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":text}]}}
        ])))
    def app(*args,okay=True):
        r=subprocess.run([exe,"--data-dir",db,*args],capture_output=True,text=True,env={**os.environ,"HOME":str(p/"empty-home")})
        assert (r.returncode==0)==okay,(args,r.stdout,r.stderr)
        return json.loads(r.stdout) if r.stdout else None
    write("initial fox")
    started=app("config","--source-home",f"test-host={home}","--archive-mode","on","--auto-refresh","on")
    assert started["archive_mode"] and not started["stale_cleanup"] and started["sources"][0]["host"]=="test-host"
    app("config","--default-host","test-host",okay=False)
    app("config","--stale-cleanup","on",okay=False)
    found=app("search","fox","--host","test-host","--json")
    assert found["total_hits"]==1
    found=app("config");assert found["sources"][0]["refreshed_ms"]>0
    write("replacement zebra")
    stale=app("search","zebra","--host","test-host","--no-refresh","--max-age-ms","0","--json")
    assert stale["total_hits"]==0
    fresh=app("search","zebra","--host","test-host","--max-age-ms","0","--json")
    assert fresh["total_hits"]==1
    patterns=p/"redaction.txt";patterns.write_text("fixture_label\tzebra\n")
    changed=app("index","--host","test-host","--redaction-patterns",patterns)
    assert changed["indexed"]==1
    status=app("config");assert not status["auto_refresh"]
    assert app("search","zebra","--host","test-host","--max-age-ms","0","--json")["total_hits"]==0
    write("safe replacement zebra")
    assert app("index","--host","test-host")["indexed"]==1
    removed=app("config","--remove-source-home","test-host")
    assert removed["sources"]==[]
    write("new fish")
    assert app("search","fish","--host","test-host","--max-age-ms","0","--json")["total_hits"]==0
    assert app("search","zebra","--host","test-host","--json")["total_hits"]==1
print("Native source registration, explicit scoped refresh, suppression, reindex and keep-records unregister verified")
