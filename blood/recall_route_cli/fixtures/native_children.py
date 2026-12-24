"""Test the normal coordinator using only native local Sess executables."""
import hashlib, json, os, pathlib, subprocess, sys, tempfile

def sha(p):
    return hashlib.sha256(p.read_bytes()).hexdigest()

def main():
    sess,publish,remote,router=(pathlib.Path(a).resolve() for a in sys.argv[1:5])
    assert remote.name in ("sess-remote-serve","sess-remote")
    corpus=pathlib.Path(__file__).resolve().parents[2]/"benchmarks"/"synthetic_corpus.py"
    os.umask(0o077)
    with tempfile.TemporaryDirectory(prefix="sess-native-routing-",dir="/private/tmp" if sys.platform=="darwin" else "/tmp") as d:
        root=pathlib.Path(d)
        home=root/"home";home.mkdir()
        env={"PATH":"/usr/bin:/bin","HOME":str(home),"XDG_CONFIG_HOME":str(home),"LANG":"C.UTF-8"}
        def run(argv, payload=None, ok=True):
            d=subprocess.run(argv,env=env,cwd=root,input=None if payload is None else json.dumps(payload),capture_output=True,text=True,timeout=20)
            assert (d.returncode==0)==ok, (d.returncode,d.stdout,d.stderr)
            return json.loads(d.stdout) if d.stdout.strip() else None
        choices=[]
        for n,h in enumerate(("a","b"),start=1):
            fixture=root/h
            subprocess.run([sys.executable,corpus,fixture,"--count","3","--turns","3"],env=env,capture_output=True,check=True)
            idx=fixture/"blood-data"
            if os.environ.get("SESS_TEST_PACKED_INITIALIZER"):
                run([os.environ["SESS_TEST_PACKED_INITIALIZER"],"init-packed",idx/"sess-blood.sqlite3"])
            run([sess,"--data-dir",idx,"index","--host",h,"--manifest",fixture/"manifest.json"])
            snap=fixture/"published";snap.mkdir(mode=0o700)
            run([publish,"publish","--snapshot-root",snap,"--host",h,"--host-wide","--index",idx/"sess-blood.sqlite3","--ttl-seconds","300"])
            m=snap/"manifest.json"
            choices.append({"route":{"endpoint":h,"slot":n,"host":h,"project":None,"priority":0,"verify":False},"profile":"native",
                "program":str(remote),"program_sha256":sha(remote),
                "binding_file":str(m),"binding_sha256":sha(m),"revision_file":str(m),"revision_sha256":sha(m)})
        cfg=root/"routes.json"
        cfg.write_text(json.dumps({"schema":"sess-recall-routing.v1","endpoints":choices}))
        query={"scope":"all","query":"synthetic","limit":3}
        first=run([router,"--router-config",cfg,"search","--json"],query)
        next_page=run([router,"--router-config",cfg,"search","--json"],dict(query,offset=3))
        hits=first["results"]+next_page["results"]
        assert len(hits)==first["totalHits"]==6 and {h["host"] for h in hits}=={"a","b"}
        assert len({h["conversationId"] for h in hits})==6
        selected=next(r for r in hits if r["host"]=="b")
        found=run([router,"--router-config",cfg,"view","--json"],
            {"scope":"all","corpus":"central","conversationId":selected["conversationId"]})
        assert found["host"]=="b" and found["totalMessages"]==3
        run([publish,"revoke","--snapshot-root",root/"b"/"published"])
        blocked=run([router,"--router-config",cfg,"search","--json"],query,ok=False)
        assert blocked and "results" not in blocked
        still_available=run([router,"--router-config",cfg,"search","--json"],dict(query,host="a"))
        assert still_available["totalHits"]==3
        choices[0]["profile"]="stock"
        cfg.write_text(json.dumps({"schema":"sess-recall-routing.v1","endpoints":choices}))
        run([router,"--router-config",cfg,"search","--json"],query,ok=False)
        print("passed: normal native-only router, 6 hits from native detached stores, exact namespaced view, revoke blocks global but not authorized other host, stock profile rejected")
if __name__=="__main__": main()
