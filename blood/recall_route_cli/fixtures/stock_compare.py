"""Disposable stock-coordinator protocol proof. No daemon, network, or prod data."""
import hashlib
import json
import os
import pathlib
import subprocess
import sys
import tempfile

def sha(p):
    return hashlib.sha256(p.read_bytes()).hexdigest()

def main():
    sess, recall, router = [pathlib.Path(a).resolve() for a in sys.argv[1:4]]
    assert recall.name == "sess-recall"
    corpus = pathlib.Path(__file__).resolve().parents[2] / "benchmarks" / "synthetic_corpus.py"
    os.umask(0o077)
    root_prefix = "/private/tmp" if sys.platform == "darwin" else "/tmp"
    with tempfile.TemporaryDirectory(prefix="sess-route-fixture-",dir=root_prefix) as name:
        root=pathlib.Path(name)
        empty = root / "home"
        empty.mkdir()
        env={"PATH":"/usr/bin:/bin","HOME":str(empty),"XDG_CONFIG_HOME":str(empty),"LANG":"C.UTF-8"}
        def command(argv, req=None, **conf):
            return subprocess.run(argv, cwd=root, env=env, input=None if req is None else json.dumps(req),capture_output=True,text=True, timeout=20, **conf)
        endpoints = []
        configs = {}
        recall_hash = sha(recall)
        for host,count in [("a",22),("b",3)]:
            source=root/host
            subprocess.run([sys.executable,corpus,source,"--count",str(count),"--turns","3"],env=env,capture_output=True,check=True)
            state=source/"rust-data"
            command([sess,"--data-dir",state,"--no-semantic","index","--full","--source-home",f"{host}={source/'archive'}","--host",host],check=True)
            command([sess,"--data-dir",state,"--no-semantic","redact","--migrate"],check=True)
            config=root/f"{host}.toml"
            config.write_text(f'backend = "central"\n[central]\ntransport = "direct"\ndata_dir = "{state}"\n')
            mark=root/f"{host}.revision"
            mark.write_text(f"sealed detached fixture {host}\n")
            configs[host] = config
            endpoints.append({"route":{"endpoint":host,"slot":len(endpoints)+1,"host":host,"project":None,"priority":0,"verify":False},"profile":"stock","program":str(recall),"program_sha256":recall_hash,
              "binding_file":str(config),"binding_sha256":sha(config),"revision_file":str(mark),"revision_sha256":sha(mark)})
        representative=root/"one.json"; sharded=root/"many.json"
        def write(path,endpoints):
            path.write_text(json.dumps({"schema":"sess-recall-routing.v1","endpoints":endpoints}))
        write(representative,endpoints[:1]); write(sharded,[endpoints[1],endpoints[0]])
        def direct(host,op,payload):
            response=command([recall,"--serve-stdin","--config",configs[host]],
               {"schema":"sess-recall-rpc.v1","op":op,"request":payload},check=True)
            return json.loads(response.stdout)
        def run(cfg,op,payload,success=True):
            result=command([router,"--router-config",cfg,op,"--json"],payload)
            assert (result.returncode==0) is success, (result.returncode,result.stderr,result.stdout)
            return json.loads(result.stdout)
        view={"scope":"all","corpus":"central","conversationId":"central:2","limit":2}
        search={"scope":"all","query":"synthetic","host":"a","limit":2,"offset":1}
        expected=direct("a","search",search); observed=run(representative,"search",search)
        assert expected.pop("queryTimeMs")>=0 and observed.pop("queryTimeMs")>=0
        assert expected==observed, (expected,observed)
        assert direct("a","view",view)==run(representative,"view",view)
        # Compute expected global page directly from actual ordered stock
        # pages, with distinct namespaces because stock IDs are source-local.
        rows=[]
        for slot, host in [(1,"a"),(2,"b")]:
            for offset in (0,20):
                data=direct(host,"search",{"scope":"all","host":host,"query":"synthetic","limit":20,"offset":offset})
                for n,row in enumerate(data["results"],offset):
                    row=dict(row)
                    rid=int(row["conversationId"].split(":")[1])
                    row["conversationId"]=f"central:{rid*1024+slot}"
                    rows.append((n,-row["startedAt"],slot,rid,row))
        desired=[t[-1] for t in sorted(rows)]
        assert len(desired)==25 and len({r["conversationId"] for r in desired})==25
        first=run(sharded,"search",{"scope":"all","query":"synthetic","limit":20})
        second=run(sharded,"search",{"scope":"all","query":"synthetic","limit":20,"offset":20})
        assert first["totalHits"]==second["totalHits"]==25
        assert first["results"]+second["results"]==desired
        retrieved=run(sharded,"view",{"scope":"all","corpus":"central","conversationId":"central:1026","limit":2})
        seek=direct("b","view",{"scope":"all","corpus":"central","conversationId":"central:1","limit":2})
        seek["conversationId"]="central:1026"
        assert retrieved==seek
        (root/"b.revision").write_text("simulated grant/corpus rotation\n")
        denied=run(sharded,"search",{"scope":"all","query":"synthetic"},success=False)
        assert "results" not in denied
        print("passed: stock exact single backend search+view; 25 exact routed hits across 2 stock indexes, 2 pages; routed view; changed revision denies output")
if __name__ == "__main__":
    main()
