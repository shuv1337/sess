#!/usr/bin/env python3
"""Compare exact binaries on generated-only Codex corpus; no production env/state."""
import argparse,json,os,re,statistics,subprocess,time
from pathlib import Path
p=argparse.ArgumentParser()
for a in ("rust_binary","blood_binary","fixture","output"):p.add_argument(a,type=Path)
p.add_argument("--index-runs",type=int,default=3)
p.add_argument("--search-runs",type=int,default=31)
o=p.parse_args()
if not 1<=o.index_runs<=50 or not 1<=o.search_runs<=200: raise SystemExit("bounded trial counts")
os.umask(0o077)
root=o.fixture.resolve(strict=True); rust=o.rust_binary.resolve(strict=True); blood=o.blood_binary.resolve(strict=True)
manifest=root/"manifest.json"; archive=root/"archive"
fake=root/"fake-home"
fixture=json.loads(manifest.read_text())
assert fixture["schema"]=="sess.synthetic-manifest.v1"
for item in fixture["entries"]:
    path=Path(item["path"]).resolve(strict=True)
    assert path.is_relative_to(archive.resolve()) and item["provider"]=="codex"
for p in (root,archive,fake): assert p.is_dir() and not p.is_symlink()
env={"PATH":"/usr/bin:/bin:/usr/sbin:/sbin","LANG":"C","HOME":str(fake),
     "CODEX_HOME":str(fake/".codex"),"CLAUDE_CONFIG_DIR":str(fake/".claude"),
     "XDG_DATA_HOME":str(fake/".local/share"),"XDG_CONFIG_HOME":str(fake/".config"),
     "XDG_STATE_HOME":str(fake/".local/state"),"S2CODE_HOME":str(fake/".s2code"),
     "PI_CODING_AGENT_DIR":str(fake/".pi"),"SESS_PI_AGENT_DIRS":str(fake/"pi-extra"),
     "OPENCODE_STORAGE_ROOT":str(fake/"opencode"),"OPENCLAW_HOME":str(fake/"openclaw"),
     "RAYON_NUM_THREADS":"2"}
jobs={}
def call(impl,action,name,data=None,json_out=False):
    args=[str(rust if impl=="rust" else blood)]
    if data is not None:
        args+=["--data-dir",str(data),"--all","--no-semantic","--no-auto-index"]
    args+=list(action)
    t=time.perf_counter_ns()
    r=subprocess.run(["/usr/bin/time","-l",*args], cwd=fake,env=env,capture_output=True,
                     text=True,timeout=180)
    dt=(time.perf_counter_ns()-t)/1e6
    if r.returncode:
        # The source and stderr below are generated fixtures only.
        raise RuntimeError(f"{impl} {name}: exit {r.returncode}: {r.stderr[:500]}")
    m=re.search(r"^\s*(\d+)\s+maximum resident set size",r.stderr,re.M)
    jobs.setdefault((impl,name),[]).append({"wall_ms":dt,"max_rss_bytes":int(m.group(1)) if m else None})
    return json.loads(r.stdout) if json_out else r.stdout
def tree_size(d):
    return sum(p.stat().st_size for p in d.rglob("*") if p.is_file())
trial_root=root/"bench-output"; trial_root.mkdir(mode=0o700)
host="fixture-host"
rust_source=f"{host}={archive}"
query=["search","zebrafish","--host",host,"--json","--limit","20"]
size={}; proof={}
for i in range(o.index_runs):
    for impl in (("rust","blood") if i%2==0 else ("blood","rust")):
        data=trial_root/f"{impl}-{i}"; data.mkdir(mode=0o700)
        args=["index","--full","--source-home",rust_source,"--host",host] if impl=="rust" else ["index","--manifest",str(manifest),"--host",host]
        call(impl,args,"fresh_index",data)
        warm=["index","--host",host] if impl=="rust" else args
        call(impl,warm,"unchanged_index",data)
        size.setdefault(impl,[]).append(tree_size(data))
        result=call(impl,query,"index_verification",data,True)
        keys={Path(v.get("source_path","")).name for v in result["hits"]}
        proof[impl]={"total_hits":result.get("total_hits"),"first_page":sorted(keys),"result_count":len(result["hits"])}
expected=(len(fixture["entries"])+6)//7
assert all(v["total_hits"]==expected and v["result_count"]==min(expected,20) for v in proof.values()),proof
for i in range(o.search_runs):
    for impl in (("rust","blood") if i%2==0 else ("blood","rust")):
        call(impl,["--version"],"startup")
        result=call(impl,query,"search",trial_root/f"{impl}-0",True)
        assert result["total_hits"]==expected
summary={}
for (impl,task),samples in jobs.items():
    summary.setdefault(impl,{})[task]={"n":len(samples),
        "median_wall_ms":statistics.median(s["wall_ms"] for s in samples),
        "median_max_rss_bytes":statistics.median(s["max_rss_bytes"] for s in samples if s["max_rss_bytes"] is not None),
        "samples":samples}
for impl,binary in (("rust",rust),("blood",blood)):
    summary[impl]["binary_bytes"]=binary.stat().st_size
    summary[impl]["index_bytes"]=size[impl]
result={"corpus":{"generated_codex_sessions":len(fixture["entries"]),"expected_keyword_results":expected},
        "scope":"Apple Silicon ARM64; synthetic-only; no user indexes; Rust Tantivy vs native SQLite FTS5, default tie-break order and ranking not treated as equivalent", "proof":proof,"measurements":summary}
out=o.output
out.write_text(json.dumps(result,indent=2)+"\n")
print(json.dumps({k:{m: ({x:y for x,y in v.items() if x!="samples"} if isinstance(v,dict) else v) for m,v in table.items()} for k,table in summary.items()},indent=2))
