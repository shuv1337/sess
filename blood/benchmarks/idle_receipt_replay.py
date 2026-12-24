"""Synthetic ordinary receipt idle-poll parity and I/O-oriented wall timing.

Both binaries see the same materialized fixture and receipt log, never a
real home or receiver. This is not a timer, disk-I/O or production benchmark.
"""
import argparse
import hashlib
import json
import os
import pathlib
import random
import sqlite3
import statistics
import subprocess
import tempfile
import time

p = argparse.ArgumentParser()
p.add_argument("baseline", type=pathlib.Path)
p.add_argument("candidate", type=pathlib.Path)
p.add_argument("--count", type=int, default=8000)
p.add_argument("--pairs", type=int, default=13)
a = p.parse_args()
assert 2 <= a.count <= 16000 and 3 <= a.pairs <= 51
baseline, candidate = (x.resolve(strict=True) for x in (a.baseline, a.candidate))
def sha(p):
    return hashlib.sha256(p.read_bytes()).hexdigest()

with tempfile.TemporaryDirectory(prefix="sess-idle-receipts-") as d:
    root = pathlib.Path(d).resolve()
    archive = root / "archive"
    logs = archive / "home/.codex/sessions/2026/12/24"
    extra = archive / "ext/declared"
    meta = archive / ".sess-meta/roots.json"
    for directory in (logs, extra, meta.parent):
        directory.mkdir(parents=True)
    metadata = dict(schema="sess-roots.v1", host="fixture", sender_home="/synthetic",
                    extra_roots=[dict(id="declared", agent="codex", sender_path="/synthetic/other",
                                      view_rel="ext/declared", origin=None)])
    meta.write_text(json.dumps(metadata))
    def source(i, body=None):
        f = logs / f"rollout-invented-{i:06d}.jsonl"
        data = [dict(type="session_meta",payload=dict(id=f"invented-{i}")),
                dict(type="response_item",payload=dict(type="message",role="user",
                    content=[dict(type="input_text",text=body or f"synthetic corpus {i}")]))]
        f.write_text("".join(json.dumps(v)+"\n" for v in data))
        return f
    for i in range(a.count):
        source(i)
    first, second = logs/"rollout-invented-000000.jsonl",logs/"rollout-invented-000001.jsonl"
    def receipt(file, seq):
        return (json.dumps(dict(schema="sess-receipt.v1",host="fixture",
            logical_path=str(file.relative_to(archive)),physical_path="/unused/sender",
            sha256=sha(file),size_bytes=file.stat().st_size,seq=seq))+"\n").encode()
    rec = root/"frozen-prefix.jsonl"
    row1, row2 = receipt(first,1), receipt(second,2)
    rec.write_bytes(row1)
    homes = root/"isolated-home"
    homes.mkdir(mode=0o700)
    env = dict(PATH="/usr/bin:/bin",HOME=str(homes),XDG_DATA_HOME=str(homes/"data"),
               XDG_CONFIG_HOME=str(homes/"config"),XDG_CACHE_HOME=str(homes/"cache"),LANG="C")
    stage = {baseline:root/"baseline",candidate:root/"candidate"}
    for dest in stage.values():
        dest.mkdir(mode=0o700)
    def call(exe, okay=True):
        cmd=[exe,"--data-dir",stage[exe],"index","--archive-home",
             f"fixture={archive}","--host","fixture","--paths-from",rec]
        # macOS smoke uses OS-enforced deny-network; other hosts can run this
        # synthetic fixture inside their independently chosen network sandbox.
        if pathlib.Path("/usr/bin/sandbox-exec").is_file():
            cmd=["/usr/bin/sandbox-exec","-p","(version 1) (allow default) (deny network*)",*cmd]
        t=time.perf_counter_ns()
        r=subprocess.run(cmd,cwd=root,env=env,capture_output=True,text=True,timeout=30)
        ms=(time.perf_counter_ns()-t)/1e6
        assert (r.returncode==0)==okay,(exe.name,r.returncode,r.stderr[-500:])
        return (json.loads(r.stdout) if okay else None),ms
    result=[]
    for exe in stage:
        v,_=call(exe)
        assert v["indexed"]==1 and v["end_offset"]==len(row1)
    dbs={exe:dest/"sess-blood.sqlite3" for exe,dest in stage.items()}
    hashes={exe:sha(db) for exe,db in dbs.items()}
    def idle(phase, okay):
        for exe in stage:
            v,_=call(exe,okay)
            if okay:
                assert v=={"receipts":0,"indexed":0},(phase,v)
            assert sha(dbs[exe])==hashes[exe],phase
        result.append(dict(case=phase,success=okay,dbs_unchanged=True))
    idle("unchanged-prefix",True)
    rec.write_bytes(row1+row2[:20])
    idle("partial-tail",True)
    rec.write_bytes(row1.replace(b"unused",b"forged")+row2[:20])
    idle("rewritten-prefix",False)
    rec.write_bytes(row1)
    meta.write_text(json.dumps({**metadata,"host":"wrong-host"}))
    idle("wrong-metadata-host",False)
    meta.write_text(json.dumps({**metadata,"extra_roots":metadata["extra_roots"]*2}))
    idle("duplicate-declared-root",False)
    meta.write_text(json.dumps(metadata))
    for directory,phase in ((archive/"home","home-no-follow"),(extra,"extra-no-follow"),(archive,"archive-no-follow")):
        real=directory.with_name(directory.name+"-retired")
        directory.rename(real)
        directory.symlink_to(real,target_is_directory=True)
        try: idle(phase,False)
        finally:
            directory.unlink();real.rename(directory)
    real=extra.with_name("declared-retired");extra.rename(real)
    try: idle("missing-declared-root",False)
    finally: real.rename(extra)
    times={baseline:[],candidate:[]}
    # Warmed filesystem/process launches; paired alternation limits drift.
    for i in range(a.pairs):
        for exe in ([baseline,candidate] if i%2==0 else [candidate,baseline]):
            v,ms=call(exe)
            assert v=={"receipts":0,"indexed":0}
            assert sha(dbs[exe])==hashes[exe]
            times[exe].append(ms)
    rec.write_bytes(row1+row2)
    old=second.read_bytes()
    second.write_bytes(old.replace(b"synthetic",b"corrupted"))
    idle("new-receipt-wrong-digest",False)
    second.write_bytes(old)
    for exe in stage:
        v,_=call(exe);assert v["indexed"]==1 and v["start_offset"]==len(row1)
        with sqlite3.connect(dbs[exe].as_uri()+"?mode=ro",uri=True) as c:
            assert c.execute("SELECT count(*) FROM conversations").fetchone()==(2,)
            assert c.execute("SELECT count(*) FROM migration_source_receipts").fetchone()==(2,)
            assert c.execute("SELECT byte_offset,last_seq FROM receipt_cursors").fetchone()==(len(row1+row2),2)
    result.append(dict(case="new-valid-receipt",success=True,exact_count=2))
    print(json.dumps(dict(source_files=a.count,pairs=a.pairs,baseline_sha256=sha(baseline),
        candidate_sha256=sha(candidate),baseline_ms=times[baseline],candidate_ms=times[candidate],
        baseline_p50_ms=statistics.median(times[baseline]),candidate_p50_ms=statistics.median(times[candidate]),
        cases=result),indent=2))
