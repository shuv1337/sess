#!/usr/bin/env python3
"""Create invented Codex rollouts in a fresh private fixture. No production reads."""
import argparse,json,os
from pathlib import Path
p=argparse.ArgumentParser()
p.add_argument("destination",type=Path)
p.add_argument("--count",type=int,default=2000)
p.add_argument("--turns",type=int,default=8)
args=p.parse_args()
if not 1<=args.count<=100000 or not 2<=args.turns<=1000: raise SystemExit("bounded fixture size")
os.umask(0o077)
root=args.destination.resolve()
root.mkdir(mode=0o700)
sessions=root/"archive"/"home"/".codex"/"sessions"/"2026"/"01"/"01"
sessions.mkdir(parents=True,mode=0o700)
for name in ["blood-data","rust-data","fake-home"]:
    (root/name).mkdir(mode=0o700)
entries=[]
stamp="2026-01-01T00:00:00Z"
for i in range(args.count):
    id=f"sess-fixture-{i:07}"
    path=sessions/f"rollout-{id}.jsonl"
    words=["zebrafish" if i%7==0 else "porpoise", "rangefixture" if i%13==0 else "synth", "oakledge" if i%21==0 else "paint"]
    events=[{"type":"session_meta","timestamp":stamp,"payload":{"id":id,"cwd":f"/fixture/project{i%9}","timestamp":stamp}}]
    for j in range(args.turns):
        role="user" if j%2==0 else "assistant"
        turn=f"Example synthetic turn {j} at fixture {i}. "+(" ".join(words) if j==0 else "A harmless invented observation for comparison.")
        events.append({"type":"response_item","timestamp":stamp,"payload":{"type":"message","role":role,
                       "content":[{"type":"input_text" if role=="user" else "output_text","text":turn}]}})
    path.write_text("".join(json.dumps(e,separators=(",",":"))+"\n" for e in events))
    entries.append({"provider":"codex","path":str(path)})
(root/"manifest.json").write_text(json.dumps({"schema":"sess.synthetic-manifest.v1","entries":entries},separators=(",",":")))
print(json.dumps({"sessions":args.count,"messages":args.count*args.turns,"path":str(root)}))
