"""Invented provider path matrix; compare production inventory vs anchored direct classification."""
import hashlib,json,os,pathlib,select,subprocess,sys,tempfile,time
probe=pathlib.Path(sys.argv[1]).resolve(strict=True)
with tempfile.TemporaryDirectory(prefix="sess-classifier-matrix-") as tmp:
    root=pathlib.Path(tmp).resolve(); home=root/"fake-home";home.mkdir(mode=0o700)
    archive=root/"archive";meta=archive/".sess-meta/roots.json";meta.parent.mkdir(parents=True)
    routes={}; negatives={}; aliases={}
    extras=[]
    for name in ["codex","claude_code","cursor","pi_agent","factory","oh_my_pi","prime_agent","shuvlr","opencode","hermes","antigravity","s2code"]:
        extras.append(dict(id=name,agent=name,sender_path="/invented",view_rel=f"ext/{name}",origin=None))
        (archive/"ext"/name).mkdir(parents=True)
    meta.write_text(json.dumps(dict(schema="sess-roots.v1",host="fixture",sender_home="/invented",extra_roots=extras)))
    def write(path,p=None,kind="file"):
        f=archive/path; f.parent.mkdir(parents=True,exist_ok=True)
        f.write_bytes(("invented fixture "+path+"\n").encode())
        if p: routes[path]=(p,kind)
        else: negatives[path]="not inventory"
        return f
    for base in [".codex/sessions",".codex/archived_sessions"]:
        write(f"home/{base}/Year/Month/rollout-a.jsonl","codex")
        write(f"home/{base}/rollout-b.jsonl.zst","codex")
        write(f"home/{base}/"+"/".join(["d"]*7)+"/rollout-edge.jsonl","codex")
        write(f"home/{base}/"+"/".join(["d"]*8)+"/rollout-over.jsonl")
        for branch in [".hidden","mcps","node_modules","compaction"]:write(f"home/{base}/{branch}/rollout-x.jsonl")
        write(f"home/{base}/not-rollout.jsonl")
        write(f"home/{base}/.rollout-hidden.jsonl")
    write("home/.claude/projects/project/a.jsonl","claude_code")
    write("home/.claude/projects/a.jsonl")
    for base,provider in [(".pi/agent","pi_agent"),(".shuvpi/agent","pi_agent"),(".shuvhelm/pi-agent","pi_agent"),
        (".shuvhelm/mate","pi_agent"),(".factory","factory"),(".omp/agent","oh_my_pi"),(".prime/agent","prime_agent"),(".shuvlr","shuvlr")]:
        write(f"home/{base}/sessions/a.jsonl",provider)
        write(f"home/{base}/agents/a/sessions/b.jsonl",provider)
        write(f"home/{base}/other/a.jsonl")
    for base in [".gemini/antigravity",".gemini/antigravity-cli",".gemini/antigravity-ide"]:
        write(f"home/{base}/brain/a/.system_generated/logs/transcript.jsonl","antigravity")
        write(f"home/{base}/conversation_summaries.db","antigravity","sqlite")
        write(f"home/{base}/brain/a/logs/transcript.jsonl")
    for base in [".s2code/userdata/transcripts",".s2code/transcripts",".t3/userdata/transcripts",".shuv2code-new/userdata/transcripts"]:
        write(f"home/{base}/a.jsonl.zst","s2code")
        write(f"home/{base}/a.jsonl")
        write(f"home/{base}/sub/a.jsonl.zst")
    write("home/.t3wrong/userdata/transcripts/a.jsonl.zst")
    write("home/.cursor/projects/p/agent-transcripts/c.jsonl","cursor","cursor-compound")
    write("home/.cursor/projects/p/agent-transcripts/c/compaction/segment_1.md","cursor","companion")
    write("home/.cursor/chats/p/c/meta.json","cursor","companion")
    write("home/.cursor/chats/p/c/store.db","cursor","archive-only")
    for base,file in [(".local/share/opencode","opencode.db"),(".local/share/shuvcode","shuvcode.db")]:
        write(f"home/{base}/{file}","opencode","sqlite")
        write(f"home/{base}/storage/session/shared/s.json","opencode","opencode-legacy")
        write(f"home/{base}/storage/message/s/m.json","opencode","companion")
    write("home/.hermes/state.db","hermes","sqlite")
    for ex in extras:
        name=ex["id"]
        if name=="codex":write("ext/codex/rollout-ext.jsonl",name)
        elif name=="s2code":write("ext/s2code/ext.jsonl.zst",name)
        elif name=="opencode":write("ext/opencode/opencode.db",name,"sqlite")
        elif name=="hermes":write("ext/hermes/state.db",name,"sqlite")
        elif name=="antigravity":write("ext/antigravity/brain/a/.system_generated/logs/transcript.jsonl",name)
        else:write(f"ext/{name}/arbitrary/nested/name.jsonl",name)
        write(f"ext/{name}/.hidden/not-a-source.jsonl")
    write("ext/undeclared/rollout-ext.jsonl")
    good=archive/"home/.codex/sessions/Year/Month/rollout-a.jsonl"
    symlink=good.parent/"rollout-symlink.jsonl";symlink.symlink_to(good)
    d=good.parent/"rollout-directory.jsonl";d.mkdir()
    missing=good.parent/"rollout-missing.jsonl"
    for f in [symlink,d,missing]:aliases[str(f.relative_to(archive))]="lexical-only, not regular read"
    for f in [good.parent.parent/"month"/good.name,good.parent/"rollout-A.jsonl"]:
        if f.exists() and f not in [good]:aliases[str(f.relative_to(archive))]="case alias"
    for path in ["home//.codex/sessions/rollout-a.jsonl","home/.codex/sessions/../rollout-a.jsonl","../home/.codex/sessions/rollout-a.jsonl"]:
        negatives[path]="invalid lexical"
    env=dict(PATH="/usr/bin:/bin",HOME=str(home),XDG_DATA_HOME=str(home/"data"),LANG="C")
    args=[probe,archive,"fixture",*routes,*negatives,*aliases]
    if pathlib.Path("/usr/bin/sandbox-exec").exists():args=["/usr/bin/sandbox-exec","-p","(version 1) (allow default) (deny network*)",*args]
    start=time.perf_counter_ns();r=subprocess.run(args,cwd=root,env=env,capture_output=True,text=True,timeout=30)
    assert r.returncode==0,(r.returncode,r.stderr)
    raw=json.loads(r.stdout); elapsed=(time.perf_counter_ns()-start)/1e6
    inv={x["relative"]:(x["provider"],x["kind"]) for x in raw["inventory"]}
    assert inv==routes,(set(inv)-set(routes),set(routes)-set(inv),{k:(inv[k],routes[k]) for k in inv.keys()&routes.keys() if inv[k]!=routes[k]})
    direct={x["path"]:x for x in raw["direct"]}
    assert set(direct)==set(routes)|set(negatives)|set(aliases)
    for key,(provider,kind) in routes.items():
        row=direct[key]
        assert row["provider"]==(provider if kind=="file" else None),(key,row)
        expected=hashlib.sha256((archive/key).read_bytes()).hexdigest() if kind=="file" else None
        assert row["sha256"]==row["cached_sha256"]==expected,(key,row)
    for key in negatives:
        assert direct[key]["provider"] is None and direct[key]["sha256"] is None and direct[key]["cached_sha256"] is None,(key,direct[key])
    discrepancies=[]
    for key,reason in aliases.items():
        row=direct[key]
        if row["sha256"] is not None or row["cached_sha256"] is not None:discrepancies.append(dict(reason=reason,**row))
        else:assert row["provider"]=="codex",(key,row)
    invalid_args=[*args[:len(args)-len(routes)-len(negatives)-len(aliases)],"--invalidate",str(good.relative_to(archive))]
    r=subprocess.run(invalid_args,cwd=root,env=env,capture_output=True,text=True,timeout=30)
    assert r.returncode==0,(r.returncode,r.stderr)
    invalid=json.loads(r.stdout);assert invalid==dict(cache_invalidated=True,before_sha256=hashlib.sha256(good.read_bytes()).hexdigest()),invalid
    invalid_args[-2]="--invalidate-after"
    r=subprocess.run(invalid_args,cwd=root,env=env,capture_output=True,text=True,timeout=30)
    assert r.returncode==0,(r.returncode,r.stderr)
    late=json.loads(r.stdout);assert late==invalid,late
    invalid_args[-2]="--root-replacement"
    # Only the generated temporary archive is renamed, after the native
    # fixture reports it has validated and is holding its original descriptor.
    process=subprocess.Popen(invalid_args,cwd=root,env=env,stdin=subprocess.PIPE,stdout=subprocess.PIPE,stderr=subprocess.PIPE)
    retired=archive.with_name("held-archive")
    renamed=False
    try:
        assert select.select([process.stdout],[],[],10)[0],"probe ready timeout"
        assert process.stdout.readline()==b"ready\n","probe ready marker"
        archive.rename(retired);renamed=True;archive.mkdir()
        output,error=process.communicate(input=b"x",timeout=10)
        assert process.returncode==0,(process.returncode,error[-500:])
        replacement=json.loads(output)
        assert replacement==dict(root_replacement_refused=True,held_sha256=hashlib.sha256((retired/good.relative_to(archive)).read_bytes()).hexdigest()),replacement
    finally:
        if process.poll() is None:
            process.kill();process.communicate()
        if renamed:
            if archive.exists():archive.rmdir()
            retired.rename(archive)
    print(json.dumps(dict(cache_invalidation=invalid,late_cache_invalidation=late,root_replacement=replacement,path_count=len(direct),inventory_count=len(inv),independent_count=sum(k=="file" for _,k in inv.values()),elapsed_ms=elapsed,probe_sha256=hashlib.sha256(probe.read_bytes()).hexdigest(),discrepancies=discrepancies,**raw),indent=2))

    assert not discrepancies,discrepancies
