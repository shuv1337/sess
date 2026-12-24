"""Verify alias refusal after an accepted receipt in ordinary, direct and frozen modes."""
import hashlib,json,pathlib,sqlite3,subprocess,sys,tempfile
exe=pathlib.Path(sys.argv[1]).resolve(strict=True)
with tempfile.TemporaryDirectory(prefix="sess-alias-actual-") as t:
    p=pathlib.Path(t).resolve();arch=p/"archive";d=arch/"home/.codex/sessions/Year/Month";d.mkdir(parents=True)
    meta=arch/".sess-meta";meta.mkdir();(meta/"roots.json").write_text(json.dumps(dict(schema="sess-roots.v1",host="fixture",sender_home="/unused",extra_roots=[])))
    def file(name):
        f=d/f"rollout-{name}.jsonl"
        f.write_text(json.dumps(dict(type="session_meta",payload=dict(id=name)))+"\n"+
            json.dumps(dict(type="response_item",payload=dict(type="message",role="user",content=[dict(type="input_text",text="invented alias")])) )+"\n")
        return f
    first,second=file("one"),file("two")
    log=p/"receipts.jsonl";h=p/"fake";h.mkdir(mode=0o700);results=[]
    def row(f,seq,alias=None):
        return (json.dumps(dict(schema="sess-receipt.v1",host="fixture",logical_path=alias or str(f.relative_to(arch)),
            sha256=hashlib.sha256(f.read_bytes()).hexdigest(),size_bytes=f.stat().st_size,seq=seq))+"\n").encode()
    alias_paths=[str(second.relative_to(arch)).replace("/Month/","/month/"),str(second.relative_to(arch)).replace("rollout-two","rollout-TWO")]
    for alias in alias_paths:
        for mode in ["ordinary","direct","frozen"]:
            db=p/f"{len(results)}-{mode}";db.mkdir(mode=0o700)
            cmd=[exe,"--data-dir",db,"index","--archive-home",f"fixture={arch}","--host","fixture","--paths-from",log]
            if mode=="direct":cmd+=["--receipt-independent-only"]
            if mode=="frozen":cmd+=["--receipt-page-size","1"]
            if pathlib.Path("/usr/bin/sandbox-exec").is_file():cmd=["/usr/bin/sandbox-exec","-p","(version 1) (allow default) (deny network*)",*cmd]
            def invoke():
                return subprocess.run(cmd,cwd=p,env=dict(PATH="/usr/bin:/bin",HOME=str(h),XDG_DATA_HOME=str(h/"data")),capture_output=True,text=True,timeout=30)
            head=row(first,1);tail=row(second,2,alias)
            log.write_bytes(head+tail if mode=="frozen" else head)
            first_result=invoke();assert first_result.returncode==0,(mode,first_result.stderr)
            assert json.loads(first_result.stdout)["indexed"]==1
            if mode!="frozen":log.write_bytes(head+tail)
            dbfile=db/"sess-blood.sqlite3";before=dbfile.read_bytes()
            result=invoke();assert result.returncode!=0,(mode,alias,result.stdout)
            assert dbfile.read_bytes()==before
            with sqlite3.connect(dbfile.as_uri()+"?mode=ro",uri=True) as c:
                assert c.execute("SELECT count(*) FROM conversations").fetchone()==(1,)
                assert c.execute("SELECT byte_offset,last_seq FROM receipt_cursors").fetchone()==(len(head),1)
            results.append(dict(mode=mode,alias=alias,rejected=True,existing_db_unchanged=True))
    print(json.dumps(dict(cases=results),indent=2))
