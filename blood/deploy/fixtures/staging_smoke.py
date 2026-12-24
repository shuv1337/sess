"""Verify real native release tools and staged argv with invented local data."""
import json,os,pathlib,re,shlex,shutil,subprocess,sys,tempfile

def main():
    planner,recent,previous=(pathlib.Path(x).resolve() for x in sys.argv[1:4])
    generator=pathlib.Path(__file__).resolve().parents[2]/"benchmarks"/"synthetic_corpus.py"
    os.umask(0o077)
    with tempfile.TemporaryDirectory(prefix="sess-stage-fixture-",dir="/private/tmp" if sys.platform=="darwin" else "/tmp") as raw:
        root=pathlib.Path(raw)
        fake=root/"fake";fake.mkdir()
        target=root/"deploy"
        archived=root/"archive-index";archived.mkdir()
        local=root/"local-index";local.mkdir()
        source=root/"invented";snap=root/"recall-snap";snap.mkdir()
        env={"PATH":"/usr/bin:/bin","HOME":str(fake),"XDG_CONFIG_HOME":str(fake),"LANG":"C.UTF-8"}
        def run(argv,payload=None,ok=True,extra=None):
            env2=env if extra is None else env|extra
            then=subprocess.run(argv,input=payload,env=env2,cwd=root,capture_output=True,text=True,timeout=25)
            assert (then.returncode==0)==ok, (argv,then.returncode,then.stderr,then.stdout)
            return then.stdout
        run([sys.executable,generator,source,"--count","3","--turns","3"])
        staged=[]
        for i,path in enumerate([recent,previous]):
            candidate=json.loads((path/"native-candidate.json").read_bytes())
            release=target/"releases"/candidate["commit"]
            release.mkdir(parents=True)
            for f in ["sess","sess-archive-receive","sess-remote","sess-snapshot-publish","native-candidate.json"]:
                shutil.copy2(path/f,release/f)
            config=root/f"input-{i}.json"
            plan={"schema":"sess-deployment-plan.v1","deployment":"fixture","profile":"fixture",
                 "platform":candidate["host"]["platform"],"commit":candidate["commit"],"install_root":str(target),
                 "local_index":str(local),"local_source":str(source/"archive"/"home"),"local_host":"test",
                 "archive_index":str(archived),
                 "archive":{"mount":str(root/"deliberately-missing-nfs"),"raw_root":str(root/"deliberately-missing-nfs"/"sess-archive"),
                   "state":str(root/"staged-archive-state"),"nfs_source":"fixture.invalid:/not-a-real-export",
                   "nfs_type":"nfs4","marker":"invented marker","hosts":["test"]},
                 "recall":[{"name":"test","host":"test","project":None,"snapshot_dir":str(snap)}]}
            config.write_text(json.dumps(plan))
            stage=root/f"ready-{i}";stage.mkdir()
            report=json.loads(run([planner,"stage","--plan",config,"--release-dir",release,"--output-dir",stage]))
            verified=json.loads(run([planner,"readiness","--release-dir",release,"--stage-dir",stage]))
            assert report==verified and report["profile"]=="fixture" and report["release_prefix"]==str(release)
            staged.append((release,stage,report))
        ((now,stage,_),(old,previous_stage,_))=staged
        # Staging never installs units or keys. Directly exercise exact generated argv.
        assert not (now/"etc"/"receiver.toml").exists()
        index=re.search(r"^ExecStart=(.*)$",(stage/"sess-native-index.service").read_text(),re.M)
        args=shlex.split(index[1]); assert args[0]==str(now/"sess") and "/bin/sh" not in args
        stat=json.loads(run(args)); assert stat["indexed"]==3
        run([now/"sess-snapshot-publish","publish","--snapshot-root",snap,"--index",local/"sess-blood.sqlite3",
            "--host","test","--host-wide","--ttl-seconds","120"])
        directive=(stage/"recall-test.authorized_keys.example").read_text().splitlines()[1]
        assert directive.startswith('restrict,command="') and directive.endswith(' INSERT_APPROVED_PUBLIC_KEY')
        fixed=shlex.split(directive.split('"')[1]); assert fixed[0]==str(now/"sess-remote")
        req={"schema":"sess-recall-rpc.v1","op":"search","request":{"query":"synthetic","scope":"all","host":"test"}}
        found=json.loads(run(fixed,json.dumps(req),extra={"SSH_CONNECTION":"synthetic","SSH_ORIGINAL_COMMAND":""}))
        assert found["totalHits"]==3
        run(fixed,json.dumps(req),ok=False,extra={"SSH_CONNECTION":"synthetic","SSH_ORIGINAL_COMMAND":"unwanted"})
        rx=(stage/"receive-test.authorized_keys.example").read_text().splitlines()[1]
        rxargs=shlex.split(rx.split('"')[1]); assert rxargs[0]==str(now/"sess-archive-receive") and rxargs[-2:]==["receive","test"]
        assert rxargs[2]==str(now/"etc"/"receiver.toml")
        # Conditionally exercise actual native receiver guard against the
        # staged configuration; the fixture NFS mount intentionally is absent.
        run([rxargs[0],"--config",stage/"receiver.toml","check-nas-guard"],ok=False)
        rollback=json.loads(run([planner,"rollback","--from-release",now,"--from-stage",stage,
           "--to-release",old,"--to-stage",previous_stage]))
        assert rollback["deploy"] is False and rollback["to_release"]==str(old) and "keys" in rollback["untouched"]
        config=root/"input-0.json"
        run([planner,"stage","--plan",config,"--release-dir",now,"--output-dir",stage],ok=False)
        tampered=stage/"sess-native-index.timer"
        tampered.write_text(tampered.read_text()+"# outside change\n")
        run([planner,"readiness","--release-dir",now,"--stage-dir",stage],ok=False)
        oldbinary=old/"sess-remote"
        with oldbinary.open("ab") as patch:patch.write(b"fixture drift")
        run([planner,"readiness","--release-dir",old,"--stage-dir",previous_stage],ok=False)
        print("verified: exact native release paths; staged timer payload; fixed native recall; missing NAS denied; no-clobber; rollback plan and tamper refusal")
if __name__=="__main__": main()
