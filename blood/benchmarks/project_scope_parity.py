"""Only disposable repositories, worktrees, and synthetic stock/native indexes."""
import json, os, pathlib, subprocess, sys, tempfile
stock, native = [pathlib.Path(p).resolve(strict=True) for p in sys.argv[1:3]]
with tempfile.TemporaryDirectory(prefix="sess-project-scope-") as t:
    root = pathlib.Path(t).resolve()
    archive = root/"sources"
    src = archive/"home/.codex/sessions/2026/12/22"
    src.mkdir(parents=True)
    (archive/".sess-meta").mkdir()
    (archive/".sess-meta/roots.json").write_text(json.dumps(
        {"schema":"sess-roots.v1","host":"fixture","sender_home":"/synthetic","extra_roots":[]}))
    home = root/"empty-home";home.mkdir()
    stock_dir, native_dir = root/"stock", root/"native"
    stock_dir.mkdir(mode=0o700);native_dir.mkdir(mode=0o700)
    env = {"PATH":os.defpath,"HOME":str(home),"XDG_CONFIG_HOME":str(home/"config"),
           "XDG_DATA_HOME":str(home/"data"),"LANG":"C","TZ":"UTC",
           "GIT_CONFIG_NOSYSTEM":"1","GIT_CONFIG_GLOBAL":"/dev/null"}
    def run(*args,cwd=root, text=True, inp=None):
        out=subprocess.run(args,cwd=cwd,env=env,capture_output=True,text=text,input=inp)
        assert out.returncode==0,(args,out.stdout,out.stderr)
        return out.stdout
    main=root/"project";sibling=root/"linked";elsewhere=root/"project-negative"
    run("git","init","-q",main);run("git","-c","user.name=Synthetic","-c","user.email=test@invalid",
        "commit","--allow-empty","-qm","fixture",cwd=main)
    run("git","worktree","add","-qb","fixture-sibling",sibling,cwd=main)
    elsewhere.mkdir()
    (sibling/"inner").mkdir()
    (main/"outbound").symlink_to(elsewhere,target_is_directory=True)
    (elsewhere/"inbound").symlink_to(main,target_is_directory=True)
    (main/"dangling").symlink_to(root/"missing-external",target_is_directory=True)
    jj_main=root/"jj-main"; jj_secondary=root/"jj-secondary"
    (jj_main/".jj/repo").mkdir(parents=True)
    (jj_secondary/".jj").mkdir(parents=True)
    (jj_secondary/".jj/repo").write_text(str(jj_main/".jj/repo"))
    rows=[("main",main/"not-yet-created/inner"),
          ("linked",sibling/"inner"),("out",elsewhere),("unknown",None),
          ("symlinkout",main/"outbound"),("symlinkin",elsewhere/"inbound"),
          ("dangling",main/"dangling/missing"),("jjmain",jj_main),("jjsecond",jj_secondary)]
    for i,(label,workspace) in enumerate(rows):
        ts=f"2026-12-22T00:00:0{i}Z"
        meta={"id":f"fixture-{label}","timestamp":ts}
        if workspace is not None: meta["cwd"]=str(workspace)
        token={"input_tokens":i+1,"output_tokens":2,"total_tokens":i+3}
        data=[dict(type="session_meta",timestamp=ts,payload=meta),
              dict(type="response_item",timestamp=ts,payload=dict(type="message",role="user",
                   content=[dict(type="input_text",text=f"scopeneedle {label}")])),
              dict(type="event_msg",timestamp=ts,payload=dict(type="token_count",
                   info=dict(total_token_usage=token,last_token_usage=token)))]
        (src/f"rollout-2026-12-22-fixture-{label}.jsonl").write_text("\n".join(map(json.dumps,data))+"\n")
    old=[stock,"--data-dir",stock_dir,"--no-semantic","--no-auto-index"]
    new=[native,"--data-dir",native_dir,"--no-semantic","--no-auto-index"]
    run(*old,"--all","index","--source-home",f"fixture={archive}")
    run(*new,"--all","index","--archive-home",f"fixture={archive}")
    all_labels={label for label,_ in rows}
    checked=0
    for where,scope in [(main,{"main","linked","unknown","symlinkout","dangling"}),
                        (sibling/"inner",{"main","linked","unknown","symlinkout","dangling"}),
                        (jj_secondary,{"jjmain","jjsecond","unknown"}),
                        (elsewhere,all_labels)]:
        for global_ in (False,True):
            flags=["--all"] if global_ else []
            expected=all_labels if global_ else scope
            usage_expected=((expected-{"symlinkout","dangling"})|{"symlinkin"}
                            if "symlinkout" in expected and "symlinkin" not in expected else expected)
            observed=[]
            for cli in (old,new):
                hits=json.loads(run(*cli,*flags,"search","scopeneedle","--json",cwd=where))
                stats=json.loads(run(*cli,*flags,"stats","--json",cwd=where))
                usage=json.loads(run(*cli,*flags,"usage","--json",cwd=where))
                labels={row["title"].removeprefix("scopeneedle ") for row in hits["hits"]}
                t=usage["totals"] if cli is old else usage["totals"][0]
                sums=t["tokens"] if cli is old else t
                counts=(stats.get("total_conversations",stats.get("conversations")),
                        stats.get("total_messages",stats.get("messages")))
                assert labels==expected,(where,global_,cli,labels,expected)
                assert hits["total_hits"]==len(expected),(hits,expected)
                assert all(v==len(expected) for v in counts),counts
                assert t["events"]==len(usage_expected) and sums["input"]==sum(
                    i+1 for i,(label,_) in enumerate(rows) if label in usage_expected),(where,global_,sums)
                if cli is new:
                    ledger=json.loads(run(*cli,*flags,"usage","--events","--limit","100",cwd=where))
                    assert len(ledger["events"])==len(usage_expected),(where,global_,ledger)
                    assert sum(row["input"] for row in ledger["events"])==sums["input"]
                observed.append((labels,counts,sums["input"],sums["output"],sums["total"]))
            assert observed[0]==observed[1],observed
            ui=run(*new,*flags,"ui",cwd=where,inp="/scopeneedle\nq\n")
            assert f"{len(expected)} matching sessions" in ui,(where,global_,ui)
            for label,_ in rows:
                assert (f'"scopeneedle {label}"' in ui)==(label in expected),(label,where,global_,ui)
            checked+=1
    marker=subprocess.run([*new,"search","scopeneedle","--workspace",'__sess_project_scope__["/"]',"--json"],
                          cwd=main,env=env,capture_output=True,text=True)
    assert marker.returncode==2 and "scopeneedle main" not in marker.stdout
    # Legacy can put any filename under worktrees; a reciprocal declaration
    # is required before the native agent includes a sibling.
    forged=main/".git/worktrees/stale";forged.mkdir()
    (forged/"gitdir").write_text(str(elsewhere/".git"))
    scoped=json.loads(run(*new,"search","scopeneedle","--json",cwd=main))
    assert not any(row["title"]=="scopeneedle out" for row in scoped["hits"])
    print(f"stock project scope: {checked}/8 scenarios exactly matched across search, stats, usage and native TUI")
