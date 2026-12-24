"""Explicit scratch build capture; no global install, service start or user data."""
import argparse, hashlib, json, os, pathlib, platform, shutil, subprocess, tempfile, time
p=argparse.ArgumentParser()
p.add_argument("--blood",required=True,type=pathlib.Path)
p.add_argument("--output",required=True,type=pathlib.Path)
p.add_argument("--bundle",action="store_true",help="Create a metadata-normalized tar of candidate binaries/docs, never third-party model or system dylibs")
p.add_argument("--allow-package-fetch",action="store_true",help="Permit only committed package.lock dependency acquisition")
o=p.parse_args()
root=pathlib.Path(__file__).resolve().parents[1]
repo=root.parent
compiler=o.blood.resolve(strict=True); dest=o.output
assert dest.is_absolute() and not dest.exists() and not dest.is_symlink(),"choose fresh absolute output"
assert dest.parent.resolve(strict=True)==dest.parent,"choose a canonical output parent"
assert compiler.is_file() and os.access(compiler,os.X_OK)
for s in (root/"workspace.blood",root/"package.lock"):
    assert s.is_file() and not s.is_symlink(),s
os.umask(0o077)
dest.mkdir(mode=0o700)
def output(args,**kw):
    return subprocess.check_output(list(map(str,args)),text=True,**kw).strip()
def sha(path):
    h=hashlib.sha256()
    with open(path,'rb') as f:
        for b in iter(lambda:f.read(1024*1024),b''): h.update(b)
    return h.hexdigest()
version=output([compiler,"--version"])
assert version.startswith("blood 0.0.19 "),version
commit=output(["git","rev-parse","HEAD"],cwd=repo)
repo_dirty=bool(output(["git","status","--porcelain","--","blood"],cwd=repo))
assert not repo_dirty,"commit source before stamping a candidate"
packages=[compiler,"pkg","fetch"]
if not o.allow_package_fetch: packages+=["--offline"]
lock_before=sha(root/"package.lock")
subprocess.run(packages,cwd=root,check=True)
assert sha(root/"package.lock")==lock_before,"dependency lock changed during fetch"
platform_id=platform.system()+"-"+platform.machine()
host_info={"platform":platform_id}
if platform.system()=="Darwin":
    host_info["system_release"]=output(["sw_vers","-productVersion"])
    host_info["build"]=output(["sw_vers","-buildVersion"])
else: host_info["system_release"]=platform.release()
entries={
  "sess": "sess.cli.main","sess-ui":"sess.ui.main","sess-recall":"sess.recall_cli.main",
  "sess-remote":"sess.remote_cli.main","sess-archive-receive":"sess.archive_cli.main",
  "sess-snapshot-publish":"sess.snapshot_publish.main","sess-minilm":"sess.minilm_cli.main",
  "sess-lexical":"sess.tantivy_cli.main","sess-recall-route":"sess.recall_route_cli.main","sess-deploy-plan":"sess.deploy.main",
}
logs={}
timings={}
for name,entry in entries.items():
    path=dest/name
    start=time.monotonic_ns()
    r=subprocess.run([compiler,"build",entry,"--release","-o",path],cwd=root,capture_output=True,text=True)
    elapsed=(time.monotonic_ns()-start)/1e6
    log=r.stdout+r.stderr
    (dest/f"{name}.build.log").write_text(log)
    if r.returncode!=0: raise RuntimeError(f"failed native build {entry}: {log[-1200:]}")
    exe=path if path.exists() else dest/f"{name}.exe"
    assert exe.is_file() and not exe.is_symlink(),exe
    dep=[]
    if platform.system()=="Darwin": dep=output(["otool","-L",exe]).splitlines()[1:]
    elif platform.system()=="Linux": dep=output(["readelf","-d",exe]).splitlines()
    timings[name]=elapsed
    logs[name]={"entry":entry,"file":exe.name,"bytes":exe.stat().st_size,"sha256":sha(exe),
                "deps":[x.strip() for x in dep],"warnings":[x for x in log.splitlines() if "warning:" in x.lower()]}
assert sha(root/"package.lock")==lock_before and output(["git","rev-parse","HEAD"],cwd=repo)==commit
assert not output(["git","status","--porcelain","--","blood"],cwd=repo),"source changed during build"
(dest/"build-timings.json").write_text(json.dumps(timings,indent=2)+"\n")
record={"schema":"sess.native-reproducible-candidate.v1","commit":commit,"blood":version,
        "blood_sha256":sha(compiler),"workspace_sha256":sha(root/"workspace.blood"),
        "package_lock_sha256":sha(root/"package.lock"),"host":host_info,"binaries":logs,
        "limitations":"Build receipts for this host, not third-party dependency redistribution, installation, or production migration."}
(dest/"native-candidate.json").write_text(json.dumps(record,indent=2)+"\n")
for name in ("README.md","PARITY.md","MIGRATION.md"):
    shutil.copyfile(root/name,dest/name)
if o.bundle:
    import gzip,tarfile
    names=sorted({d["file"] for d in logs.values()}|{"native-candidate.json","README.md","PARITY.md","MIGRATION.md"})
    with open(dest/"sess-native-candidate.tar.gz","wb") as fp,gzip.GzipFile(fileobj=fp,mode='wb',filename='',mtime=0) as gz,tarfile.open(mode='w',fileobj=gz) as tar:
        for name in names:
            source=dest/name
            info=tar.gettarinfo(source,arcname=name)
            info.uid=info.gid=0; info.uname=info.gname=""; info.mtime=0
            info.mode=0o755 if name in {d["file"] for d in logs.values()} else 0o644
            with open(source,"rb") as stream:tar.addfile(info,stream)
print(json.dumps({"host":platform_id,"commit":commit,"artifacts":len(logs),"output":str(dest)}))
