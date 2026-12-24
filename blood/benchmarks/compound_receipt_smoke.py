"""Native replay vs pinned stock CLI, only fake homes/transcripts and log."""
import hashlib, json, os, pathlib, sqlite3, subprocess, sys, tempfile

native, stock=map(lambda p:pathlib.Path(p).resolve(),sys.argv[1:3])
with tempfile.TemporaryDirectory(prefix="sess-compound-receipts-") as directory:
    root=pathlib.Path(directory).resolve()
    arc,old,new,home=[root/n for n in ("archive","stock","blood","unused-home")]
    for q in (arc,old,new,home): q.mkdir(mode=0o700)
    m=arc/".sess-meta/roots.json";m.parent.mkdir()
    m.write_text(json.dumps(dict(schema="sess-roots.v1",host="test-fixture",sender_home="/synthetic",extra_roots=[])))
    env=dict(os.environ,HOME=str(home),XDG_DATA_HOME=str(home/"data"),XDG_CONFIG_HOME=str(home/"config"),XDG_CACHE_HOME=str(home/"cache"))
    for k in list(env):
        if k.startswith(("SESS_","OPENCODE_","CURSOR_","CODEX_","CLAUDE_","S2CODE_")): del env[k]
    view=f"test-fixture={arc}"
    oldlog,newlog=root/"stock.log",root/"native.log"
    native_args=["--data-dir",new,"index","--archive-home",view,"--host","test-fixture","--paths-from",newlog]
    stock_args=["--data-dir",old,"--no-semantic","index","--source-home",view,"--host","test-fixture","--paths-from",oldlog]
    def call(what,args,expected=0):
        r=subprocess.run([what,*map(str,args)],env=env,cwd=root,text=True,capture_output=True)
        assert r.returncode==expected,(args,r.returncode,r.stdout,r.stderr)
        return r.stdout

    ts=1766361600
    def write(rel,text):
        path=arc/rel;path.parent.mkdir(parents=True,exist_ok=True)
        path.write_text(text)
        os.utime(path,(ts,ts))
        return path
    def js(rel,obj): return write(rel,json.dumps(obj)+"\n")
    def msg(text): return dict(role="user",message=dict(content=[dict(type="text",text=text)]))
    cwd="home/.cursor/projects/example/agent-transcripts/agent-main"
    primary=js(cwd+"/agent-main.jsonl",msg("operator wants the full receipt"))
    child=js(cwd+"/subagents/child-one.jsonl",msg("child asks a related question"))
    summary=write(cwd+"/compaction/segment_1.md","previous stable history")
    meta=js("home/.cursor/chats/hxyz/main/meta.json",dict(cwd="/example/first",createdAtMs=ts*1000,updatedAtMs=ts*1000))
    pfx="home/.local/share/opencode/storage"
    sess=js(pfx+"/session/p/session-1.json",dict(id="oc-sessions",projectID="p",title="joint receipts",directory="/example/legacy"))
    note=js(pfx+"/message/oc-sessions/handler.json",dict(id="actual-message",sessionID="oc-sessions",role="user",time={"created":ts*1000}))
    part=js(pfx+"/part/actual-message/arbitrary.json",dict(id="actual-part",messageID="actual-message",type="text",text="legacy body"))
    all_sources=[primary,child,summary,meta,sess,note,part]
    def rd(p,seq,owner="test-fixture",digest=None):
        return json.dumps(dict(schema="sess-receipt.v1",host=owner,logical_path=str(p.relative_to(arc)),
            physical_path="/ignored/attacker-controlled",size_bytes=p.stat().st_size,
            sha256=digest or hashlib.sha256(p.read_bytes()).hexdigest(),seq=seq))+"\n"
    def store(p,rows): p.write_text("".join(rows))
    def db_state(db):
        with sqlite3.connect(db.as_uri()+"?mode=ro",uri=True) as c:
            return (c.execute("SELECT byte_offset,last_seq FROM receipt_cursors").fetchone(),
                    c.execute("SELECT host,agent,source,workspace FROM conversations ORDER BY agent,source").fetchall(),
                    c.execute("SELECT path,sha256 FROM migration_source_receipts ORDER BY conversation,path").fetchall(),
                    c.execute("SELECT role,content FROM messages ORDER BY conversation,seq").fetchall())
    def compare():
        def r(p,legacy):
            with sqlite3.connect(p.as_uri()+"?mode=ro",uri=True) as c:
                source="external_id" if legacy else "source"
                fk="conversation_id" if legacy else "conversation"
                ix="idx" if legacy else "seq"
                receipts="conversation_source_digests" if legacy else "migration_source_receipts"
                path="logical_path" if legacy else "path"
                result={}
                for i,a,s,title,work in c.execute(f"SELECT id,agent,{source},title,workspace FROM conversations"):
                    data=c.execute(f"SELECT role,content,coalesce(timestamp,0) FROM messages WHERE {fk}=? ORDER BY {ix}",(i,)).fetchall()
                    proof=c.execute(f"SELECT {path},sha256 FROM {receipts} WHERE {fk}=? ORDER BY {path}",(i,)).fetchall()
                    result[(a,s)]=(title,work,data,proof)
                return result
        left=r(old/"sess.db",True);right=r(new/"sess-blood.sqlite3",False)
        assert left==right,(left,right)
    first=[rd(p,i+1) for i,p in enumerate(all_sources)]
    store(newlog,first[:1]);call(native,native_args,expected=1)
    with sqlite3.connect(new/"sess-blood.sqlite3") as c:
        assert not c.execute("SELECT count(*) FROM conversations").fetchone()[0]
        assert not c.execute("SELECT count(*) FROM sqlite_schema WHERE name='receipt_cursors'").fetchone()[0]
    store(oldlog,first);store(newlog,first)
    n=json.loads(call(native,native_args))
    assert n["indexed"]==3 and n["routed"]==len(first),n
    call(stock,stock_args)
    compare()
    db=new/"sess-blood.sqlite3"
    before=db_state(db)
    assert json.loads(call(native,native_args))["receipts"]==0

    # Shared Cursor metadata alone updates both parent and child; exact
    # prior pins cover all unchanged dependent files. Then try a forged
    # OpenCode part digest in the same Cursor batch and prove zero drift.
    js(str(meta.relative_to(arc)),dict(cwd="/example/second",createdAtMs=ts*1000,updatedAtMs=ts*1000))
    js(str(part.relative_to(arc)),dict(id="actual-part",messageID="actual-message",type="text",text="legacy updated"))
    pending=[rd(meta,8),rd(part,9)]
    store(newlog,first+[pending[0],rd(part,9,digest="0"*64)])
    call(native,native_args,expected=1)
    assert db_state(db)==before
    # A real receipt for one file cannot launder an unreceipted companion.
    write(str(summary.relative_to(arc)),"must not be ingested without its receipt")
    store(newlog,first+pending)
    call(native,native_args,expected=1)
    assert db_state(db)==before
    write(str(summary.relative_to(arc)),"previous stable history")
    store(newlog,first+pending+['{"incomplete":'])
    out=json.loads(call(native,native_args))
    assert out["indexed"]==3 and out["end_offset"]==sum(map(len,first+pending)),out
    store(oldlog,first+pending)
    call(stock,stock_args)
    compare()
    snapshot=db_state(db)

    target=write("home/outside-family.txt","not index inventory")
    store(newlog,first+pending+[rd(target,10)])
    call(native,native_args,expected=1);assert db_state(db)==snapshot
    store(newlog,first+pending+[rd(meta,10,owner="wrong")])
    call(native,native_args,expected=1);assert db_state(db)==snapshot
    meta.unlink();meta.symlink_to(target)
    store(newlog,first+pending+[rd(meta,10)])
    call(native,native_args,expected=1);assert db_state(db)==snapshot
    print("Stock/native exact compound receipt bootstrap and incremental replay; frozen companion/host/symlink limits and atomic rollback verified")
