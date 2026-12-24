"""Exact stock-v7 Rust versus Blood over synthetic detached provider layouts."""
import json
import os
import pathlib
import sqlite3
import subprocess
import sys
import tempfile

stock, native = map(lambda p: pathlib.Path(p).resolve(), sys.argv[1:3])
with tempfile.TemporaryDirectory(prefix="sess-paired-layouts-") as tmp:
    root = pathlib.Path(tmp).resolve()
    view, stock_data, native_data, dummy = [root/n for n in ("view","stock","native","fake")]
    for p in (view,stock_data,native_data,dummy): p.mkdir(mode=0o700)
    home = view/"home"; home.mkdir()
    env = dict(os.environ,HOME=str(dummy),XDG_DATA_HOME=str(dummy/"data"),
               XDG_CONFIG_HOME=str(dummy/"cfg"),XDG_CACHE_HOME=str(dummy/"cache"))
    for k in list(env):
        if k.startswith(("SESS_","CODEX_","CLAUDE_","OPENCODE_","CURSOR_","S2CODE_","HERMES_","PI_")):
            del env[k]
    def run(exe,*a,status=0):
        r=subprocess.run([exe,*map(str,a)],env=env,cwd=root,text=True,capture_output=True,check=False)
        assert r.returncode==status,(a,r.stdout,r.stderr)
        return r.stdout
    timestamp=1766361600
    def write(relative,data):
        p=home/relative
        p.parent.mkdir(parents=True,exist_ok=True)
        p.write_text(data if isinstance(data,str) else json.dumps(data))
        os.utime(p,(timestamp,timestamp))
        return p
    manifest=view/".sess-meta/roots.json";manifest.parent.mkdir()
    manifest.write_text(json.dumps(dict(schema="sess-roots.v1",host="fixture",sender_home="/synthetic",extra_roots=[])))
    def content(role,blocks):
        return json.dumps(dict(role=role,message=dict(content=blocks)))
    def line(text): return [dict(type="text",text=text)]
    pfx=".cursor/projects/synthetic-example/agent-transcripts/agent-demo"
    transcript=write(pfx+"/agent-demo.jsonl", "\n".join([
        content("user",line("<user_request>cursor request</user_request>")),
        content("assistant",[dict(type="tool_use",name="inspect",input={"z":2,"a":{"value":1}})]+line("cursor response")),
    ])+"\n")
    write(pfx+"/subagents/sub-one.jsonl",content("user",line("child summary")))
    c1=write(pfx+"/compaction/segment_001.md","short first retained summary\n")
    write(pfx+"/compaction/segment_002.md","short second retained summary\n")
    write(pfx+"/compaction/segment_003.md","")
    write(pfx+"/compaction/INDEX.md","non-eligible marker")
    chat=write(".cursor/chats/synthetic-workspace/demo/meta.json",dict(createdAtMs=1766361590000,
        updatedAtMs=1766361610000,cwd="/synthetic/workspace"))
    write(".cursor/chats/synthetic-workspace/demo/store.db","retention-only never parse")
    write(".cursor/projects/other/mcps/exclude.jsonl",content("user",line("must not index")))
    base=".local/share/opencode/storage"
    ses="legacy_sample"
    st=1766361500000
    write(base+"/session/shared/"+ses+".json",dict(id=ses,projectID="shared",directory="/synthetic/open",title="Legacy experimental session",time={"created":st-5,"updated":st+999}))
    write(base+"/message/"+ses+"/m_user.json",dict(id="m_user",sessionID=ses,role="user",time={"created":st}))
    write(base+"/message/"+ses+"/m_bot.json",dict(id="m_bot",sessionID=ses,role="assistant",time={"created":st+5},
        providerID="fiction",modelID="unpriced-demo",tokens={"input":13,"output":2,"reasoning":1,"cache":{"read":3,"write":1}},cost=0.01))
    write(base+"/part/m_user/part20.json",dict(id="p2",messageID="m_user",type="text",text="user second "+chr(0xD800)+" "+chr(0x1F9EA)+" literal "+chr(92)+"uD800"))
    write(base+"/part/m_user/part10.json",dict(id="p1",messageID="m_user",type="text",text="user first"))
    write(base+"/part/m_bot/part20.json",dict(id="a2",messageID="m_bot",type="tool",name="inspect"))
    write(base+"/part/m_bot/part10.json",dict(id="a1",messageID="m_bot",type="subtask",prompt="nested"))
    write(base+"/part/m_bot/part99.json",dict(id="a3",messageID="m_bot",type="step-start"))
    addr=f"fixture={view}"
    run(stock,"--data-dir",stock_data,"--no-semantic","index","--source-home",addr)
    native_route=["--data-dir",native_data,"index","--archive-home",addr]
    out=json.loads(run(native,*native_route))
    assert out["indexed"]==3 and not out["rejected"],out
    again=json.loads(run(native,*native_route))
    assert again["unchanged"]==3 and not again["indexed"],again
    def introspect(db,old):
        c=sqlite3.connect(db.as_uri()+"?mode=ro",uri=True)
        a="external_id" if old else "source"
        path="source_path" if old else "path"
        when="started_at,ended_at" if old else "started,ended"
        lineage="parent_external_id,logical_session_id" if old else "l.parent,l.logical"
        join="" if old else "LEFT JOIN source_lineage l ON l.conversation=c.id"
        rows={}
        for row in c.execute(f"SELECT c.id,agent,{a},title,workspace,{when},{lineage},{path} FROM conversations c {join} ORDER BY agent,{a}"):
            key=row[1:3]
            cb="conversation_id" if old else "conversation"
            ordinal="idx" if old else "seq"
            costs="cache_read_tokens,cache_write_tokens,reasoning_tokens,total_tokens,actual_cost_usd" if old else "cache_read,cache_write,reasoning,total,(cast(cost_micros as real)/1000000)"
            msgs=c.execute(f"SELECT role,content,coalesce(timestamp,0) FROM messages WHERE {cb}=? ORDER BY {ordinal}",(row[0],)).fetchall()
            if old:
                usage=c.execute(f"SELECT provider,model,input_tokens,output_tokens,{costs},estimated_cost_usd,cost_source FROM usage_events WHERE {cb}=?",(row[0],)).fetchall()
            elif c.execute("SELECT 1 FROM sqlite_schema WHERE name='usage_facts'").fetchone():
                usage=c.execute(f"SELECT provider,model,input_tokens,output_tokens,{costs},f.estimated_usd,f.cost_source FROM usage_events u LEFT JOIN usage_facts f ON f.conversation=u.conversation AND f.event=u.event WHERE u.conversation=?",(row[0],)).fetchall()
            else:
                usage=c.execute(f"SELECT provider,model,input_tokens,output_tokens,{costs},NULL,NULL FROM usage_events u WHERE u.conversation=?",(row[0],)).fetchall()
            receipt_table="conversation_source_digests" if old else "migration_source_receipts"
            receipt_key="logical_path" if old else "path"
            receipts=c.execute(f"SELECT {receipt_key},sha256 FROM {receipt_table} WHERE {cb}=? ORDER BY {receipt_key}",(row[0],)).fetchall()
            rows[key]=(row[3:],msgs,usage,receipts)
        c.close()
        return rows
    lhs=introspect(stock_data/"sess.db",True)
    rhs=introspect(native_data/"sess-blood.sqlite3",False)
    assert lhs.keys()==rhs.keys(),(lhs.keys(),rhs.keys())
    for k in lhs:
        assert lhs[k]==rhs[k],(k,lhs[k],rhs[k])
    print("stock-oracle: three exact merged sessions, complete companion digests and legacy tool/usage/estimated-cost parity")
    def freeze(src,dst):
        with sqlite3.connect(src.as_uri()+"?mode=ro",uri=True) as source, sqlite3.connect(dst) as target:
            source.backup(target);target.execute("PRAGMA journal_mode=DELETE")
        del source,target
        dst.chmod(0o400)
    old_detached,new_detached=root/"old-detached.db",root/"new-detached.db"
    freeze(stock_data/"sess.db",old_detached);freeze(native_data/"sess-blood.sqlite3",new_detached)
    report=json.loads(run(native,"verify-migration",old_detached,new_detached,"--archive-home",addr,status=1))
    assert report["matched"]==3 and report["composite_sources_verified"]==3 and report["unverified_source"]==0,report
    # Mutating a companion alone must invalidate only dependent rows.
    c1.write_text("compaction edit\n");os.utime(c1,(timestamp,timestamp))
    changed=json.loads(run(native,*native_route))
    assert changed["indexed"]==1 and changed["unchanged"]==2,changed
    old=chat.read_text(); chat.write_text(old.replace("/synthetic/workspace","/synthetic/renamed"));os.utime(chat,(timestamp,timestamp))
    changed=json.loads(run(native,*native_route))
    assert changed["indexed"]==2 and changed["unchanged"]==1,changed
    (c1.parent/"segment_bad.md").symlink_to(dummy/"outside")
    bad=json.loads(run(native,*native_route,status=1))
    assert bad["rejected"]==1,bad
    (c1.parent/"segment_bad.md").unlink()
    p=write(base+"/part/m_bot/part_bad.json",dict(id="b",messageID="alien",type="text",text="must not index"))
    bad=json.loads(run(native,*native_route,status=1))
    assert bad["rejected"]==1,bad
    p.unlink()
    assert json.loads(run(native,*native_route))["unchanged"]==3
    old_cursor=transcript.read_text()
    transcript.write_text(old_cursor+content("user",line("refuse "+chr(0xD800)))+"\n")
    bad=json.loads(run(native,*native_route,status=1))
    assert bad["rejected"]==1 and bad["indexed"]==0,bad
    transcript.write_text(old_cursor)
    os.utime(transcript,(timestamp,timestamp))
    # Stock orphan recovery explicitly opted in against an isolated home;
    # user HOME remains untouched. The archived Rust route cannot hash an
    # orphan directory itself, so use its local fake-home scan as oracle.
    orphan_home=dummy/".local/share/opencode/storage"
    orphan_scope=orphan_home/"message"/"orphan_synthetic"
    orphan_scope.mkdir(parents=True)
    (orphan_scope/"m.json").write_text(json.dumps(dict(id="orphan_msg",sessionID="orphan_synthetic",role="user",time={"created":st})))
    orphan_parts=orphan_home/"part"/"orphan_msg"
    orphan_parts.mkdir(parents=True)
    (orphan_parts/"p.json").write_text(json.dumps(dict(id="orphan_part",messageID="orphan_msg",type="text",text="opt in only")))
    od,nd=root/"stock-orphan",root/"blood-orphan"
    od.mkdir(mode=0o700);nd.mkdir(mode=0o700)
    scoped=["--data-dir",nd,"index","--source-home",f"fixture={dummy}"]
    assert json.loads(run(native,*scoped))["indexed"]==0
    assert json.loads(run(native,*scoped,"--recover-opencode-orphans"))["indexed"]==1
    env["SESS_OPENCODE_RECOVER_ORPHANS"]="1"
    (orphan_home/"session").mkdir()
    env["OPENCODE_STORAGE_ROOT"]=str(orphan_home)
    run(stock,"--data-dir",od,"--no-semantic","index")
    del env["SESS_OPENCODE_RECOVER_ORPHANS"],env["OPENCODE_STORAGE_ROOT"]
    def orphan(db,old):
        with sqlite3.connect(db.as_uri()+"?mode=ro",uri=True) as c:
            source="external_id" if old else "source"
            conv=c.execute(f"SELECT {source},title,workspace FROM conversations").fetchall()
            msg=c.execute("SELECT role,content,timestamp FROM messages").fetchall()
        return conv,msg
    assert orphan(od/"sess.db",True)==orphan(nd/"sess-blood.sqlite3",False),(orphan(od/"sess.db",True),orphan(nd/"sess-blood.sqlite3",False))

    # Independent mixed JSON/SQLite archive: native only merges when the
    # model/usage-aware stock identity is fully represented by both sides.
    mix=root/"mix"; mix.mkdir()
    mx=mix/"home";mx.mkdir()
    mix_meta=mix/".sess-meta/roots.json";mix_meta.parent.mkdir()
    mix_meta.write_text(manifest.read_text())
    sql=mx/".local/share/opencode/opencode.db"
    tree=sql.parent/"storage"
    def mfile(rel,v):
        p=tree/rel;p.parent.mkdir(parents=True,exist_ok=True)
        p.write_text(json.dumps(v))
        return p
    mixed="mixed_session"
    mfile(f"session/project/{mixed}.json",dict(id=mixed,projectID="project",directory="/scratch/plain",title="legacy title",time={"created":st,"updated":st+10}))
    mfile(f"message/{mixed}/json-shared.json",dict(id="json-shared",sessionID=mixed,role="user",time={"created":st}))
    mfile("part/json-shared/p.json",dict(id="part_shared",messageID="json-shared",type="text",text="shared text"))
    mfile(f"message/{mixed}/json-other.json",dict(id="json-other",sessionID=mixed,role="assistant",time={"created":st+10}))
    bp=mfile("part/json-other/p.json",dict(id="part_other",messageID="json-other",type="text",text="legacy-only"))
    with sqlite3.connect(sql) as c:
        c.executescript("""CREATE TABLE session(id,directory,title,time_created,time_updated);
          CREATE TABLE message(id,session_id,time_created,data);
          CREATE TABLE part(id,message_id,time_created,data);""")
        c.execute("INSERT INTO session VALUES(?,?,?,?,?)",(mixed,"/scratch","database title wins",st,st+20))
        c.executemany("INSERT INTO message VALUES(?,?,?,?)",[
          ("sql-shared",mixed,st,'{"role":"user"}'),("sql-unique",mixed,st+20,'{"role":"assistant"}')])
        c.executemany("INSERT INTO part VALUES(?,?,?,?)",[
          ("part1","sql-shared",st,'{"type":"text","text":"shared text"}'),("part2","sql-unique",st+20,'{"type":"text","text":"database-only"}')])
    del c
    md1,md2=root/"mixed-stock",root/"mixed-blood"
    md1.mkdir(mode=0o700);md2.mkdir(mode=0o700)
    scope=f"fixture={mix}"
    run(stock,"--data-dir",md1,"--no-semantic","index","--source-home",scope)
    mr=["--data-dir",md2,"index","--archive-home",scope]
    outcome=json.loads(run(native,*mr))
    assert outcome["indexed"]==1 and outcome["rejected"]==0,outcome
    aa=introspect(md1/"sess.db",True)
    bb=introspect(md2/"sess-blood.sqlite3",False)
    k=("opencode",mixed)
    assert aa[k][:3]==bb[k][:3],(aa[k],bb[k])
    assert [r for r in bb[k][3] if not r[0].endswith(".db")]==aa[k][3]
    assert len(bb[k][3])==len(aa[k][3])+1
    assert json.loads(run(native,*mr))["unchanged"]==1
    # A newly attributed SQLite event cannot silently overwrite a prior
    # mixed representation; the old complete projection stays put.
    with sqlite3.connect(sql) as c:
        c.execute("UPDATE message SET data='{\"role\":\"assistant\",\"modelID\":\"ambiguous\"}' WHERE id='sql-unique'")
    del c
    result=json.loads(run(native,*mr,status=1))
    assert result["rejected"]==1 and result["indexed"]==0,result
    assert introspect(md2/"sess-blood.sqlite3",False)[k]==bb[k]
    print("mixed store: stock-identical plain union, exact receipts, and atomic refusal of ambiguous attribution")
    # Receipt-driven mixed OpenCode union: the detached SQLite snapshot
    # must itself be positively receipted, even when unchanged this batch.
    with sqlite3.connect(sql) as c:
        c.execute("UPDATE message SET data='{\"role\":\"assistant\"}' WHERE id='sql-unique'")
    del c
    md3,md4=root/"mixed-replay-stock",root/"mixed-replay-blood"
    md3.mkdir(mode=0o700);md4.mkdir(mode=0o700)
    a_log,b_log=root/"mixed-stock.log",root/"mixed-blood.log"
    ar=["--data-dir",md3,"--no-semantic","index","--source-home",scope,"--host","fixture","--paths-from",a_log]
    br=["--data-dir",md4,"index","--archive-home",scope,"--host","fixture","--paths-from",b_log]
    from hashlib import sha256
    def rec(src,seq):
        raw=src.read_bytes()
        return json.dumps(dict(schema="sess-receipt.v1",host="fixture",logical_path=str(src.relative_to(mix)),
              size_bytes=len(raw),sha256=sha256(raw).hexdigest(),seq=seq))+"\n"
    snapshot="".join(rec(p,n) for n,p in enumerate(sorted(x for x in sql.parent.rglob("*") if x.is_file()),1))
    a_log.write_text(snapshot);b_log.write_text(snapshot)
    run(stock,*ar)
    assert json.loads(run(native,*br))["indexed"]==1
    before=introspect(md4/"sess-blood.sqlite3",False)[k]
    assert introspect(md3/"sess.db",True)[k][:3]==before[:3]
    bp.write_text(bp.read_text().replace("legacy-only","legacy receipt update"))
    next_part=rec(bp,20)
    b_log.write_text(snapshot+next_part)
    run(native,*br,status=1)
    assert introspect(md4/"sess-blood.sqlite3",False)[k]==before
    pair=next_part+rec(sql,21)
    a_log.write_text(snapshot+pair);b_log.write_text(snapshot+pair)
    run(stock,*ar)
    assert json.loads(run(native,*br))["indexed"]==1
    equal=introspect(md4/"sess-blood.sqlite3",False)[k]
    assert introspect(md3/"sess.db",True)[k][:3]==equal[:3]
    assert any(r[0].endswith(".db") for r in equal[3])
    print("mixed receipt: one bounded database plus guarded JSON, explicit scope proof and stock-identical replay")
