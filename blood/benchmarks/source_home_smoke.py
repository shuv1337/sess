"""Synthetic source-layout and immutable read-only SQLite import rehearsal."""
import hashlib, json, pathlib, sqlite3, subprocess, sys, tempfile
exe = pathlib.Path(sys.argv[1]).resolve()
def run(*args, okay=True):
    p = subprocess.run([exe,*map(str,args)],capture_output=True,text=True)
    assert (p.returncode==0)==okay,(args,p.stdout,p.stderr)
    return json.loads(p.stdout) if p.stdout else None
def digest(p): return hashlib.sha256(p.read_bytes()).hexdigest()
with tempfile.TemporaryDirectory() as tmp:
    d=pathlib.Path(tmp).resolve()
    home=d/"snapshot-home"; home.mkdir(mode=0o700)
    db=d/"native-data"; db.mkdir(mode=0o700)
    codex=home/".codex/sessions/2026/12/22/rollout-invented.jsonl"
    codex.parent.mkdir(parents=True)
    codex.write_text("\n".join(map(json.dumps,[
        dict(type="session_meta",payload=dict(id="invented-codex",cwd="/synthetic")),
        dict(type="response_item",payload=dict(type="message",role="user",content=[dict(type="input_text",text="native fixture zebrafish")]))
    ])))
    spy=d/"outside.jsonl"; spy.write_text("must_not_be_opened")
    codex.with_name("rollout-linked.jsonl").symlink_to(spy)
    root_alias=d/"snapshot-alias";root_alias.symlink_to(home,target_is_directory=True)
    sql=home/".hermes/state.db";sql.parent.mkdir()
    with sqlite3.connect(sql) as connection:
        connection.executescript("""
            CREATE TABLE sessions(id,started_at,title);
            CREATE TABLE messages(id,session_id,role,content,timestamp);
            INSERT INTO sessions VALUES('invented-hermes',1,'Second fixture');
            INSERT INTO messages VALUES(1,'invented-hermes','user','second zebrafish',2);
        """)
    del connection
    baseline={k:digest(k) for k in [codex,sql,spy]}
    sel=["--source-home",f"fixture-host={home}"]
    inventory=run("sources",*sel)
    assert inventory["schema"]=="sess.source-inventory.v1"
    assert sorted([s["provider"] for s in inventory["sources"]])==["codex","hermes"],inventory
    run("sources","--source-home",f"fixture-host={root_alias}",okay=False)
    indexed=run("--data-dir",db,"index",*sel)
    assert indexed["indexed"]==2 and not indexed["rejected"],indexed
    again=run("--data-dir",db,"index",*sel)
    assert again["unchanged"]==2 and not again["indexed"],again
    found=run("--data-dir",db,"search","zebrafish","--json","--host","fixture-host")
    assert found["total_hits"]==2,found
    one=next(v for v in found["hits"] if v["agent"]=="codex")
    via_source=run("--data-dir",db,"view","--host","fixture-host","--source",one["source_path"],"--json")
    assert via_source["id"]==one["conversation_id"],via_source
    run("--data-dir",db,"view","--host","wrong-host","--source",one["source_path"],"--json",okay=False)
    early=run("--data-dir",db,"search","zebrafish","--json","--host","fixture-host","--until","1970-01-01T00:00:00.500Z")
    assert early["total_hits"]==1,early
    empty=run("--data-dir",db,"search","zebrafish","--json","--host","fixture-host","--since","2000-01-01")
    assert empty["total_hits"]==0,empty
    run("--data-dir",db,"search","zebrafish","--host","fixture-host","--since","-1d",okay=False)

    old=next(v["conversation_id"] for v in found["hits"] if v["agent"]=="codex")
    vector=d/"embeddings.json"
    vector.write_text(json.dumps({"schema":"sess.native-embedding-snapshot.v1","host":"fixture-host","query":"zebrafish",
        "model":"synthetic-no-inference","query_vector":[1.0,0.0],"rows":[{"id":old,"vector":[1.0,0.0]},{"id":999991,"vector":[1.0,0.0]}]}))
    if "--hybrid" in sys.argv:
        fused=run("--data-dir",db,"search","zebrafish","--json","--host","fixture-host","--ranking","newest","--embedding-snapshot",vector,"--limit",1)
        assert fused["total_hits"]==2 and fused["hits"][0]["conversation_id"]==old,fused
        run("--data-dir",db,"search","zebrafish","--json","--host","wrong-host","--embedding-snapshot",vector,okay=False)
        run("--data-dir",db,"search","not-approved-query","--json","--host","fixture-host","--embedding-snapshot",vector,okay=False)
    if "--model-config" in sys.argv:
        model=pathlib.Path(sys.argv[sys.argv.index("--model-config")+1]).resolve()
        cache_args=["--data-dir",db,"embed","--host","fixture-host","--native-model-config",model]
        result=run(*cache_args); assert result["computed"]==2,result
        no_repeat=run(*cache_args); assert no_repeat["computed"]==0,no_repeat
        native=run("--data-dir",db,"search","zebrafish","--host","fixture-host","--native-model-config",model,"--json")
        assert native["total_hits"]==2,native
        with sqlite3.connect((db/"sess-blood.sqlite3").as_uri()+"?mode=ro",uri=True) as read:
            rows=read.execute("SELECT model,source_fingerprint,vector FROM minilm_embeddings ORDER BY conversation").fetchall()
            assert len(rows)==2 and all(len(json.loads(row[2]))==384 and row[1] for row in rows)
        prev=codex.read_bytes()
        codex.write_bytes(prev.replace(b"native fixture",b"new synthetic"))
        assert run("--data-dir",db,"index",*sel)["indexed"]==1
        assert run(*cache_args)["computed"]==1
        baseline[codex]=digest(codex)
    snapshot_before=digest(db/"sess-blood.sqlite3")
    (sql.parent/"state.db-wal").symlink_to(spy)
    refused=run("--data-dir",db,"index","--dry-run",*sel,okay=False)
    assert refused["rejected"]==1 and refused["unchanged"]==1,refused
    assert digest(db/"sess-blood.sqlite3")==snapshot_before
    assert all(digest(path)==v for path,v in baseline.items())
    if "--archive" in sys.argv:
        view=d/"legacy-view"; view.mkdir(mode=0o700)
        archived=view/"home"/".codex"/"archived_sessions"/"rollout-legacy.jsonl"
        archived.parent.mkdir(parents=True);archived.write_bytes(codex.read_bytes())
        extra=view/"ext"/"my-codex"/"rollout-extra.jsonl"
        extra.parent.mkdir(parents=True);extra.write_bytes(codex.read_bytes().replace(b"invented-codex",b"invented-extra"))
        metadata=view/".sess-meta"/"roots.json";metadata.parent.mkdir()
        envelope={"schema":"sess-roots.v1","host":"legacy-host","sender_home":"/old/private/home","extra_roots":[
            {"id":"my-codex","agent":"codex","sender_path":"/sender/path/ignored","view_rel":"ext/my-codex"}]}
        metadata.write_text(json.dumps(envelope))
        declared=["--archive-home",f"legacy-host={view}"]
        selected=run("sources",*declared)
        assert {row["relative"] for row in selected["sources"]}=={"home/.codex/archived_sessions/rollout-legacy.jsonl","ext/my-codex/rollout-extra.jsonl"},selected
        assert run("--data-dir",db,"index",*declared)["indexed"]==2
        archive_found=run("--data-dir",db,"search","zebrafish","--json","--host","legacy-host")
        assert archive_found["total_hits"]==2 and all(h["source_path"].startswith(("home/","ext/")) for h in archive_found["hits"])
        envelope["extra_roots"][0]["view_rel"]="/tmp"
        metadata.write_text(json.dumps(envelope))
        run("sources",*declared,okay=False)
print("Explicit source home inventory, file+SQLite index, no-follow, WAL refusal and immutable source hashes verified")
