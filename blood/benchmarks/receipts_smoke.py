"""Synthetic receipt-driven importer: exact digests, bounded commit, safe replay."""
import hashlib,json,pathlib,sqlite3,subprocess,sys,tempfile
exe=pathlib.Path(sys.argv[1]).resolve()
with tempfile.TemporaryDirectory() as t:
    p=pathlib.Path(t).resolve()
    db=p/"native";db.mkdir(mode=0o700)
    arch=p/"archive";meta=arch/".sess-meta";meta.mkdir(parents=True)
    (meta/"roots.json").write_text(json.dumps(dict(schema="sess-roots.v1",host="fixture",sender_home="/ignored",extra_roots=[])))
    folder=arch/"home/.codex/sessions";folder.mkdir(parents=True)
    rec=p/"public-fixture-receipts.jsonl"
    def source(id,body):
        path=folder/f"rollout-{id}.jsonl"
        doc=[dict(type="session_meta",payload=dict(id=id)),dict(type="response_item",payload=dict(type="message",role="user",content=[dict(type="input_text",text=body)]))]
        path.write_text("\n".join(map(json.dumps,doc))+"\n")
        return path
    def receipt(path,seq):
        return json.dumps(dict(schema="sess-receipt.v1",host="fixture",logical_path=str(path.relative_to(arch)),
            physical_path="/sender/name/not-trusted",size_bytes=path.stat().st_size,
            sha256=hashlib.sha256(path.read_bytes()).hexdigest(),seq=seq,received_at="2026-12-22T00:00:00Z"))
    def cli(*args,okay=True):
        r=subprocess.run([exe,"--data-dir",db,*args],capture_output=True,text=True)
        assert (r.returncode==0)==okay,(args,r.stdout,r.stderr)
        return json.loads(r.stdout) if r.stdout else None
    args=["index","--archive-home",f"fixture={arch}","--host","fixture","--paths-from",rec]
    first=source("a","blue fox")
    second=source("b","green zebra")
    row_a=(receipt(first,1)+"\n").encode()
    row_b=(receipt(second,2)+"\n").encode()
    rec.write_bytes(row_a+row_b[:20])
    indexed=cli(*args)
    assert indexed["indexed"]==1 and indexed["end_offset"]==len(row_a),indexed
    assert cli(*args)["receipts"]==0
    rec.write_bytes(row_a+row_b)
    second.write_text(second.read_text().replace("green zebra","orange hare"))
    checksum=hashlib.sha256((db/"sess-blood.sqlite3").read_bytes()).hexdigest()
    cli(*args,okay=False)
    assert hashlib.sha256((db/"sess-blood.sqlite3").read_bytes()).hexdigest()==checksum
    source("b","green zebra")
    indexed=cli(*args)
    assert indexed["indexed"]==1 and indexed["start_offset"]==len(row_a),indexed
    assert cli("search","zebra","--host","fixture","--json")["total_hits"]==1
    with sqlite3.connect((db/"sess-blood.sqlite3").as_uri()+"?mode=ro",uri=True) as s:
        assert s.execute("SELECT byte_offset,last_seq FROM receipt_cursors").fetchone()==(len(row_a+row_b),2)
        pinned=s.execute("SELECT path,sha256 FROM migration_source_receipts ORDER BY path").fetchall()
        assert pinned==[(str(f.relative_to(arch)),hashlib.sha256(f.read_bytes()).hexdigest()) for f in (first,second)],pinned
    rec.write_bytes(row_a.replace(b"sender",b"forged")+row_b)
    cli(*args,okay=False)
print("Receipt digest gate, ignored physical path, partial-line cursor, atomic failed batch, replay and rewrite refusal verified")
