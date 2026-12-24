"""Synthetic native terminal browse test; no user data or index."""
import os, pty, select, struct, termios, fcntl, time, hashlib, pathlib, json, subprocess, sys, tempfile
exe = pathlib.Path(sys.argv[1]).resolve(strict=True)
integrated = sys.argv[2:] == ["ui"]
# Standalone must be checked with a corpus indexed by the real dispatcher;
# direct SQL inserts do not maintain fresh Tantivy-compatible postings.
indexer = exe if integrated else pathlib.Path(sys.argv[2]).resolve(strict=True)
ui_args = ["ui"] if integrated else []
with tempfile.TemporaryDirectory() as d:
    p = pathlib.Path(d)/"sess-blood.sqlite3"
    src = p.parent/"synthetic.jsonl"
    docs = [
        {"type":"session_meta","payload":{"id":"synthetic","cwd":"/fixture"}},
        {"type":"response_item","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":"testneedle synthetic receipt"}]}}]
    src.write_text("\n".join(map(json.dumps,docs)))
    manifest = p.parent/"manifest.json"
    manifest.write_text(json.dumps({"schema":"sess.synthetic-manifest.v1","entries":[{"provider":"codex","path":str(src.resolve())}]}))
    ran=subprocess.run([indexer,"--data-dir",str(p.parent.resolve()),"index","--manifest",str(manifest.resolve()),"--host","fixture"],capture_output=True,text=True,check=True)
    assert json.loads(ran.stdout)["indexed"] == 1
    listed=json.loads(subprocess.check_output([indexer,"sources","--manifest",str(manifest.resolve())]))
    assert listed==[{"provider":"codex","path":str(src.resolve())}]
    base=[indexer,"--data-dir",str(p.parent.resolve())]
    agents=json.loads(subprocess.check_output([*base,"agents","--host","fixture"]))
    assert agents==[{"agent":"codex","conversations":1,"messages":1}], agents
    shown=json.loads(subprocess.check_output([*base,"view","1","--host","fixture","--json"]))
    assert shown["messages"][0]["content"]=="testneedle synthetic receipt", shown
    denied=subprocess.run([*base,"view","1","--host","wrong","--json"],capture_output=True)
    assert denied.returncode!=0 and b"synthetic receipt" not in denied.stdout
    match=json.loads(subprocess.check_output([*base,"search","never-present testneedle","--json"],cwd=d))
    assert match["total_hits"]==1, match
    h=hashlib.sha256(p.read_bytes()).digest()
    stale=json.loads(subprocess.check_output([*base,"index","--dry-run","--manifest",str(manifest.resolve()),"--host","fixture"]))
    assert stale["would_index"]==0 and stale["unchanged"]==1, stale
    rules=p.parent/"new-rules.txt"
    rules.write_text("fixture_id\ttestneedle\n")
    fresh=json.loads(subprocess.check_output([*base,"index","--dry-run","--manifest",str(manifest.resolve()),"--host","fixture","--redaction-patterns",str(rules.resolve())]))
    assert fresh["would_index"]==1 and fresh["unchanged"]==0, fresh
    assert h==hashlib.sha256(p.read_bytes()).digest()
    expected_title = b"testneedle synthetic receipt"
    checksum=hashlib.sha256(p.read_bytes()).digest()
    ran=subprocess.run([exe,"--data-dir",str(pathlib.Path(d).resolve()),*ui_args],cwd=d,input="/testneedle\nopen 1\nexport\nq\n",capture_output=True,text=True,check=True)
    assert '1 matching sessions' in ran.stdout, ran.stdout
    assert '"content":"testneedle synthetic receipt"' in ran.stdout, ran.stdout
    assert checksum==hashlib.sha256(p.read_bytes()).digest()
    master, slave = pty.openpty()
    fcntl.ioctl(slave, termios.TIOCSWINSZ, struct.pack("HHHH", 24, 100, 0, 0))
    old = termios.tcgetattr(slave)
    proc = subprocess.Popen([exe,"--data-dir",str(pathlib.Path(d).resolve()),*ui_args],cwd=d,stdin=slave,stdout=slave,stderr=slave)
    def read_to(token, timeout=5):
        data=b""
        end=time.monotonic()+timeout
        while time.monotonic()<end and token not in data:
            if select.select([master],[],[],.15)[0]:
                data+=os.read(master, 65536)
        assert token in data, data[-300:]
    try:
        read_to(b"SESS / READ ONLY")
        os.write(master,b"testneedle")
        read_to(expected_title)
        os.write(master,b"\x19")
        read_to(b"]52;c;")
        os.write(master,b"\x18")
        end=time.monotonic()+5
        while proc.poll() is None and time.monotonic()<end:
            if select.select([master],[],[],.10)[0]:
                os.read(master,65536)
        assert proc.poll()==0
        restored=termios.tcgetattr(slave)
        restored[3]&=~getattr(termios,"PENDIN",0)
        old[3]&=~getattr(termios,"PENDIN",0)
        assert restored==old,(restored,old)
        assert checksum==hashlib.sha256(p.read_bytes()).digest()
    finally:
        if proc.poll() is None: proc.kill(); proc.wait()
        os.close(master); os.close(slave)
print("Native interactive search, view, export and read-only index verified")
