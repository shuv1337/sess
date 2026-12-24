"""Actual shipped v7 DDL + invented scale fixtures. No production paths."""
import argparse, hashlib, json, os, pathlib, re, sqlite3, subprocess, sys, tempfile, time
p=argparse.ArgumentParser()
p.add_argument("native",type=pathlib.Path)
p.add_argument("--full",action="store_true")
p.add_argument("--duplicates",action="store_true")
a=p.parse_args()
exe=a.native.resolve(strict=True)
ddl=pathlib.Path(__file__).resolve().parents[2]/"src/storage/migrations"
targets=(813,112825,228243,99954,638,7164) if a.full else (4,20,40,17,7,11)
n,m,u,nmodels,nrich,nest=targets
secret="ghp_SyntheticLetters0123456789"
pw="InventedPasswordonly"
def sums(path):
    h=hashlib.sha256()
    with path.open("rb") as f:
        for b in iter(lambda:f.read(1024**2),b""):h.update(b)
    return h.hexdigest()
with tempfile.TemporaryDirectory(prefix="sess-v7-stream-fixture-") as tmp:
    home=pathlib.Path(tmp).resolve()
    os.umask(0o077)
    source=home/"generated-v7.db"
    output=home/"out";output.mkdir(mode=0o700)
    cleaned=home/"cleaned";cleaned.mkdir(mode=0o700)
    victim=home/"victim";victim.mkdir(mode=0o700)
    memory={}
    def run(*args,ok=True,measure=None):
        env={"PATH":os.defpath,"HOME":str(home),"LANG":"C","TZ":"UTC"}
        command=["/usr/bin/time","-l",exe,*args] if measure and sys.platform=="darwin" else [exe,*args]
        x=subprocess.run(command,env=env,cwd=home,capture_output=True,text=True,timeout=240)
        assert (x.returncode==0)==ok,(x.stdout,x.stderr)
        if measure and sys.platform=="darwin":
            m_rss=re.search(r"^\s*(\d+)\s+maximum resident set size",x.stderr,re.M)
            assert m_rss,x.stderr
            memory[measure]=int(m_rss.group(1))
        return x.stdout
    body="generated corpus sentinel "+("d"*2300 if a.full else "brief")
    with sqlite3.connect(source) as c:
        c.execute("PRAGMA foreign_keys=OFF");c.execute("PRAGMA legacy_alter_table=ON")
        c.execute("CREATE TABLE schema_migrations(version INTEGER PRIMARY KEY, applied_at INTEGER NOT NULL)")
        for path in sorted(ddl.glob("*.sql")):
            k=int(path.name.split("_")[0])
            if k>7:continue
            c.executescript(path.read_text())
            c.execute("INSERT INTO schema_migrations VALUES(?,0)",(k,))
        c.executemany("""INSERT INTO conversations(id,host,agent,external_id,title,workspace,source_path,logical_source_key,
            started_at,ended_at,indexed_at,source_mtime_max,source_fingerprint,logical_session_id,parent_external_id,record_kind,is_synthetic)
            VALUES(?,'synthetic','codex',?,?,?,?,?,1000,2000,3000,2000,?,?,NULL,'top_level',0)""",
            ((j,f"fiction-{j}",f"Fixture {j}",f"/generated/{j}",f"home/synthetic-{j}.jsonl",
              f"home/synthetic-{j}.jsonl","0"*64,f"fiction-{j}") for j in range(1,n+1)))
        def messages():
            for i in range(1,m+1):
                conv=(i-1)%n+1
                content=body+" "+secret if i==1 else body
                yield (i,conv,(i-1)//n,"user",content,None if i%5==0 else 1100+i,
                       f"imaginary-model-{i%7}" if i<=nmodels else None,"d"*64)
        c.executemany('INSERT INTO messages VALUES(?,?,?,?,?,?,?,?)',messages())
        fields="id,conversation_id,idx,timestamp,provider,model,source_event_id,api_calls,input_tokens,output_tokens,cache_read_tokens,cache_write_tokens,reasoning_tokens,total_tokens,actual_cost_usd,estimated_cost_usd,interval_start,interval_end,usage_grain,provider_family,provider_inference_source,provider_inference_confidence,model_family,model_variant,task,billing_base_url,billing_mode,request_attempts,reported_total_tokens,component_total_tokens,token_semantics,cost_status,cost_source,cost_currency,pricing_version"
        def usage():
            for i in range(1,u+1):
                rich=i<=nrich
                est=i<=nest
                yield (i,(i-1)%n+1,(i-1)//n,1000+i,"invented","toy-1",f"evt-{i}",1,6,4,2,0,0,10,None,
                       0.0125 if est else None,990+i if rich else None,1010+i if rich else None,"event",
                       "invented-family" if rich else None,"source" if rich else None,"strong" if rich else None,
                       "toy-family" if rich else None,"fast" if rich else None,"toy-task" if rich else None,
                       f"https://test:{pw}@example.invalid" if i==1 else ("https://fixture.example.invalid" if rich else None),
                       "seat" if rich else None,2 if rich else 1,10,12,"components-plus-cache",
                       "source_estimated" if est else None,"provider_payload" if est else None,"USD" if est else None,
                       "fixture-price-v7" if rich else None)
        c.executemany("INSERT INTO usage_events("+fields+") VALUES("+",".join("?"*35)+")",usage())
        c.execute("INSERT INTO conversation_source_digests VALUES(1,'synthetic','home/synthetic-1.jsonl',?)",("f"*64,))
        c.execute("INSERT INTO host_scan_state VALUES('synthetic','codex','test-parser','test-redactor','test-root',1,1,2)")
        c.execute("INSERT INTO receipt_cursors VALUES('synthetic','/synthetic/receipts',19,77,7,100)")
        c.execute("INSERT INTO conversation_links VALUES(1,'s2code_provider','codex','dummy-linked')")
        if a.duplicates:
            c.execute("UPDATE conversations SET external_id='fiction-shared' WHERE id IN (1,2,3)")
            c.execute("UPDATE conversations SET external_id='legacy-v7-row:2' WHERE id=4")
    c.close()
    before=sums(source); source_size=source.stat().st_size
    if a.full: assert source_size>256*1024**2,source_size
    begin=time.monotonic()
    got=json.loads(run("import-legacy-v7",source,output,measure="legacy_import_rss_bytes"))
    import_s=time.monotonic()-begin
    dest=output/"sess-blood.sqlite3"
    assert (got["conversations"],got["messages"],got["usage"],got["attributed_messages"],got["source_digests"])==(n,m,u,nmodels,1),got
    assert got["ambiguous_conversations"]==(3 if a.duplicates else 0),got
    if a.duplicates:
        for j in (1,2,3,4):
            page=json.loads(run("--data-dir",output,"view",str(j),"--host","synthetic","--json"))
            assert page["id"]==j and page["legacy_identity_ambiguous"]==(j<=3)
        with sqlite3.connect(dest.as_uri()+"?mode=ro",uri=True) as c:
            assert c.execute("SELECT id,external_id FROM legacy_v7_conversations WHERE id<=4 ORDER BY id").fetchall()==[(1,"fiction-shared"),(2,"fiction-shared"),(3,"fiction-shared"),(4,"legacy-v7-row:2")]
            assert c.execute("SELECT id,source FROM conversations WHERE id<=4 ORDER BY id").fetchall()==[(j,f"legacy-v7-row:{j}") for j in range(1,5)]
        c.close()
    if a.duplicates:
        compared=json.loads(run("verify-migration",source,dest,ok=False))
        assert compared["historical_bound_rows"]==n and compared["matched"]==n and compared["missing"]==0 and compared["additional"]==0,compared
        assert compared["expected_redacted_messages"]==1 and compared["message_drift"]==0,compared
        assert compared["ambiguous"]==3 and not compared["ready"],compared
        diverged=home/"duplicate-wrong-logical-key.db"
        diverged.write_bytes(dest.read_bytes())
        with sqlite3.connect(diverged) as probe:
            probe.execute("UPDATE legacy_v7_conversations SET logical_source_key='not-the-original' WHERE id=1")
        probe.close()
        refused=json.loads(run("verify-migration",source,diverged,ok=False))
        assert refused["historical_bound_rows"]==n-1 and refused["missing"]==1 and refused["additional"]==1,refused
    # Compare every field (including SQL NULL and REAL storage) against
    # independently named stock columns without inspecting real records.
    with sqlite3.connect(source.as_uri()+"?mode=ro",uri=True) as c:
        c.execute("ATTACH DATABASE ? AS n",(dest.as_uri()+"?mode=ro",))
        assert c.execute("SELECT count(*) FROM n.legacy_v7_usage").fetchone()==(u,)
        select=",".join("replace(billing_base_url,?,?)" if k=="billing_base_url" else k for k in fields.split(","))
        assert c.execute(f"SELECT count(*) FROM (SELECT {select} FROM usage_events EXCEPT SELECT {fields} FROM n.legacy_v7_usage)",
                         (pw,"***REDACTED:url_password***")).fetchone()==(0,)
        assert c.execute("SELECT count(*) FROM (SELECT id,conversation_id,idx,timestamp,model,content_hash FROM messages EXCEPT SELECT * FROM n.legacy_v7_messages)").fetchone()==(0,)
        assert c.execute("SELECT count(*) FROM (SELECT conversation_id,logical_path,sha256 FROM conversation_source_digests EXCEPT SELECT conversation_id,logical_path,sha256 FROM n.legacy_v7_digests)").fetchone()==(0,)
        assert c.execute("SELECT count(*) FROM n.usage_events").fetchone()==(u,)
        assert c.execute("SELECT count(*) FROM n.usage_facts WHERE estimated_usd IS NOT NULL").fetchone()==(nest,)
        assert c.execute("SELECT count(*) FROM n.stock_lexical_docs").fetchone()==(n,)
    c.close()
    def not_in_file(path,values):
        window=b""
        with path.open("rb") as f:
            for chunk in iter(lambda:f.read(1024**2),b""):
                slab=window+chunk
                assert all(s.encode() not in slab for s in values)
                window=slab[-512:]
    not_in_file(dest,[secret,pw])
    old=sums(dest)
    run("import-legacy-v7",source,output,ok=False)
    assert sums(dest)==old and sums(source)==before
    begin=time.monotonic()
    run("--data-dir",output,"redact","--migrate","--redact-output",cleaned,measure="native_redaction_rss_bytes")
    redact_s=time.monotonic()-begin
    final=cleaned/"sess-blood.sqlite3"
    not_in_file(final,[secret,pw])
    with sqlite3.connect(final.as_uri()+"?mode=ro",uri=True) as c:
        assert c.execute("SELECT count(*) FROM legacy_v7_messages WHERE model IS NOT NULL").fetchone()==(nmodels,)
        assert c.execute("SELECT count(*) FROM legacy_v7_usage WHERE pricing_version IS NOT NULL").fetchone()==(nrich,)
        assert c.execute("SELECT count(*) FROM legacy_v7_digests").fetchone()==(1,)
        assert c.execute("PRAGMA integrity_check").fetchone()==("ok",)
    c.close()
    assert sums(dest)==old and sums(source)==before
    if not a.full:
        malformed=home/"extended.db"
        malformed.write_bytes(source.read_bytes())
        with sqlite3.connect(malformed) as c:
            c.execute("ALTER TABLE usage_events ADD COLUMN future_field TEXT")
        c.close()
        run("import-legacy-v7",malformed,victim,ok=False)
        assert list(victim.iterdir())==[]
    print(json.dumps({"legacy_source_bytes":source_size,"dest_bytes":dest.stat().st_size,"conversations":n,"messages":m,"usage":u,
       "exact_message_attributions":nmodels,"exact_rich_usage":nrich,"exact_estimates":nest,
       "legacy_import_s":round(import_s,3),"native_stream_redaction_s":round(redact_s,3),"source_hash_unchanged":True,
       "stock_schema":"actual v7 migration SQL; invented rows only",**memory}))
