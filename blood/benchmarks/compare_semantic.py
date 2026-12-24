"""Public-model synthetic end-to-end comparison against exact original Sess binary."""
import json, os, pathlib, re, sqlite3, statistics, subprocess, sys, tempfile, time
rust,blood,public = (pathlib.Path(p).resolve() for p in sys.argv[1:4])
ffi=pathlib.Path(sys.argv[4]).resolve()
n=20;reps=3
stages={}
def median(x):return statistics.median(x)
with tempfile.TemporaryDirectory(prefix="sess-synthetic-semantic-") as tmp:
    p=pathlib.Path(tmp).resolve()
    source=p/"archive/home/.codex/sessions/2026/12/22";source.mkdir(parents=True)
    fake=p/"empty-home";fake.mkdir(mode=0o700)
    native_config=p/"pinned-native-config.json"
    runtime=public/"onnxruntime-osx-arm64-1.20.1/lib/libonnxruntime.1.20.1.dylib"
    native_config.write_text(json.dumps(dict(schema="sess.native-minilm.v1",vocab=str(public/"vocab.txt"),
        model=str(public/"model.onnx"),runtime=str(runtime),ffi=str(ffi))))
    for i in range(n):
        body="network zebrafish monitoring healthy" if i%3==0 else "garden watering automated"
        (source/f"rollout-2026-12-22-invented-{i:02d}.jsonl").write_text("\n".join(map(json.dumps,[
            dict(type="session_meta",timestamp="2026-12-22T00:00:00Z",payload=dict(id=f"synthetic-{i}",cwd="/fixture")),
            dict(type="response_item",payload=dict(type="message",role="user",content=[dict(type="input_text",text=body)]))
        ]))+"\n")
    clean_env={"PATH":"/usr/bin:/bin","HOME":str(fake),"LANG":"C","RAYON_NUM_THREADS":"2",
        "HF_HUB_OFFLINE":"1","HF_ENDPOINT":"http://127.0.0.1:9","ORT_DYLIB_PATH":str(runtime)}
    def timed(label,argv):
        s=time.perf_counter_ns()
        r=subprocess.run(["/usr/bin/time","-l",*map(str,argv)],cwd=fake,env=clean_env,text=True,capture_output=True,timeout=60)
        assert r.returncode==0,r.stderr[-1600:]
        elapsed=(time.perf_counter_ns()-s)/1e6
        rss=int(re.search(r"^\s*(\d+)\s+maximum resident set size",r.stderr,re.M)[1])
        stages.setdefault(label,[]).append({"ms":elapsed,"rss_bytes":rss})
        return r.stdout
    def run_rust(d,steps):
        cache=d/"fastembed/models--Qdrant--all-MiniLM-L6-v2-onnx"
        rev="d13954661f83248295ba75c1ed411eef3b7b936e"
        snap=cache/"snapshots"/rev;snap.mkdir(parents=True)
        (cache/"refs").mkdir();(cache/"refs/main").write_text(rev)
        for f in ["model.onnx","config.json","tokenizer.json","tokenizer_config.json","special_tokens_map.json"]:
            (snap/f).symlink_to(public/f)
        pre=[rust,"--data-dir",d,"--all","--no-auto-index"]
        timed("rust_index_embed",[*pre,"index","--full","--source-home",f"fixture-host={p/'archive'}","--host","fixture-host"])
        with sqlite3.connect((d/"sess.db").as_uri()+"?mode=ro",uri=True) as db:
            assert db.execute("SELECT count(*) from embeddings").fetchone()[0]==n
        search=[*pre,"search","zebrafish","--host","fixture-host","--json","--limit","7","--semantic"]
        for _ in range(steps):
            found=json.loads(timed("rust_semantic_search",search))
            assert found["total_hits"]==7,found
    def run_blood(d,steps):
        pre=[blood,"--data-dir",d]
        timed("blood_index",[*pre,"index","--source-home",f"fixture-host={p/'archive/home'}"])
        timed("blood_embed",[*pre,"embed","--host","fixture-host","--native-model-config",native_config,"--limit","40"])
        with sqlite3.connect((d/"sess-blood.sqlite3").as_uri()+"?mode=ro",uri=True) as db:
            assert db.execute("SELECT count(*) from minilm_embeddings").fetchone()[0]==n
        search=[*pre,"search","zebrafish","--host","fixture-host","--json","--limit","7","--native-model-config",native_config]
        for _ in range(steps):
            found=json.loads(timed("blood_semantic_search",search))
            assert found["total_hits"]==7,found
    for i in range(reps):
        for model in (("rust","blood") if i%2==0 else ("blood","rust")):
            d=p/f"{model}-{i}"; d.mkdir(mode=0o700)
            (run_rust if model=="rust" else run_blood)(d,5)
    output={k:{"median_ms":median([i["ms"] for i in v]),"median_max_rss_bytes":median([i["rss_bytes"] for i in v]),"samples":v}
        for k,v in stages.items()}
    output["blood_index_and_embed_ms_paired"]=[x["ms"]+y["ms"] for x,y in zip(stages["blood_index"],stages["blood_embed"])]
    output["scope"]="20 generated Codex transcripts; identical public ONNX model; 7 keyword hits each; process wall medians; one process for Rust indexing+inference, two for native; same host; exact keyword membership, not identical ranking contract"
    print(json.dumps(output,indent=2))
