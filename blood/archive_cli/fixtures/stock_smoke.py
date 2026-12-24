#!/usr/bin/env python3
"""Independent local stock rsync/sqlite3_rsync client against the test broker."""
import pathlib
import shlex
import sqlite3
import subprocess
import sys
import tempfile

native = pathlib.Path(sys.argv[1]).resolve()
with tempfile.TemporaryDirectory(prefix="sess-stock-real-", dir="/tmp") as t:
    base = pathlib.Path(t)
    source = base / "source"
    home = source / "home"
    home.mkdir(parents=True)
    (home / "fixture.jsonl").write_text("synthetic sample\n")
    (source / ".sess-meta").mkdir()
    (source / ".sess-meta" / "roots.json").write_text('{"schema":"sess-roots.v1","host":"fixture"}')
    for mode in ("rsync", "sqlite"):
        stage = base / (mode + "-stage")
        stage.mkdir()
        run = base / (mode + "-rsh")
        run.write_text("#!/bin/sh\nexec " + shlex.quote(str(native)) + " " + mode
                       + " " + shlex.quote(str(stage)) + ' "$@"\n')
        run.chmod(0o700)
        if mode == "rsync":
            argv = ["/opt/homebrew/bin/rsync", "-r", "-e", str(run), str(source) + "/", "fixture:."]
        else:
            db = base / "origin.db"
            with sqlite3.connect(db) as conn:
                conn.execute("pragma journal_mode=wal")
                conn.execute("create table fixture(value)")
                conn.execute("insert into fixture values ('synthetic page')")
            argv = ["/opt/homebrew/bin/sqlite3_rsync", "--ssh", str(run), str(db), "fixture:home/index.db"]
        p = subprocess.run(argv, capture_output=True, timeout=22)
        if p.returncode:
            raise RuntimeError(f"{mode} rejected: status={p.returncode}; {p.stderr!r} {p.stdout!r}")
        if mode == "rsync":
            assert (stage / "home" / "fixture.jsonl").read_text() == "synthetic sample\n"
            assert (stage / ".sess-meta" / "roots.json").is_file()
        else:
            with sqlite3.connect(stage / "replica.db") as conn:
                assert conn.execute("select value from fixture").fetchone() == ("synthetic page",)
        print(f"{mode}: intended stock wire through native argv/scope broker passed")
