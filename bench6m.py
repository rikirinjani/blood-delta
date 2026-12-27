#!/usr/bin/env python3
"""6M-row benchmark (reviewer seq 831 point 5, Delta side).

Generates two 6,000,000-row single-table dumps with known
changes (delete id%200==0: 30,000; change id%100==1: 60,000;
add 30,000), produces snapshot streams with blood-mask
--snapshot, compares with delta, and reports wall time and
isolated-child peak RSS for each stage. If a sql-splitter
binary is on PATH (or $SQL_SPLITTER), also runs
`sql-splitter diff` on the same dumps; otherwise states it
was not run. Large files are cleaned unless --keep.

  python3 bench6m.py [--keep] [--rows N]
"""
import json
import os
import resource
import shutil
import subprocess
import sys
import tempfile
import time

HERE = os.path.dirname(os.path.abspath(__file__))
MASK = os.path.join(HERE, "..", "blood-mask", "mask")
DELTA = os.path.join(HERE, "delta")


def gen_dump(path, label, n):
    with open(path, "w", buffering=1024 * 1024) as f:
        f.write("USE synthetic;\n"
                "CREATE TABLE events (id int PRIMARY KEY, "
                "user_id int, amount decimal(10,2), "
                "payload varchar(50));\n")
        batch = []
        def flush():
            if batch:
                f.write("INSERT INTO events VALUES "
                        + ",".join(batch) + ";\n")
                batch.clear()
        ids = []
        for eid in range(1, n + 1):
            if label == "new" and eid % 200 == 0:
                continue
            ids.append(eid)
        if label == "new":
            ids.extend(range(n + 1, n + n // 200 + 1))
        for eid in ids:
            user_id = (eid * 37) % 100000 + 1
            amount = f"{eid % 1000}.{(eid % 100):02d}"
            payload = f"payload-{eid:07d}-{'x' * 24}"
            if label == "new" and eid % 100 == 1:
                amount = f"{eid % 1000}.99"
                payload = f"changed-{eid:07d}-{'y' * 24}"
            batch.append(f"({eid},{user_id},{amount},'{payload}')")
            if len(batch) >= 1000:
                flush()
        flush()
    return os.path.getsize(path)


def run_measured(argv, cwd, stdout_path=None):
    """Run in a fresh wrapper so RUSAGE_CHILDREN is isolated."""
    wrapper = (
        "import resource,subprocess,sys,time;"
        "t=time.time();"
        "out=open(sys.argv[1],'wb') if sys.argv[1]!='-' else None;"
        "p=subprocess.run(sys.argv[2:],stdout=out or None,"
        "capture_output=out is None);"
        "el=time.time()-t;"
        "rss=resource.getrusage(resource.RUSAGE_CHILDREN).ru_maxrss;"
        "sys.stderr.write(p.stderr.decode() if p.stderr else '');"
        "print(f'WRAPPER rc={p.returncode} wall={el:.2f} "
        "rss_kib={rss}',file=sys.stderr);"
        "sys.stdout.write(p.stdout.decode() if p.stdout else '')"
    )
    p = subprocess.run(
        [sys.executable, "-c", wrapper, stdout_path or "-"]
        + argv, cwd=cwd, capture_output=True, text=True)
    meta = [ln for ln in p.stderr.splitlines()
            if ln.startswith("WRAPPER")]
    assert meta, f"no wrapper meta for {argv}: {p.stderr[-500:]}"
    fields = dict(kv.split("=") for kv in meta[0].split()[1:])
    return (int(fields["rc"]), float(fields["wall"]),
            int(fields["rss_kib"]), p.stdout, p.stderr)


def main():
    keep = "--keep" in sys.argv
    n = 6_000_000
    if "--rows" in sys.argv:
        n = int(sys.argv[sys.argv.index("--rows") + 1])
    work = tempfile.mkdtemp(prefix="delta-bench6m-", dir=HERE)
    try:
        sizes = {}
        t0 = time.time()
        for label in ("old", "new"):
            sizes[label] = gen_dump(
                os.path.join(work, f"{label}.sql"), label, n)
        print(f"generated dumps old={sizes['old']} "
              f"new={sizes['new']} bytes in {time.time()-t0:.1f}s")
        for label in ("old", "new"):
            rc, wall, rss, _out, err = run_measured(
                [MASK, "--snapshot",
                 os.path.join(work, f"{label}.sql")],
                work, os.path.join(work, f"{label}.snap"))
            snap_size = os.path.getsize(
                os.path.join(work, f"{label}.snap"))
            print(f"mask --snapshot {label}: rc={rc} "
                  f"wall={wall:.2f}s rss={rss/1024:.1f}MiB "
                  f"snap={snap_size} bytes")
            assert rc == 0, err
        rc, wall, rss, out, err = run_measured(
            [DELTA, os.path.join(work, "old.snap"),
             os.path.join(work, "new.snap")], work)
        got = json.loads(out)
        want = {"added": n // 200, "deleted": n // 200,
                "changed": n // 100,
                "unchanged": n - n // 200 - n // 100,
                "rows_old": n, "rows_new": n,
                "orphans_old": 0, "orphans_new": 0}
        disk = [ln for ln in err.splitlines()
                if ln.startswith("disk ")]
        print(f"delta: rc={rc} wall={wall:.2f}s "
              f"rss={rss/1024:.1f}MiB totals={got['totals']}")
        print(disk)
        assert rc == 1 and got["totals"] == want, \
            f"{got['totals']} != {want}"
        print("delta counts exact at "
              f"{n} rows/table (past sql-splitter's stated "
              "5M/table tracking cap)")
        splitter = os.environ.get("SQL_SPLITTER") \
            or shutil.which("sql-splitter")
        if splitter:
            rc, wall, rss, out, err = run_measured(
                [splitter, "diff",
                 os.path.join(work, "old.sql"),
                 os.path.join(work, "new.sql")], work)
            print(f"sql-splitter diff: rc={rc} wall={wall:.2f}s "
                  f"rss={rss/1024:.1f}MiB")
            print(out[:2000])
            print(err[:2000])
        else:
            print("sql-splitter: NOT RUN (binary not installed, "
                  "no cargo/rustc on this machine; obtaining it "
                  "needs a third-party download/installer)")
    finally:
        if keep:
            print(f"kept {work}")
        else:
            shutil.rmtree(work, ignore_errors=True)
            print("bench files cleaned")


if __name__ == "__main__":
    main()
