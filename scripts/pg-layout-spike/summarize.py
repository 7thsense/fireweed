#!/usr/bin/env python3
"""Print Markdown tables from a results directory written by measure.sh.

    python3 summarize.py RESULTS_DIR N
"""
import json
import os
import sys

R, N = sys.argv[1], sys.argv[2]


def load(name):
    p = os.path.join(R, name)
    if not os.path.exists(p):
        return None
    with open(p) as f:
        return json.load(f)


def ms(us):
    return f"{us / 1000:.1f}"


def mib(b):
    return f"{b / 1048576:,.0f}"


def kib(b):
    return f"{b / 1024:,.0f}"


def table(head, rows):
    print("| " + " | ".join(head) + " |")
    print("|" + "|".join("---" for _ in head) + "|")
    for r in rows:
        print("| " + " | ".join(str(x) for x in r) + " |")
    print()


def pctl(v, p):
    v = sorted(v)
    return v[round((len(v) - 1) * p)] if v else 0


print(f"## {N} spaces\n")

# ---- catalog and creation
rows = []
for L in "ab":
    s = load(f"setup-{N}-{L}.json")
    c = load(f"create64-{N}-{L}.json")
    if not s:
        continue
    cat = s["after"]["catalog"]
    cu = [x["create_us"] for x in c["spaces"]] if c else []
    cw = [x["create_wal"] for x in c["spaces"]] if c else []
    rows.append([L.upper(), f"{cat['pg_class']:,}", f"{cat['pg_attribute']:,}", mib(cat["catalog_bytes"]),
                 mib(cat["database_bytes"]), f"{s['wall_s']:.0f}",
                 ms(pctl(cu, 0.5)), ms(pctl(cu, 0.99)), kib(sum(cw) / max(len(cw), 1))])
print("### Catalog and space creation\n")
table(["Layout", "pg_class rows", "pg_attribute rows", "Catalog MiB", "Database MiB", "Setup wall s (12 threads)",
       "Create p50 ms (one at a time, idle)", "Create p99 ms", "Create WAL KiB"], rows)

# ---- sustained run
OPS = [("claim_instances", "Claim instances"), ("first_touch_claim", "Claim, first touch of space"),
       ("commit_start", "Commit: start + intent"), ("commit_receipt", "Commit: receipt"),
       ("commit_complete", "Commit: complete + enrolment end"), ("claim_effects", "Claim effects"),
       ("commit_effect", "Commit: effect + wake"), ("admit", "Admission chunk"), ("retention", "Retention sweep")]
runs = {L: load(f"run-{N}-{L}.json") for L in "ab"}
if all(runs.values()):
    print("### Sustained run\n")
    a, b = runs["a"], runs["b"]
    print(f"{a['threads']} workers, {a['secs']} s, statement cache `{a['prep']}`, "
          f"`synchronous_commit={a.get('sync', 'on')}`.\n")
    table(["Metric", "A", "B"], [
        ["Commits/s", f"{a['commits_per_s']:,.0f}", f"{b['commits_per_s']:,.0f}"],
        ["Non-empty claims/s", f"{a['nonempty_claims_per_s']:,.0f}", f"{b['nonempty_claims_per_s']:,.0f}"],
        ["Recipients completed/s", f"{a['recipients_completed_per_s']:,.0f}", f"{b['recipients_completed_per_s']:,.0f}"],
        ["Serialization retries", f"{a['retries']:,}", f"{b['retries']:,}"],
        ["Gave up after 8 tries", f"{a['gaveup']:,}", f"{b['gaveup']:,}"],
        ["Errors", a["errors"], b["errors"]],
    ])
    rows = []
    for k, label in OPS:
        oa, ob = a["ops"][k], b["ops"][k]
        rows.append([label, f"{oa['n']:,}", ms(oa["p50_us"]), ms(oa["p99_us"]), ms(oa["p999_us"]),
                     f"{ob['n']:,}", ms(ob["p50_us"]), ms(ob["p99_us"]), ms(ob["p999_us"])])
    table(["Operation", "A n", "A p50 ms", "A p99 ms", "A p99.9 ms", "B n", "B p50 ms", "B p99 ms", "B p99.9 ms"], rows)

    # growth and vacuum over the run
    rows = []
    for L in "ab":
        r = runs[L]
        s0, s1 = r["samples"][0], r["samples"][-1]
        av = load(f"av-run-{N}-{L}.json") or {}
        db = av.get(f"layout_{L}", {})
        vt = db.get("vacuum", {}).get("_total", {})
        commits = r["commits_per_s"] * r["elapsed_s"]
        if "heap_bytes" not in s0 or "heap_bytes" not in s1:
            # Sizes from the stats snapshots taken just before and after the run.
            st0, st1 = load(f"stats0-{N}-{L}.json"), load(f"stats1-{N}-{L}.json")
            s0 = dict(s0, heap_bytes=st0["sample"]["heap_bytes"], index_bytes=st0["sample"]["index_bytes"])
            s1 = dict(s1, heap_bytes=st1["sample"]["heap_bytes"], index_bytes=st1["sample"]["index_bytes"])
        mc = commits / 1e6
        rows.append([L.upper(), f"{commits / 1e6:.2f}", mib(s0["heap_bytes"]), mib(s1["heap_bytes"]),
                     mib(s0["index_bytes"]), mib(s1["index_bytes"]),
                     mib((s1["heap_bytes"] - s0["heap_bytes"]) / mc), mib((s1["index_bytes"] - s0["index_bytes"]) / mc),
                     f"{s1['dead_tup']:,}",
                     f"{s1['autovacuum_count'] - s0['autovacuum_count']:,}",
                     f"{(s1['autovacuum_ms'] - s0['autovacuum_ms']) / 1000:,.0f}",
                     f"{s1['autoanalyze_count'] - s0['autoanalyze_count']:,}",
                     f"{(s1['autoanalyze_ms'] - s0['autoanalyze_ms']) / 1000:,.0f}",
                     f"{r['autovacuum_worker_s']:,}",
                     f"{vt['cpu_s']:,.0f}" if vt else "lost", mib(vt["wal_bytes"]) if vt else "lost",
                     f"{(s1['wal_bytes'] - s0['wal_bytes']) / max(commits, 1):,.0f}",
                     f"{s1['cat_autovacuum_count'] - s0['cat_autovacuum_count']}"])
    print("### Growth and vacuum during the run\n")
    table(["Layout", "Commits (M)", "Heap MiB start", "Heap MiB end", "Index MiB start", "Index MiB end",
           "Heap MiB per M commits", "Index MiB per M commits", "Dead tuples end",
           "Autovacuums", "Autovacuum s", "Autoanalyzes", "Autoanalyze s", "Worker-seconds busy (of 1,800)",
           "Autovacuum CPU s (log)", "Autovacuum WAL MiB (log)", "WAL bytes/commit", "Catalog autovacuums"], rows)

    # per-table vacuum
    rows = []
    for L in "ab":
        av = (load(f"av-run-{N}-{L}.json") or {}).get(f"layout_{L}", {}).get("vacuum", {})
        for t, g in sorted(av.items()):
            if t.startswith("_"):
                continue
            rows.append([L.upper(), t, g["runs"], f"{g['elapsed_s']:.1f}", f"{g['cpu_s']:.1f}", f"{g['pages_scanned']:,}",
                         f"{g['tuples_removed']:,}", mib(g["wal_bytes"])])
    print("#### Autovacuum by table\n")
    table(["Layout", "Table", "Runs", "Elapsed s", "CPU s", "Pages scanned", "Tuples removed", "WAL MiB"], rows)

    # backend memory
    rows = []
    for L in "ab":
        bs = runs[L]["backends"]
        tot = [x["mem"]["total"] for x in bs]
        plans = [x["mem"]["plans"] for x in bs]
        cache = [x["mem"]["cache_ctx"] + x["mem"]["relcache_extra"] for x in bs]
        touched = [x["touched"] for x in bs]
        rows.append([L.upper(), f"{sum(touched) / len(touched):,.0f}", mib(sum(tot) / len(tot)), mib(max(tot)),
                     mib(sum(plans) / len(plans)), mib(sum(cache) / len(cache)),
                     f"{sum(x['mem']['plan_sources'] for x in bs) / len(bs):,.0f}", mib(sum(tot))])
    print("### Backend memory at end of run\n")
    table(["Layout", "Spaces touched per backend", "Mean backend MiB", "Max backend MiB", "Mean cached plans MiB",
           "Mean relcache MiB", "Prepared statements per backend", f"All {len(runs['a']['backends'])} backends MiB"], rows)

# ---- index density before and after
s0 = {L: load(f"stats0-{N}-{L}.json") for L in "ab"}
s1 = {L: load(f"stats1-{N}-{L}.json") for L in "ab"}
if all(s0.values()) and all(s1.values()):
    rows = []
    for name in sorted(s1["a"]["btree"]):
        r = [name]
        for L in "ab":
            x0, x1 = s0[L]["btree"].get(name), s1[L]["btree"].get(name)
            if not x0 or not x1:
                r += ["", "", "", ""]
                continue
            r += [mib(x0["bytes"]), mib(x1["bytes"]), f"{x0['avg_leaf_density']:.0f}", f"{x1['avg_leaf_density']:.0f}"]
        rows.append(r)
    print("### B-tree indexes: size and leaf density before and after the run\n")
    table(["Index", "A MiB before", "A MiB after", "A density % before", "A density % after",
           "B MiB before", "B MiB after", "B density % before", "B density % after"], rows)
    rows = []
    for name in sorted(s1["a"]["heap"]):
        r = [name]
        for L in "ab":
            h = s1[L]["heap"].get(name)
            r += [mib(h["table_len"]), f"{100 * (h['dead_tuple_len'] + h['free_space']) / max(h['table_len'], 1):.0f}"] if h else ["", ""]
        rows.append(r)
    print("### Heap after the run (dead + free space as % of table)\n")
    table(["Table", "A MiB", "A dead+free %", "B MiB", "B dead+free %"], rows)

# ---- plan cache
rows = []
for L in "ab":
    for p in ("cache", "none"):
        d = load(f"plancost-{N}-{L}-{p}.json")
        if not d:
            continue
        last = d["curve"][-1]["mem"]
        first = d["curve"][0]["mem"]
        rows.append([L.upper(), p, d["spaces"], ms(d["cold_p50_us"]), ms(d["cold_p99_us"]), ms(d["warm_p50_us"]),
                     ms(d["warm_p99_us"]), mib(first["total"]), mib(last["total"]), mib(last["plans"]),
                     f"{last['plan_sources']:,}"])
if rows:
    print("### Plan cache and relation cache, one connection touching every space\n")
    table(["Layout", "Statement cache", "Spaces", "Cold p50 ms", "Cold p99 ms", "Warm p50 ms", "Warm p99 ms",
           "Backend MiB at start", "Backend MiB at end", "Plans MiB", "Prepared statements"], rows)

# ---- retire 64
rows = []
for L, f in (("A drop", f"retire64-{N}-a.json"), ("B delete, one txn", f"retire64-{N}-b.json"),
             ("B delete, 5k batches", f"retire64-{N}-b-batched.json")):
    d = load(f)
    if not d:
        continue
    t = [x["retire_us"] for x in d["retired"]]
    w = [x["wal"] for x in d["retired"]]
    v = d.get("vacuum") or {}
    mid = d["after_retire"]["sample"]
    rows.append([L, len(t), ms(pctl(t, 0.5)), ms(pctl(t, 0.99)), kib(sum(w) / len(w)),
                 f"{mid['dead_tup']:,}", f"{mid['cat_dead_tup']:,}", v.get("vacuum_ms", ""),
                 mib(v.get("wal", 0)) if v else ""])
if rows:
    print("### Retiring a standard space (idle server, one at a time)\n")
    table(["Method", "Spaces", "p50 ms", "p99 ms", "WAL KiB per space", "Dead tuples after (layout tables)",
           "Dead catalog tuples after", "Manual VACUUM ms", "VACUUM WAL MiB"], rows)

# ---- big space
rows = []
for L in "ab":
    c = load(f"bigcreate-{N}-{L}.json")
    d = load(f"bigretire-{N}-{L}.json")
    d2 = load(f"bigretire2-{N}-{L}.json")
    rf = load(f"bigrefill-stats-{N}-{L}.json")
    if not d:
        continue
    x = d["retired"][0]
    v = d.get("vacuum") or {}
    idx = lambda s: sum(i["bytes"] for i in s["btree"].values())
    rows.append([L.upper(), d["mode"], ms(c["spaces"][0]["seed_us"]), ms(x["retire_us"]), mib(x["wal"]),
                 f"{d['after_retire']['sample']['dead_tup']:,}", v.get("vacuum_ms", ""), mib(v.get("wal", 0)),
                 mib(idx(d["before"])), mib(idx(d["after_vacuum"])), mib(idx(rf)) if rf else "",
                 ms(d2["retired"][0]["retire_us"]) if d2 else ""])
if rows:
    print("### Retiring a full-size shard (125,000 recipients, about 935,000 rows), idle server\n")
    table(["Layout", "Method", "Load ms", "Retire ms", "Retire WAL MiB", "Dead tuples after", "Manual VACUUM ms",
           "VACUUM WAL MiB", "B-tree MiB before", "B-tree MiB after vacuum", "B-tree MiB after refill",
           "Second retire ms"], rows)

# ---- retire under load
rows = []
for L in "ab":
    r = load(f"bigload-run-{N}-{L}.json")
    d = load(f"bigload-retire-{N}-{L}.json")
    if not r or not d:
        continue
    t0 = r["start_ms"]
    lo, hi = (d["start_ms"] - t0) / 1000, (d["end_ms"] - t0) / 1000
    during = [w for w in r["windows"] if w["t"] + 10 > lo and w["t"] < hi + 0.0]
    base = [w for w in r["windows"] if w["t"] + 10 <= lo and w["t"] >= 20]
    after = [w for w in r["windows"] if w["t"] >= hi]
    f = lambda ws, k: max((w[k] for w in ws), default=0)
    g = lambda ws, k: sum(w[k] for w in ws) / max(len(ws), 1)
    rows.append([L.upper(), d["mode"], f"{(d['end_ms'] - d['start_ms']) / 1000:.1f}", mib(d["retired"][0]["wal"]),
                 ms(g(base, "commit_p99")), ms(f(during, "commit_p99")), ms(f(during, "commit_max")), ms(f(after, "commit_p99")),
                 f"{g(base, 'commits') / 10:,.0f}", f"{g(during, 'commits') / 10:,.0f}"])
if rows:
    print("### Retiring a full-size shard under load\n")
    table(["Layout", "Method", "Retire s", "Retire WAL MiB", "Commit p99 ms before (mean of windows)",
           "Worst window commit p99 ms during", "Max commit ms during", "Worst window commit p99 ms after",
           "Commits/s before", "Commits/s during"], rows)

# ---- churn
rows = []
for L in "ab":
    r = load(f"churn-{N}-{L}.json")
    if not r:
        continue
    o = r["ops"]
    rows.append([L.upper(), r["retire_mode"], o["retire_space"]["n"], ms(o["retire_space"]["p50_us"]), ms(o["retire_space"]["p99_us"]),
                 ms(o["create_space"]["p50_us"]), ms(o["create_space"]["p99_us"]), ms(o["seed_space"]["p50_us"]),
                 f"{r['commits_per_s']:,.0f}", ms(o["commit_start"]["p99_us"]), ms(o["claim_instances"]["p99_us"]),
                 ms(o["first_touch_claim"]["p99_us"]), r["stale"], r["errors"]])
if rows:
    print("### Space churn under load (retire one space and create one every 2 s)\n")
    table(["Layout", "Retire", "Cycles", "Retire p50 ms", "Retire p99 ms", "Create p50 ms", "Create p99 ms",
           "Seed p50 ms", "Commits/s", "Commit start p99 ms", "Claim p99 ms", "First-touch claim p99 ms",
           "Stale-space errors", "Other errors"], rows)

# ---- later runs and ablations (same databases, later in the sequence)
ABL = [("diag", "Repeat, no size sampling", "cache"), ("perf", "Repeat (A only)", "cache"),
       ("noprep", "No statement cache", "none"), ("durable", "`synchronous_commit=on`", "cache"),
       ("tuned", "Autovacuum 6 workers, cost limit 2000", "cache"),
       ("btreegin", "B: GIN on (space_id, await_keys)", "cache"), ("seqscan", "B: sequential scans allowed", "cache")]
rows = []
for key, label, _ in ABL:
    for L in "ab":
        d = load(f"{key}-{N}-{L}.json")
        if not d:
            continue
        o = d["ops"]
        s0, s1 = d["samples"][0], d["samples"][-1]
        rw = sum(v for k, v in d.get("retry_reasons", {}).items() if "read/write dependencies" in k)
        stalls = sum(1 for w in d["windows"] if w["commit_max"] > 5e6)
        rows.append([label, L.upper(), d["secs"], f"{d['commits_per_s']:,.0f}", ms(o["commit_start"]["p50_us"]),
                     ms(o["commit_start"]["p99_us"]), ms(o["commit_start"]["p999_us"]), ms(o["claim_instances"]["p99_us"]),
                     stalls, f"{s1['autovacuum_count'] - s0['autovacuum_count']:,}",
                     f"{s1['autoanalyze_count'] - s0['autoanalyze_count']:,}", f"{rw:,}",
                     mib(sum(b["mem"]["total"] for b in d["backends"]) / len(d["backends"]))])
if rows:
    print("### Later runs and ablations\n")
    table(["Run", "Layout", "s", "Commits/s", "Start commit p50 ms", "p99 ms", "p99.9 ms", "Claim p99 ms",
           "10 s windows with a commit over 5 s", "Autovacuums", "Autoanalyzes", "SSI rw-conflict retries",
           "Mean backend MiB"], rows)
