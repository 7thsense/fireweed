#!/usr/bin/env python3
"""Summarise autovacuum and autoanalyze runs from PostgreSQL's log.

Reads `docker logs -t <container>` output (log_autovacuum_min_duration = 0)
on stdin and prints JSON totals per database and per table name (summed
over schemas, so layout A's per-space tables group with layout B's shared
ones). Optional arguments: start and end as epoch milliseconds.

    docker logs -t fw-layout-pg 2>&1 | python3 avlog.py START_MS END_MS
"""
import json
import re
import sys
from datetime import datetime, timezone

start = int(sys.argv[1]) if len(sys.argv) > 1 else 0
end = int(sys.argv[2]) if len(sys.argv) > 2 else 1 << 62

head = re.compile(r'^(\S+)\s.*automatic (vacuum|analyze) of table "([^".]+)\.([^".]+)\.([^"]+)"(?:: index scans: (\d+))?')
ts_re = re.compile(r'^(\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d+)')
num = lambda p, s: float(m.group(1)) if (m := re.search(p, s)) else 0.0

out = {}
cur = None


def flush():
    global cur
    if cur is None:
        return
    db, kind, table = cur["db"], cur["kind"], cur["table"]
    if start <= cur["at"] <= end:
        g = out.setdefault(db, {}).setdefault(kind, {}).setdefault(
            table, {"runs": 0, "elapsed_s": 0.0, "cpu_s": 0.0, "wal_bytes": 0, "pages_scanned": 0,
                    "index_scans": 0, "tuples_removed": 0})
        g["runs"] += 1
        g["elapsed_s"] += cur["elapsed"]
        g["cpu_s"] += cur["cpu"]
        g["wal_bytes"] += cur["wal"]
        g["pages_scanned"] += cur["pages"]
        g["index_scans"] += cur["iscans"]
        g["tuples_removed"] += cur["removed"]
    cur = None


def epoch_ms(s):
    s = s[:26]  # microseconds
    # docker logs -t prints UTC.
    t = datetime.strptime(s, "%Y-%m-%dT%H:%M:%S.%f").replace(tzinfo=timezone.utc)
    return int(t.timestamp() * 1000)


for line in sys.stdin:
    m = head.search(line)
    if m:
        flush()
        tsm = ts_re.match(line)
        cur = {"at": epoch_ms(tsm.group(1)) if tsm else 0, "kind": m.group(2), "db": m.group(3),
               "table": m.group(5), "iscans": int(m.group(6) or 0), "elapsed": 0.0, "cpu": 0.0,
               "wal": 0, "pages": 0, "removed": 0}
        continue
    if cur is None:
        continue
    if "system usage:" in line:
        cur["elapsed"] = num(r"elapsed: ([\d.]+) s", line)
        cur["cpu"] = num(r"user: ([\d.]+) s", line) + num(r"system: ([\d.]+) s", line)
        flush()
    elif "WAL usage:" in line:
        cur["wal"] = int(num(r"(\d+) bytes", line))
    elif "pages:" in line and "scanned" in line:
        cur["pages"] = int(num(r"(\d+) scanned", line))
    elif "tuples:" in line:
        cur["removed"] = int(num(r"(\d+) removed", line))
flush()

for db, kinds in out.items():
    for kind, tables in kinds.items():
        tot = {k: 0 for k in ("runs", "elapsed_s", "cpu_s", "wal_bytes", "pages_scanned", "index_scans", "tuples_removed")}
        for g in tables.values():
            for k in tot:
                tot[k] += g[k]
        tables["_total"] = tot
print(json.dumps(out, indent=1, sort_keys=True))
