#!/usr/bin/env python3
"""Queue throughput through the `fireweed` command (Turso-queue plan §3.8,
gates B1, B2 and B5). Prints one CSV row; --header prints the header.

Fills a queue with --items items in inserts of 1,000 (B1). Then --workers
concurrent workers each claim --batch items and settle them `complete` with
one audit row per item in the same program, until the queue is empty (B2).
Every program is `tracked`; with --claims durable, claims are `durable` and
wait for the log to ship (B5).

--config is a backend config for `fireweed` (see scripts/perf/configs) in
which $dir is a fresh directory for this run, removed afterwards, and other
${NAME}s come from --set NAME=VALUE or the environment. Latencies are the
executor's time for each claim and settle program.

    queue.py --fireweed target/release/fireweed --config configs/turso.yaml \
        [--set NAME=VALUE]... [--items 20000] [--batch 100] [--workers 1] \
        [--payload 200] [--claims tracked|durable]
"""

import argparse
import asyncio
import datetime
import itertools
import json
import math
import os
import pathlib
import shutil
import string
import sys
import tempfile
import time

HEADER = (
    "config,claims,items,batch,workers,fill_s,pass_s,items_per_s,"
    "claim_p50_ms,claim_p99_ms,settle_p50_ms,settle_p99_ms"
)

SCHEMA = {
    "version": 1,
    "queues": {
        "work": {
            "max_attempts": "unlimited",
            "fields": {"campaign": {"type": "text", "index": True}},
        }
    },
    "tables": {
        "audit": {
            "sequenced": True,
            "fields": {"item": {"type": "int"}, "step": {"type": "text"}},
        }
    },
}


class Fireweed:
    """A running `fireweed` with requests matched to responses by id."""

    def __init__(self, proc, space):
        self.proc, self.space = proc, space
        self.ids = itertools.count()
        self.waiting = {}
        self.reader = asyncio.create_task(self.read())

    async def read(self):
        async for line in self.proc.stdout:
            r = json.loads(line)
            self.waiting.pop(r["id"]).set_result(r)
        for f in self.waiting.values():
            f.set_exception(RuntimeError("fireweed exited"))

    async def call(self, op, **args):
        i = next(self.ids)
        self.waiting[i] = asyncio.get_running_loop().create_future()
        req = {"id": i, "op": op, "tenant": "perf", "space": self.space, **args}
        self.proc.stdin.write(json.dumps(req).encode() + b"\n")
        await self.proc.stdin.drain()
        r = await self.waiting[i]
        if "error" in r:
            sys.exit(f"queue.py: {op}: {r['error']}")
        return r

    async def execute(self, statements, durability="tracked"):
        """Runs a program; returns its results and the executor's time in µs."""
        program = {
            "request_id": f"r{next(self.ids)}",
            "issued_at": datetime.datetime.now(datetime.UTC).isoformat(),
            "statements": statements,
            "durability": durability,
        }
        r = await self.call("execute", program=program)
        if r["ok"]["status"] != "committed":
            sys.exit(f"queue.py: rejected: {r['ok'].get('rejected')}")
        return r["ok"]["results"], r["us"]


async def worker(fw, a, claim_us, settle_us):
    """Claims and settles until the queue is empty; returns items settled."""
    done = 0
    claim = {"claim": {"from": "work", "limit": a.batch, "lease": "5m", "worker": "w"}}
    while True:
        results, us = await fw.execute([claim], a.claims)
        claim_us.append(us)
        items = results[0]
        if not items:
            return done
        refs = [{"id": i["id"], "token": i["token"]} for i in items]
        audit = [{"item": i["id"], "step": "done"} for i in items]
        _, us = await fw.execute([
            {"settle": {"queue": "work", "outcome": "complete", "items": refs, "require_all": True}},
            {"insert": {"into": "audit", "rows": audit}},
        ])
        settle_us.append(us)
        done += len(items)


def pct(v, p):
    v = sorted(v)
    return v[max(1, math.ceil(len(v) * p)) - 1] / 1000


async def measure(a, config):
    space = f"perf_{os.getpid()}_{int(time.time())}"
    proc = await asyncio.create_subprocess_exec(
        a.fireweed, "--config", config,
        stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE, limit=1 << 26,
    )
    fw = Fireweed(proc, space)
    await fw.call("apply_schema", schema=SCHEMA)

    t0 = time.perf_counter()
    pad = "x" * a.payload
    for start in range(0, a.items, 1000):
        rows = [
            {"key": f"k{i}", "priority": i % 10, "campaign": f"c{i % 50}", "body": {"pad": pad}}
            for i in range(start, min(a.items, start + 1000))
        ]
        await fw.execute([{"insert": {"into": "work", "rows": rows}}])
    fill = time.perf_counter() - t0

    t1 = time.perf_counter()
    claim_us, settle_us = [], []
    done = await asyncio.gather(*(worker(fw, a, claim_us, settle_us) for _ in range(a.workers)))
    passed = time.perf_counter() - t1
    if sum(done) != a.items:
        sys.exit(f"queue.py: settled {sum(done)} of {a.items} items")

    proc.stdin.close()
    if await proc.wait() != 0:
        sys.exit("queue.py: fireweed failed")
    return (
        f"{a.claims},{a.items},{a.batch},{a.workers},{fill:.2f},{passed:.2f},"
        f"{a.items / passed:.0f},{pct(claim_us, 0.5):.2f},{pct(claim_us, 0.99):.2f},"
        f"{pct(settle_us, 0.5):.2f},{pct(settle_us, 0.99):.2f}"
    )


def main():
    p = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    p.add_argument("--header", action="store_true")
    p.add_argument("--fireweed", default="fireweed")
    p.add_argument("--config")
    p.add_argument("--set", action="append", default=[], metavar="NAME=VALUE")
    p.add_argument("--items", type=int, default=20_000)
    p.add_argument("--batch", type=int, default=100)
    p.add_argument("--workers", type=int, default=1)
    p.add_argument("--payload", type=int, default=200)
    p.add_argument("--claims", choices=["tracked", "durable"], default="tracked")
    a = p.parse_args()
    if a.header:
        print(HEADER)
        return
    if not a.config:
        p.error("--config is required")

    sets = dict(s.split("=", 1) for s in a.set)
    label = " ".join([pathlib.Path(a.config).stem, *a.set])
    run_dir = tempfile.mkdtemp(prefix="fw-perf-")
    try:
        text = pathlib.Path(a.config).read_text()
        text = string.Template(text).substitute({**os.environ, **sets, "dir": run_dir})
        config = pathlib.Path(run_dir, "config.yaml")
        config.write_text(text)
        print(f"{label}," + asyncio.run(measure(a, str(config))), flush=True)
    finally:
        shutil.rmtree(run_dir, ignore_errors=True)


if __name__ == "__main__":
    main()
