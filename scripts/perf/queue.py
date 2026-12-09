#!/usr/bin/env python3
"""Queue throughput through the `fireweed` command (Turso-queue plan §3.8,
gates B1, B2 and B5). Prints one CSV row; --header prints the header.

Fills a queue with --items items in inserts of 1,000 (B1). Then --workers
concurrent workers each claim --batch items and settle them `complete` with
one audit row per item in the same program, until the queue is empty (B2).
Every program is `tracked`; with --claims durable, claims are `durable` and
wait for the log to ship (B5). The durability each claim reached comes back in
the response. A durable run in which any claim reached less than `durable` or
failed (for example `DurabilityPending` after `durable_wait_ms`) prints its row
with status `failed` and exits 1, and so does a run that settles fewer items
than it filled. Use 4 or more workers for durable runs (the default): one
worker measures claim latency, not throughput.

Payloads follow the §3.8 gate: an item body of --payload bytes (default 400,
Snorri's state head) and an audit row with --audit-payload bytes of detail
(default 1024). `--payload 200 --audit-payload 0` reproduces older runs.

--config is a backend config for `fireweed` (see scripts/perf/configs) in
which $dir is a fresh directory for this run, removed afterwards, and other
${NAME}s come from --set NAME=VALUE or the environment. Latencies are the
executor's time for each claim and settle program.

    queue.py --fireweed target/release/fireweed --config configs/turso.yaml \
        [--set NAME=VALUE]... [--items 20000] [--batch 100] [--workers 1|4] \
        [--payload 400] [--audit-payload 1024] [--claims tracked|durable]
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

# New columns are appended: a bench wrapper parses rows by position.
HEADER = (
    "config,claims,items,batch,workers,fill_s,pass_s,items_per_s,"
    "claim_p50_ms,claim_p99_ms,settle_p50_ms,settle_p99_ms,"
    "claim_programs,durable_claims,downgraded_claims,claim_errors,"
    "payload_bytes,audit_payload_bytes,status,spaces,fill_items_per_s,"
    "db_bytes_per_item,ship_bytes_per_item,bytes_per_item"
)

# Defaults for ${NAME}s that only some configs use, so the others needn't set them.
KNOB_DEFAULTS = {"DURABLE_WAIT_MS": "10000"}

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
            "fields": {
                "item": {"type": "int"},
                "step": {"type": "text"},
                "detail": {"type": "text"},
            },
        }
    },
}


class ProgramError(Exception):
    pass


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

    async def call(self, op, space=None, **args):
        i = next(self.ids)
        fut = asyncio.get_running_loop().create_future()
        self.waiting[i] = fut
        req = {"id": i, "op": op, "tenant": "perf", "space": space or self.space, **args}
        self.proc.stdin.write(json.dumps(req).encode() + b"\n")
        await self.proc.stdin.drain()
        r = await fut
        if "error" in r:
            raise ProgramError(f"{op}: {r['error']}")
        return r

    async def execute(self, statements, durability="tracked", space=None):
        """Runs a program; returns its results, the executor's time in µs and
        the durability it reached."""
        program = {
            "request_id": f"r{next(self.ids)}",
            "issued_at": datetime.datetime.now(datetime.UTC).isoformat(),
            "statements": statements,
            "durability": durability,
        }
        r = await self.call("execute", space=space, program=program)
        if r["ok"]["status"] != "committed":
            raise ProgramError(f"rejected: {r['ok'].get('rejected')}")
        return r["ok"]["results"], r["us"], r["ok"].get("durability")


class Claims:
    """What the claim programs reached, across workers."""

    def __init__(self):
        self.us, self.programs, self.durable = [], 0, 0
        self.downgraded, self.errors, self.first_problem = 0, 0, None

    def problem(self, msg):
        self.first_problem = self.first_problem or msg


async def worker(fw, a, claims, settle_us, space):
    """Claims and settles until the queue is empty; returns items settled. A
    durable claim that errors or reaches less than `durable` ends the worker."""
    done = 0
    claim = {"claim": {"from": "work", "limit": a.batch, "lease": "5m", "worker": "w"}}
    detail = "d" * a.audit_payload
    while True:
        claims.programs += 1
        try:
            results, us, reached = await fw.execute([claim], a.claims, space=space)
        except ProgramError as e:
            claims.errors += 1
            claims.problem(f"claim failed: {e}")
            return done
        claims.us.append(us)
        if reached == "durable":
            claims.durable += 1
        if reached != a.claims:
            claims.downgraded += 1
            claims.problem(f"claim asked for {a.claims}, reached {reached}")
            if a.claims == "durable":
                return done
        items = results[0]
        if not items:
            return done
        refs = [{"id": i["id"], "token": i["token"]} for i in items]
        audit = [{"item": i["id"], "step": "done"} for i in items]
        if a.audit_payload:
            for row in audit:
                row["detail"] = detail
        try:
            _, us, _ = await fw.execute([
                {"settle": {"queue": "work", "outcome": "complete", "items": refs, "require_all": True}},
                {"insert": {"into": "audit", "rows": audit}},
            ], space=space)
        except ProgramError as e:
            sys.exit(f"queue.py: settle: {e}")
        settle_us.append(us)
        done += len(items)


def pct(v, p):
    if not v:
        return 0.0
    v = sorted(v)
    return v[max(1, math.ceil(len(v) * p)) - 1] / 1000


async def fill_space(fw, space, count, payload):
    pad = "x" * payload
    for start in range(0, count, 1000):
        rows = [
            {"key": f"k{i}", "priority": i % 10, "campaign": f"c{i % 50}", "body": {"pad": pad}}
            for i in range(start, min(count, start + 1000))
        ]
        try:
            await fw.execute([{"insert": {"into": "work", "rows": rows}}], space=space)
        except ProgramError as e:
            sys.exit(f"queue.py: fill ({space}): {e}")


def proc_write_bytes(pid):
    """Total bytes written by `pid` from Linux /proc/<pid>/io (`wchar`), or None."""
    p = pathlib.Path(f"/proc/{pid}/io")
    if not p.exists():
        return None
    try:
        for line in p.read_text().splitlines():
            if line.startswith("wchar:"):
                return int(line.split()[1])
    except OSError:
        return None
    return None


def dir_bytes(path):
    p = pathlib.Path(path)
    if not p.exists():
        return 0
    return sum(f.stat().st_size for f in p.rglob("*") if f.is_file())


async def measure(a, config, run_dir):
    """Returns the problems found and the CSV row (without its config label)."""
    prefix = f"perf_{os.getpid()}_{int(time.time())}"
    spaces = [f"{prefix}_{s}" for s in range(a.spaces)]
    proc = await asyncio.create_subprocess_exec(
        a.fireweed, "--config", config,
        stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE, limit=1 << 26,
    )
    fw = Fireweed(proc, spaces[0])
    try:
        await asyncio.gather(*(fw.call("apply_schema", space=sp, schema=SCHEMA) for sp in spaces))
    except ProgramError as e:
        sys.exit(f"queue.py: {e}")

    base, rem = divmod(a.items, a.spaces)
    counts = [base + (1 if idx < rem else 0) for idx in range(a.spaces)]

    t0 = time.perf_counter()
    await asyncio.gather(*(fill_space(fw, sp, n, a.payload) for sp, n in zip(spaces, counts) if n > 0))
    fill = time.perf_counter() - t0

    t1 = time.perf_counter()
    claims, settle_us = Claims(), []
    tasks = [
        worker(fw, a, claims, settle_us, sp)
        for sp, n in zip(spaces, counts)
        if n > 0
        for _ in range(a.workers)
    ]
    done = await asyncio.gather(*tasks)
    passed = time.perf_counter() - t1

    problems = []
    if a.claims == "durable" and (claims.downgraded or claims.errors):
        problems.append(
            f"{claims.downgraded} of {claims.programs} durable claims downgraded and "
            f"{claims.errors} errored; first: {claims.first_problem}"
        )
    elif claims.errors:
        problems.append(f"{claims.errors} claims errored; first: {claims.first_problem}")
    if sum(done) != a.items:
        problems.append(f"settled {sum(done)} of {a.items} items")

    wchar = proc_write_bytes(proc.pid)
    proc.stdin.close()
    code = await proc.wait()
    if code != 0:
        problems.append(f"fireweed exited with status {code}")
    db_b = dir_bytes(pathlib.Path(run_dir, "db"))
    ship_b = dir_bytes(pathlib.Path(run_dir, "log"))
    total_b = wchar if wchar is not None else (db_b + ship_b)
    n = max(1, a.items)
    return problems, (
        f"{a.claims},{a.items},{a.batch},{a.workers},{fill:.2f},{passed:.2f},"
        f"{a.items / passed:.0f},{pct(claims.us, 0.5):.2f},{pct(claims.us, 0.99):.2f},"
        f"{pct(settle_us, 0.5):.2f},{pct(settle_us, 0.99):.2f},"
        f"{claims.programs},{claims.durable},{claims.downgraded},{claims.errors},"
        f"{a.payload},{a.audit_payload},{'failed' if problems else 'ok'},"
        f"{a.spaces},{a.items / fill:.0f},"
        f"{db_b / n:.0f},{ship_b / n:.0f},{total_b / n:.0f}"
    )


def parse_spaces(raw):
    if raw == "auto":
        return max(1, os.cpu_count() or 1)
    n = int(raw)
    if n < 1:
        raise argparse.ArgumentTypeError("--spaces must be >= 1 or 'auto'")
    return n


def main():
    p = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    p.add_argument("--header", action="store_true")
    p.add_argument("--fireweed", default="fireweed")
    p.add_argument("--config")
    p.add_argument("--set", action="append", default=[], metavar="NAME=VALUE")
    p.add_argument("--items", type=int, default=20_000)
    p.add_argument("--spaces", type=parse_spaces, default=1,
                   help="spread items across N spaces in parallel (or 'auto' for one per core)")
    p.add_argument("--batch", type=int, default=100)
    p.add_argument("--workers", type=int, default=None,
                   help="default 1 for tracked claims, 4 for durable")
    p.add_argument("--payload", type=int, default=400,
                   help="item body bytes (the gate: about 400)")
    p.add_argument("--audit-payload", type=int, default=1024,
                   help="audit row detail bytes (the gate: about 1 KB); 0 for none")
    p.add_argument("--claims", choices=["tracked", "durable"], default="tracked")
    a = p.parse_args()
    if a.header:
        print(HEADER)
        return
    if not a.config:
        p.error("--config is required")
    if a.workers is None:
        a.workers = 4 if a.claims == "durable" else 1
    if a.claims == "durable" and a.workers < 4:
        print(f"queue.py: warning: durable claims with {a.workers} worker(s) measure "
              "latency, not throughput; B5 needs 4 or more", file=sys.stderr)

    sets = dict(s.split("=", 1) for s in a.set)
    label = " ".join([pathlib.Path(a.config).stem, *a.set])
    run_dir = tempfile.mkdtemp(prefix="fw-perf-")
    try:
        text = pathlib.Path(a.config).read_text()
        text = string.Template(text).substitute(
            {**KNOB_DEFAULTS, **os.environ, **sets, "dir": run_dir}
        )
        config = pathlib.Path(run_dir, "config.yaml")
        config.write_text(text)
        problems, row = asyncio.run(measure(a, str(config), run_dir))
        print(f"{label},{row}", flush=True)
        if problems:
            sys.exit("queue.py: FAILED: " + "; ".join(problems))
    finally:
        shutil.rmtree(run_dir, ignore_errors=True)


if __name__ == "__main__":
    main()
