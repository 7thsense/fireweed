#!/usr/bin/env python3
"""§3.8 gates B3 (indexed bulk-change), B4 (claim latency during B3),
P3 (steady-state claim latency), and B6 (multi-space idle cost & epoch
takeover) through the `fireweed` CLI, printing CSV rows like `queue.py`.

Examples:
    scripts/perf/gates.py --gate b34 --fireweed target/release/fireweed \
        --config scripts/perf/configs/turso.yaml --items 20000 --chunk 1000
    scripts/perf/gates.py --gate p3 --fireweed target/release/fireweed \
        --config scripts/perf/configs/turso.yaml --items 20000 --claims 200
    scripts/perf/gates.py --gate b6 --fireweed target/release/fireweed \
        --config scripts/perf/configs/turso-ship.yaml --set SHIP_MS=10 --set PUT_DELAY_MS=0 \
        --spaces 64 --items-per-space 500
"""

import argparse
import asyncio
import datetime
import itertools
import json
import math
import os
import pathlib
import resource
import shutil
import string
import subprocess
import sys
import tempfile
import time

HEADER = "gate,config,items,spaces,chunk,duration_s,rate_per_s,p50_ms,p99_ms,extra,status"

KNOB_DEFAULTS = {"DURABLE_WAIT_MS": "10000", "SHIP_MS": "10", "PUT_DELAY_MS": "0"}

SCHEMA = {
    "version": 1,
    "queues": {
        "work": {
            "max_attempts": "unlimited",
            "fields": {
                "campaign": {"type": "text", "index": True},
                "step": {"type": "int"},
            },
        }
    },
}


class Fireweed:
    def __init__(self, proc):
        self.proc = proc
        self.ids = itertools.count()
        self.waiting = {}
        self.reader = asyncio.create_task(self.read())

    async def read(self):
        async for line in self.proc.stdout:
            r = json.loads(line)
            self.waiting.pop(r["id"]).set_result(r)
        for f in self.waiting.values():
            f.set_exception(RuntimeError("fireweed exited"))

    async def call(self, op, space, **args):
        i = next(self.ids)
        fut = asyncio.get_running_loop().create_future()
        self.waiting[i] = fut
        req = {"id": i, "op": op, "tenant": "perf", "space": space, **args}
        self.proc.stdin.write(json.dumps(req).encode() + b"\n")
        await self.proc.stdin.drain()
        r = await fut
        if "error" in r:
            raise RuntimeError(f"{op}: {r['error']}")
        return r

    async def execute(self, space, statements, durability="tracked"):
        prog = {
            "request_id": f"g{next(self.ids)}",
            "issued_at": datetime.datetime.now(datetime.UTC).isoformat(),
            "statements": statements,
            "durability": durability,
        }
        r = await self.call("execute", space, program=prog)
        if r["ok"]["status"] != "committed":
            raise RuntimeError(f"rejected: {r['ok'].get('rejected')}")
        return r["ok"]["results"], r["us"]


def pct(v, p):
    if not v:
        return 0.0
    v = sorted(v)
    return v[max(1, math.ceil(len(v) * p)) - 1] / 1000


def rss_mb(pid):
    """Best-effort resident set size in MiB for `pid` (Linux /proc or macOS ps)."""
    statm = pathlib.Path(f"/proc/{pid}/status")
    if statm.exists():
        for line in statm.read_text().splitlines():
            if line.startswith("VmRSS:"):
                return int(line.split()[1]) / 1024.0
    try:
        out = subprocess.check_output(["ps", "-o", "rss=", "-p", str(pid)], text=True).strip()
        return int(out) / 1024.0 if out else 0.0
    except Exception:
        div = 1024.0 * 1024.0 if sys.platform == "darwin" else 1024.0
        return resource.getrusage(resource.RUSAGE_CHILDREN).ru_maxrss / div


def render_config(template_path, run_dir, sets, extra=None):
    text = pathlib.Path(template_path).read_text()
    subs = {**KNOB_DEFAULTS, **os.environ, **sets, "dir": run_dir}
    if extra:
        subs.update(extra)
    rendered = string.Template(text).substitute(subs)
    out = pathlib.Path(run_dir, f"config-{time.time_ns()}.yaml")
    out.write_text(rendered)
    return str(out)


async def seed_space(fw, space, items, payload):
    await fw.call("apply_schema", space, schema=SCHEMA)
    pad = "x" * payload
    for start in range(0, items, 1000):
        # 10% of items belong to campaign `target` (for B3), the rest to `other`.
        rows = [
            {
                "key": f"k{i}",
                "priority": i % 10,
                "campaign": "target" if i % 10 == 0 else "other",
                "step": 0,
                "body": {"pad": pad},
            }
            for i in range(start, min(items, start + 1000))
        ]
        await fw.execute(space, [{"insert": {"into": "work", "rows": rows}}])


async def run_b34(a, label, cfg_path):
    proc = await asyncio.create_subprocess_exec(
        a.fireweed, "--config", cfg_path,
        stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE, limit=1 << 26,
    )
    fw = Fireweed(proc)
    space = f"b34_{os.getpid()}"
    await seed_space(fw, space, a.items, a.payload)

    stop = asyncio.Event()
    claim_us = []

    async def claim_loop():
        while not stop.is_set():
            res, us = await fw.execute(
                space,
                [{"claim": {"from": "work", "limit": 10, "lease": "1m", "worker": "b4"}}],
            )
            claim_us.append(us)
            items = res[0]
            if items:
                refs = [{"id": it["id"], "token": it["token"]} for it in items]
                await fw.execute(
                    space,
                    [{"settle": {"queue": "work", "outcome": "release", "items": refs}}],
                )

    b4_task = asyncio.create_task(claim_loop())
    t0 = time.perf_counter()
    after = None
    updated = 0
    steps = 0
    while True:
        pred = {"eq": ["campaign", "target"]}
        if after is not None:
            pred = {"and": [pred, {"gt": ["id", after]}]}
        res, _ = await fw.execute(
            space,
            [{
                "update": {
                    "target": "work",
                    "where": pred,
                    "set": {"step": 1},
                    "limit": a.chunk,
                    "on_limit": "step",
                    "leased": "preserve",
                }
            }],
        )
        out = res[0]
        updated += out["matched"]
        steps += 1
        if not out.get("more"):
            break
        after = out["last"]
    b3_s = time.perf_counter() - t0
    stop.set()
    await b4_task

    proc.stdin.close()
    await proc.wait()
    print(
        f"b3,{label},{updated},1,{a.chunk},{b3_s:.3f},{updated / max(b3_s, 1e-6):.0f},"
        f"0.00,0.00,steps={steps},ok"
    )
    print(
        f"b4,{label},{len(claim_us)},1,{a.chunk},{b3_s:.3f},{len(claim_us) / max(b3_s, 1e-6):.0f},"
        f"{pct(claim_us, 0.5):.2f},{pct(claim_us, 0.99):.2f},claims={len(claim_us)},ok"
    )


async def run_p3(a, label, cfg_path):
    proc = await asyncio.create_subprocess_exec(
        a.fireweed, "--config", cfg_path,
        stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE, limit=1 << 26,
    )
    fw = Fireweed(proc)
    space = f"p3_{os.getpid()}"
    await seed_space(fw, space, a.items, a.payload)

    claim_us = []
    t0 = time.perf_counter()
    for _ in range(a.claims):
        res, us = await fw.execute(
            space,
            [{"claim": {"from": "work", "limit": a.batch, "lease": "1m", "worker": "p3"}}],
        )
        claim_us.append(us)
        items = res[0]
        if items:
            refs = [{"id": it["id"], "token": it["token"]} for it in items]
            await fw.execute(
                space,
                [{"settle": {"queue": "work", "outcome": "release", "items": refs}}],
            )
    dur = time.perf_counter() - t0
    proc.stdin.close()
    await proc.wait()
    print(
        f"p3,{label},{a.items},1,{a.batch},{dur:.3f},{len(claim_us) / max(dur, 1e-6):.0f},"
        f"{pct(claim_us, 0.5):.2f},{pct(claim_us, 0.99):.2f},claims={len(claim_us)},ok"
    )


async def run_b6(a, label, template_path, run_dir, sets):
    # Phase 1: open N spaces, seed them, measure RSS per idle space.
    cfg1 = render_config(template_path, run_dir, sets)
    proc1 = await asyncio.create_subprocess_exec(
        a.fireweed, "--config", cfg1,
        stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE, limit=1 << 26,
    )
    fw1 = Fireweed(proc1)
    spaces = [f"b6_{os.getpid()}_{i}" for i in range(a.spaces)]
    t0 = time.perf_counter()
    await asyncio.gather(*(seed_space(fw1, sp, a.items_per_space, a.payload) for sp in spaces))
    seed_s = time.perf_counter() - t0
    mem_mb = rss_mb(proc1.pid)
    mb_per_space = mem_mb / max(a.spaces, 1)
    proc1.stdin.close()
    await proc1.wait()

    print(
        f"b6-idle,{label},{a.spaces * a.items_per_space},{a.spaces},0,{seed_s:.3f},"
        f"{a.spaces / max(seed_s, 1e-6):.1f},0.00,0.00,"
        f"rss_mb={mem_mb:.1f};mb_per_space={mb_per_space:.2f},ok"
    )

    # Phase 2: if the config ships a log, measure takeover/restore of space 0 at epoch 2 on a fresh local dir.
    cfg1_text = pathlib.Path(cfg1).read_text()
    if "ship:" in cfg1_text:
        takeover_dir = pathlib.Path(run_dir, "takeover")
        takeover_dir.mkdir(parents=True, exist_ok=True)
        # Keep the same log directory, bump epoch 1 -> 2, and use a fresh db dir.
        new_text = cfg1_text.replace(f"dir: {run_dir}/db", f"dir: {takeover_dir}/db")
        new_text = new_text.replace("epoch: 1", "epoch: 2")
        cfg2 = pathlib.Path(run_dir, "config-takeover.yaml")
        cfg2.write_text(new_text)
        proc2 = await asyncio.create_subprocess_exec(
            a.fireweed, "--config", str(cfg2),
            stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE, limit=1 << 26,
        )
        fw2 = Fireweed(proc2)
        t1 = time.perf_counter()
        await fw2.execute(
            spaces[0],
            [{"select": {"from": "work", "where": {"eq": ["key", "k0"]}, "fields": ["id"], "limit": 1}}],
        )
        takeover_s = time.perf_counter() - t1
        proc2.stdin.close()
        await proc2.wait()
        print(
            f"b6-takeover,{label},{a.items_per_space},1,0,{takeover_s:.3f},"
            f"{a.items_per_space / max(takeover_s, 1e-6):.0f},{takeover_s * 1000:.2f},"
            f"{takeover_s * 1000:.2f},epoch=2,ok"
        )


def main():
    p = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    p.add_argument("--header", action="store_true")
    p.add_argument("--gate", choices=["b34", "p3", "b6", "all"], default="all")
    p.add_argument("--fireweed", default="fireweed")
    p.add_argument("--config")
    p.add_argument("--set", action="append", default=[], metavar="NAME=VALUE")
    p.add_argument("--items", type=int, default=20_000)
    p.add_argument("--chunk", type=int, default=1000)
    p.add_argument("--batch", type=int, default=100)
    p.add_argument("--claims", type=int, default=200)
    p.add_argument("--spaces", type=int, default=32)
    p.add_argument("--items-per-space", type=int, default=500)
    p.add_argument("--payload", type=int, default=400)
    a = p.parse_args()
    if a.header:
        print(HEADER)
        return
    if not a.config:
        p.error("--config is required")
    sets = dict(s.split("=", 1) for s in a.set)
    label = " ".join([pathlib.Path(a.config).stem, *a.set])
    run_dir = tempfile.mkdtemp(prefix="fw-gates-")
    try:
        cfg_path = render_config(a.config, run_dir, sets)
        if a.gate in ("b34", "all"):
            asyncio.run(run_b34(a, label, cfg_path))
        if a.gate in ("p3", "all"):
            asyncio.run(run_p3(a, label, cfg_path))
        if a.gate in ("b6", "all"):
            asyncio.run(run_b6(a, label, a.config, run_dir, sets))
    finally:
        shutil.rmtree(run_dir, ignore_errors=True)


if __name__ == "__main__":
    main()
