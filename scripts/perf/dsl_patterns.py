#!/usr/bin/env python3
"""Measure latency and throughput for the core API-008 DSL example patterns.

Drives the `fireweed` CLI over stdin/stdout using the microsite's shared
`schema.yaml` so every figure on the microsite's Performance and Examples
pages is directly reproducible.

Usage:
    cargo build --release -p fireweed-cli
    python3 scripts/perf/dsl_patterns.py
"""

from __future__ import annotations

import argparse
import json
import math
import os
import shutil
import statistics
import subprocess
import sys
import tempfile
import time
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
SCHEMA_PATH = ROOT / "docs/site/examples/src/schema.yaml"


def now_rfc3339() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def pct(values: list[float], p: float) -> float:
    if not values:
        return 0.0
    s = sorted(values)
    idx = min(len(s) - 1, max(0, math.ceil(p * len(s)) - 1))
    return s[idx]


class Cli:
    def __init__(self, binary: Path, cfg_path: Path):
        self.proc = subprocess.Popen(
            [str(binary), "--config", str(cfg_path)],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            bufsize=1,
        )

    def send(self, req: dict) -> tuple[dict, float]:
        assert self.proc.stdin and self.proc.stdout
        self.proc.stdin.write(json.dumps(req) + "\n")
        self.proc.stdin.flush()
        line = self.proc.stdout.readline()
        if not line:
            err = self.proc.stderr.read() if self.proc.stderr else ""
            raise RuntimeError(f"fireweed exited early: {err}")
        resp = json.loads(line)
        if "error" in resp:
            raise RuntimeError(f"request failed: {resp}")
        return resp["ok"], resp["us"] / 1000.0

    def close(self) -> None:
        if self.proc.stdin:
            self.proc.stdin.close()
        self.proc.wait(timeout=15)


def run_arm(binary: Path, name: str, ship_put_delay_ms: int | None, items: int, batch: int) -> dict:
    import yaml

    tmp = Path(tempfile.mkdtemp(prefix=f"fw-dsl-bench-{name}-"))
    try:
        db_dir = tmp / "db"
        cfg_lines = ["backend: turso", f"dir: {db_dir}"]
        if ship_put_delay_ms is not None:
            log_dir = tmp / "log"
            cfg_lines += [
                "ship:",
                f"  dir: {log_dir}",
                "  epoch: 1",
                "  interval_ms: 10",
                f"  put_delay_ms: {ship_put_delay_ms}",
            ]
        cfg_path = tmp / "cfg.yaml"
        cfg_path.write_text("\n".join(cfg_lines) + "\n", encoding="utf-8")

        schema = yaml.safe_load(SCHEMA_PATH.read_text(encoding="utf-8"))
        cli = Cli(binary, cfg_path)
        sp = f"bench-{name}"
        cli.send({"op": "apply_schema", "tenant": "t", "space": sp, "schema": schema})

        issued = now_rfc3339()
        results: dict[str, dict] = {}

        # 1. Batched insert (durable, with request_id)
        insert_ms: list[float] = []
        t0 = time.perf_counter()
        batches = items // batch
        for b in range(batches):
            rows = [
                {
                    "key": f"c1-{b:04d}-{i:04d}",
                    "campaign": "c1",
                    "address": f"u{b * batch + i}@example.com",
                    "step": 0,
                    "body": {"template": "welcome", "seq": b * batch + i},
                }
                for i in range(batch)
            ]
            _, dt = cli.send(
                {
                    "op": "execute",
                    "tenant": "t",
                    "space": sp,
                    "program": {
                        "request_id": f"ins-{b}",
                        "issued_at": issued,
                        "durability": "durable",
                        "statements": [{"insert": {"into": "sends", "rows": rows}}],
                    },
                }
            )
            insert_ms.append(dt)
        insert_s = time.perf_counter() - t0
        results["insert_batch"] = {
            "items_per_s": round(items / insert_s),
            "p50_ms": round(pct(insert_ms, 0.50), 2),
            "p99_ms": round(pct(insert_ms, 0.99), 2),
        }

        # 2. Read-only indexed aggregate count over `items` rows (zero-wait, no request_id)
        read_ms: list[float] = []
        for _ in range(50):
            r, dt = cli.send(
                {
                    "op": "execute",
                    "tenant": "t",
                    "space": sp,
                    "program": {
                        "statements": [
                            {"read": {"name": "campaign_depth", "version": 1, "params": {"campaign": "c1"}}}
                        ]
                    },
                }
            )
            assert r.get("durability") is None
            read_ms.append(dt)
        results["indexed_read"] = {
            "ops_per_s": round(1000.0 / statistics.mean(read_ms)),
            "p50_ms": round(pct(read_ms, 0.50), 2),
            "p99_ms": round(pct(read_ms, 0.99), 2),
        }

        # 3. Unrecorded claim (tracked) + unified batch renew intent (durable, per-item params)
        #    + unrecorded settle (tracked)
        claim_ms: list[float] = []
        renew_ms: list[float] = []
        settle_ms: list[float] = []
        claimed_total = 0
        renewed_total = 0
        settled_total = 0
        t_claim = t_renew = t_settle = 0.0
        for b in range(batches):
            r_cl, dt_cl = cli.send(
                {
                    "op": "execute",
                    "tenant": "t",
                    "space": sp,
                    "program": {
                        "durability": "tracked",
                        "statements": [
                            {
                                "claim": {
                                    "from": "sends",
                                    "where": {"eq": ["campaign", "c1"]},
                                    "limit": batch,
                                    "lease": "60s",
                                    "worker": "w1",
                                }
                            }
                        ],
                    },
                }
            )
            claim_ms.append(dt_cl)
            t_claim += dt_cl / 1000.0
            got = r_cl["results"][0]
            claimed_total += len(got)
            if not got:
                break

            rn_items = [
                {
                    "id": it["id"],
                    "token": it["token"],
                    "version": it["version"],
                    "params": {"digest": f"sha256:{it['id']:08x}"},
                }
                for it in got
            ]
            r_rn, dt_rn = cli.send(
                {
                    "op": "execute",
                    "tenant": "t",
                    "space": sp,
                    "program": {
                        "request_id": f"rn-{b}",
                        "issued_at": issued,
                        "durability": "durable",
                        "statements": [
                            {
                                "renew": {
                                    "queue": "sends",
                                    "items": rn_items,
                                    "set": {"step": 1},
                                    "body": [{"set": "/intent", "value": {"param": "digest"}}],
                                }
                            }
                        ],
                    },
                }
            )
            renew_ms.append(dt_rn)
            t_renew += dt_rn / 1000.0
            rn_res = r_rn["results"][0]
            renewed_total += len(rn_res)

            st_items = [
                {
                    "id": it["id"],
                    "token": it["token"],
                    "version": rr["version"],
                    "params": {"pid": f"p-{it['id']}"},
                }
                for it, rr in zip(got, rn_res)
            ]
            _, dt_st = cli.send(
                {
                    "op": "execute",
                    "tenant": "t",
                    "space": sp,
                    "program": {
                        "durability": "tracked",
                        "statements": [
                            {
                                "settle": {
                                    "queue": "sends",
                                    "outcome": "complete",
                                    "items": st_items,
                                    "set": {"step": 2},
                                    "body": [{"set": "/pid", "value": {"param": "pid"}}],
                                }
                            }
                        ],
                    },
                }
            )
            settle_ms.append(dt_st)
            t_settle += dt_st / 1000.0
            settled_total += len(st_items)

        results["claim_tracked"] = {
            "items_per_s": round(claimed_total / t_claim),
            "p50_ms": round(pct(claim_ms, 0.50), 2),
            "p99_ms": round(pct(claim_ms, 0.99), 2),
        }
        results["renew_intent_durable"] = {
            "items_per_s": round(renewed_total / t_renew),
            "p50_ms": round(pct(renew_ms, 0.50), 2),
            "p99_ms": round(pct(renew_ms, 0.99), 2),
        }
        results["settle_tracked"] = {
            "items_per_s": round(settled_total / t_settle),
            "p50_ms": round(pct(settle_ms, 0.50), 2),
            "p99_ms": round(pct(settle_ms, 0.99), 2),
        }

        # 4. Stepped delete (limit=500, on_limit=step, leased=skip, tracked)
        del_ms: list[float] = []
        deleted = 0
        t_del = 0.0
        step_n = 0
        last = 0
        while True:
            where = (
                {"eq": ["campaign", "c1"]}
                if last == 0
                else {"and": [{"eq": ["campaign", "c1"]}, {"gt": ["id", last]}]}
            )
            r_del, dt_del = cli.send(
                {
                    "op": "execute",
                    "tenant": "t",
                    "space": sp,
                    "program": {
                        "request_id": f"del-{step_n}",
                        "issued_at": issued,
                        "durability": "tracked",
                        "statements": [
                            {
                                "delete": {
                                    "target": "sends",
                                    "where": where,
                                    "leased": "skip",
                                    "limit": 500,
                                    "on_limit": "step",
                                }
                            }
                        ],
                    },
                }
            )
            del_ms.append(dt_del)
            t_del += dt_del / 1000.0
            res = r_del["results"][0]
            deleted += res["matched"]
            step_n += 1
            if not res.get("more"):
                break
            last = res["last"]
        results["delete_stepped"] = {
            "items_per_s": round(deleted / t_del),
            "p50_ms": round(pct(del_ms, 0.50), 2),
            "p99_ms": round(pct(del_ms, 0.99), 2),
        }

        cli.close()
        return results
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--fireweed", type=Path, default=ROOT / "target/release/fireweed")
    ap.add_argument("--items", type=int, default=5000)
    ap.add_argument("--batch", type=int, default=100)
    args = ap.parse_args()
    out = {
        "items": args.items,
        "batch": args.batch,
        "turso_local": run_arm(args.fireweed, "turso", None, args.items, args.batch),
        "turso_ship_40ms": run_arm(args.fireweed, "turso-ship40", 40, args.items, args.batch),
    }
    print(json.dumps(out, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
