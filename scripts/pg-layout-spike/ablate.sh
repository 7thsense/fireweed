#!/usr/bin/env bash
# Follow-up runs at one space count (after measure.sh's phases):
#   diag    300 s per layout without relation sizes in the sampler, with wait events
#   durable 300 s per layout at synchronous_commit = on (API-006 Durable)
#   noprep  300 s per layout with no statement cache
#   btreegin  B only: GIN on (space_id, await_keys) through btree_gin, 120 s
#   seqscan   B only: sequential scans allowed in serializable commits, 120 s
set -euo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"
BIN="${BIN:-${CARGO_TARGET_DIR:-$HERE/target}/release/pg-layout-spike}"
RESULTS="${RESULTS:-$HERE/results}"
THREADS="${THREADS:-24}"
PGLOG="${PGLOG:?capture of docker logs -f -t fw-layout-pg}"
n="$1"; shift
ms() { date +%s%3N; }
psqlb() { docker exec fw-layout-pg psql -U postgres -d layout_b -qc "$1"; }
avlog() { python3 "$HERE/avlog.py" "$1" "$2" <"$PGLOG" >"$3"; }
for p in "$@"; do
  echo "== $(date -Is) ablation $p at $n spaces"
  case "$p" in
    diag|durable|noprep)
      extra=(--sizes off)
      [ "$p" = durable ] && extra+=(--sync on)
      [ "$p" = noprep ] && extra+=(--prep none)
      for L in a b; do
        s=$(ms)
        "$BIN" run --layout "$L" --secs 300 --threads "$THREADS" "${extra[@]}" --out "$RESULTS/$p-$n-$L.json"
        sleep 5; avlog "$s" "$(ms)" "$RESULTS/av-$p-$n-$L.json"
      done ;;
    tuned)
      # Autovacuum sized for the write rate: 6 workers, cost limit 2000.
      for L in a b; do
        docker exec fw-layout-pg psql -U postgres -d layout -qc "ALTER SYSTEM SET autovacuum_max_workers = 6" \
          -c "ALTER SYSTEM SET autovacuum_vacuum_cost_limit = 2000" -c "SELECT pg_reload_conf()"
        s=$(ms)
        "$BIN" run --layout "$L" --secs 300 --threads "$THREADS" --sizes off --out "$RESULTS/tuned-$n-$L.json"
        docker exec fw-layout-pg psql -U postgres -d layout -qc "ALTER SYSTEM RESET autovacuum_max_workers" \
          -c "ALTER SYSTEM RESET autovacuum_vacuum_cost_limit" -c "SELECT pg_reload_conf()"
        sleep 5; avlog "$s" "$(ms)" "$RESULTS/av-tuned-$n-$L.json"
      done ;;
    btreegin)
      psqlb "DROP INDEX b.instances_await"
      psqlb "CREATE INDEX instances_await ON b.instances USING gin (space_id, await_keys) WITH (fastupdate = off)"
      "$BIN" run --layout b --secs 120 --threads "$THREADS" --sizes off --out "$RESULTS/btreegin-$n-b.json"
      psqlb "DROP INDEX b.instances_await"
      psqlb "CREATE INDEX instances_await ON b.instances USING gin (await_keys) WITH (fastupdate = off)" ;;
    seqscan)
      "$BIN" run --layout b --secs 120 --threads "$THREADS" --sizes off --seqscan on --out "$RESULTS/seqscan-$n-b.json" ;;
    *) echo "unknown $p" >&2; exit 2 ;;
  esac
done
