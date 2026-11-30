#!/usr/bin/env bash
# Runs the ADR-025 question 31 measurement phases against the
# fw-layout-pg container. Usage:
#
#   measure.sh container [NAME PORT]  # start PostgreSQL 18 with the recorded settings
#   measure.sh phase N NAME...    # run phases at N spaces (see below)
#
# Phases: setup, stats0, run, stats1, plancost, createretire, big, bigload,
#         churn, ablate. Results go to $RESULTS (default ./results).
set -euo pipefail

HERE="$(cd "$(dirname "$0")" && pwd)"
BIN="${BIN:-${CARGO_TARGET_DIR:-$HERE/target}/release/pg-layout-spike}"
RESULTS="${RESULTS:-$HERE/results}"
SECS="${SECS:-600}"
THREADS="${THREADS:-24}"
# Statement cache for run phases: "cache" (unbounded per connection) or "none".
PREP="${PREP:-cache}"
# Workers' periodic sample: relation sizes "on" or "off" (in layout A they
# stat every relation file; stats0/stats1 record sizes either way).
SIZES="${SIZES:-on}"
CONTAINER=fw-layout-pg
# Optional: layout B in its own server, so the layouts do not share
# autovacuum workers. CONTAINER_B, URL_B (server URL without database) and
# PGLOG_B (its log capture) select it.
CONTAINER_B="${CONTAINER_B:-$CONTAINER}"
mkdir -p "$RESULTS"
cname() { if [ "$1" = b ]; then echo "$CONTAINER_B"; else echo "$CONTAINER"; fi; }
uarg() { if [ "$1" = b ] && [ -n "${URL_B:-}" ]; then echo "--url $URL_B"; fi; }
logof() { if [ "$1" = b ] && [ -n "${PGLOG_B:-}" ]; then echo "$PGLOG_B"; else echo "${PGLOG:-}"; fi; }

avlog() { # avlog LAYOUT START_MS END_MS OUT
  # PGLOG: a capture of `docker logs -f -t`, which survives docker's log rotation.
  local log; log=$(logof "$1")
  if [ -n "$log" ]; then sleep 5; python3 "$HERE/avlog.py" "$2" "$3" <"$log" >"$4"
  else docker logs -t "$(cname "$1")" 2>&1 | python3 "$HERE/avlog.py" "$2" "$3" >"$4"; fi
}
ms() { date +%s%3N; }

container() { # container [NAME [PORT]]
  local name="${1:-$CONTAINER}" port="${2:-55440}"
  docker rm -f "$name" >/dev/null 2>&1 || true
  docker run -d --name "$name" -p "127.0.0.1:$port:5432" -e POSTGRES_PASSWORD=fw -e POSTGRES_DB=layout \
    --log-opt max-size=1g --shm-size=2g postgres:18 \
    -c shared_buffers=4GB -c max_connections=200 -c work_mem=16MB -c maintenance_work_mem=512MB \
    -c effective_cache_size=24GB -c max_wal_size=16GB -c checkpoint_timeout=15min \
    -c shared_preload_libraries=pg_stat_statements -c pg_stat_statements.track=none \
    -c pg_stat_statements.track_planning=off -c pg_stat_statements.max=100000 \
    -c track_io_timing=on -c log_autovacuum_min_duration=0 -c log_checkpoints=on \
    -c max_locks_per_transaction=256
}

phase() {
  local n="$1" p="$2"
  for L in a b; do
    case "$p" in
      setup)
        docker exec "$(cname "$L")" psql -U postgres -d layout -qc "DROP DATABASE IF EXISTS layout_$L"
        "$BIN" setup $(uarg "$L") --layout "$L" --spaces "$n" --threads 12 --out "$RESULTS/setup-$n-$L.json" ;;
      stats0)
        "$BIN" stats $(uarg "$L") --layout "$L" --bloat --out "$RESULTS/stats0-$n-$L.json" ;;
      run)
        local s; s=$(ms)
        "$BIN" run $(uarg "$L") --layout "$L" --secs "$SECS" --threads "$THREADS" --prep "$PREP" --sizes "$SIZES" --out "$RESULTS/run-$n-$L.json"
        avlog "$L" "$s" "$(ms)" "$RESULTS/av-run-$n-$L.json" ;;
      stats1)
        "$BIN" stats $(uarg "$L") --layout "$L" --bloat --out "$RESULTS/stats1-$n-$L.json" ;;
      plancost)
        "$BIN" plancost $(uarg "$L") --layout "$L" --prep cache --spaces "$n" --out "$RESULTS/plancost-$n-$L-cache.json"
        "$BIN" plancost $(uarg "$L") --layout "$L" --prep none --spaces "$n" --out "$RESULTS/plancost-$n-$L-none.json" ;;
      createretire)
        # 64 spaces created one at a time, then retired one at a time, idle server.
        "$BIN" create $(uarg "$L") --layout "$L" --count 64 --out "$RESULTS/create64-$n-$L.json"
        if [ "$L" = a ]; then
          "$BIN" retire --layout a --count 64 --mode drop --vacuum --out "$RESULTS/retire64-$n-a.json"
        else
          "$BIN" create $(uarg b) --layout b --count 64 --out "$RESULTS/create64b-$n-b.json"
          "$BIN" retire $(uarg b) --layout b --count 64 --mode batched --out "$RESULTS/retire64-$n-b-batched.json"
          "$BIN" retire $(uarg b) --layout b --count 64 --mode delete --vacuum --out "$RESULTS/retire64-$n-b.json"
        fi ;;
      big)
        # One retiring shard at the inventory's ceiling, retired on an idle server.
        "$BIN" create $(uarg "$L") --layout "$L" --count 1 --big --out "$RESULTS/bigcreate-$n-$L.json"
        local sid; sid=$(python3 -c "import json;print(json.load(open('$RESULTS/bigcreate-$n-$L.json'))['spaces'][0]['space'])")
        local mode=drop; [ "$L" = b ] && mode=delete
        "$BIN" retire $(uarg "$L") --layout "$L" --space "$sid" --mode "$mode" --vacuum --bloat --out "$RESULTS/bigretire-$n-$L.json"
        # Refill: does a new big space reuse the freed pages?
        "$BIN" create $(uarg "$L") --layout "$L" --count 1 --big --out "$RESULTS/bigrefill-$n-$L.json"
        "$BIN" stats $(uarg "$L") --layout "$L" --bloat --out "$RESULTS/bigrefill-stats-$n-$L.json"
        sid=$(python3 -c "import json;print(json.load(open('$RESULTS/bigrefill-$n-$L.json'))['spaces'][0]['space'])")
        "$BIN" retire $(uarg "$L") --layout "$L" --space "$sid" --mode "$mode" --out "$RESULTS/bigretire2-$n-$L.json" ;;
      bigload)
        # Retire a big space while the workload runs; the run's 10 s windows
        # show the effect on other spaces.
        "$BIN" create $(uarg "$L") --layout "$L" --count 1 --big --out "$RESULTS/bigloadcreate-$n-$L.json"
        local sid; sid=$(python3 -c "import json;print(json.load(open('$RESULTS/bigloadcreate-$n-$L.json'))['spaces'][0]['space'])")
        local mode=drop; [ "$L" = b ] && mode=batched
        local s; s=$(ms)
        "$BIN" run $(uarg "$L") --layout "$L" --secs 240 --threads "$THREADS" --prep "$PREP" --sizes "$SIZES" --out "$RESULTS/bigload-run-$n-$L.json" &
        local pid=$!
        sleep 60
        "$BIN" retire $(uarg "$L") --layout "$L" --space "$sid" --mode "$mode" --out "$RESULTS/bigload-retire-$n-$L.json"
        wait "$pid"
        avlog "$L" "$s" "$(ms)" "$RESULTS/av-bigload-$n-$L.json" ;;
      churn)
        # Retire one space and create one every 2 s under load.
        local s; s=$(ms)
        "$BIN" run $(uarg "$L") --layout "$L" --secs 300 --threads "$THREADS" --prep "$PREP" --sizes "$SIZES" --churn-ms 2000 --out "$RESULTS/churn-$n-$L.json"
        avlog "$L" "$s" "$(ms)" "$RESULTS/av-churn-$n-$L.json"
        "$BIN" stats $(uarg "$L") --layout "$L" --out "$RESULTS/churn-stats-$n-$L.json" ;;
      *) echo "unknown phase $p" >&2; exit 2 ;;
    esac
  done
}

case "${1:-}" in
  container) shift; container "$@" ;;
  phase) n="$2"; shift 2; for p in "$@"; do echo "== $(date -Is) phase $p at $n spaces"; phase "$n" "$p"; done ;;
  *) sed -n '2,12p' "$0"; exit 2 ;;
esac
