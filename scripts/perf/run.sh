#!/usr/bin/env bash
# Builds `fireweed` once and runs queue.py for every config × ITEMS × WORKERS
# × CLAIMS, appending CSV rows to $OUT.
#
#   scripts/perf/run.sh ["CONFIG [NAME=VALUE]..."]...
#
# Each argument names a file in scripts/perf/configs (without .yaml) and
# values for its ${NAME}s. The default is sqlite, turso, turso-ship with
# SHIP_MS=10 PUT_DELAY_MS=0, and postgres when FIREWEED_PG_TEST_URL is set.
# A B5 sweep:
#
#   CLAIMS="tracked durable" scripts/perf/run.sh \
#     "turso-ship SHIP_MS=10 PUT_DELAY_MS=0" "turso-ship SHIP_MS=10 PUT_DELAY_MS=40" \
#     "turso-ship SHIP_MS=100 PUT_DELAY_MS=0" "turso-ship SHIP_MS=100 PUT_DELAY_MS=40"
set -euo pipefail

here="$(cd "$(dirname "$0")" && pwd)"
root="$(cd "$here/../.." && pwd)"
ITEMS="${ITEMS:-10000 100000}"
WORKERS="${WORKERS:-1 4}"
CLAIMS="${CLAIMS:-tracked}"
BATCH="${BATCH:-100}"
OUT="${OUT:-$root/target/perf/$(date +%Y%m%dT%H%M%S).csv}"

configs=("$@")
if [ ${#configs[@]} -eq 0 ]; then
  configs=(sqlite turso "turso-ship SHIP_MS=10 PUT_DELAY_MS=0")
  [ -n "${FIREWEED_PG_TEST_URL:-}" ] && configs+=(postgres)
fi

cargo build --release --quiet -p fireweed-cli --manifest-path "$root/Cargo.toml"
bin="${CARGO_TARGET_DIR:-$root/target}/release/fireweed"

mkdir -p "$(dirname "$OUT")"
python3 "$here/queue.py" --header | tee "$OUT"
for c in "${configs[@]}"; do
  read -r name vars <<<"$c"
  sets=()
  for v in $vars; do sets+=(--set "$v"); done
  for items in $ITEMS; do
    for workers in $WORKERS; do
      for claims in $CLAIMS; do
        python3 "$here/queue.py" --fireweed "$bin" --config "$here/configs/$name.yaml" \
          "${sets[@]}" --items "$items" --batch "$BATCH" --workers "$workers" \
          --claims "$claims" | tee -a "$OUT" ||
          echo "FAILED: $c items=$items workers=$workers claims=$claims" >&2
      done
    done
  done
done
echo "results: $OUT" >&2
