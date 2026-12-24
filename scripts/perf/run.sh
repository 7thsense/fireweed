#!/usr/bin/env bash
set -euo pipefail

here="$(cd "$(dirname "$0")" && pwd)"
root="$(cd "$here/../.." && pwd)"
ITEMS="${ITEMS:-10000 100000}"
WORKERS="${WORKERS:-1 4}"
DURABLE_WORKERS="${DURABLE_WORKERS:-4 8}"
CLAIMS="${CLAIMS:-tracked}"
SPACES="${SPACES:-1}"
BATCH="${BATCH:-100}"
PAYLOAD="${PAYLOAD:-400}"
AUDIT_PAYLOAD="${AUDIT_PAYLOAD:-1024}"
OUT="${OUT:-$root/target/perf/$(date +%Y%m%dT%H%M%S).csv}"

configs=("$@")
if [ ${#configs[@]} -eq 0 ]; then
  configs=(turso "turso-ship SHIP_MS=10 PUT_DELAY_MS=0")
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
    for claims in $CLAIMS; do
      case "$claims" in durable) worker_set="$DURABLE_WORKERS" ;; *) worker_set="$WORKERS" ;; esac
      for workers in $worker_set; do
        python3 "$here/queue.py" --fireweed "$bin" --config "$here/configs/$name.yaml" \
          "${sets[@]}" --payload "$PAYLOAD" --audit-payload "$AUDIT_PAYLOAD" \
          --items "$items" --spaces "$SPACES" --batch "$BATCH" --workers "$workers" \
          --claims "$claims" | tee -a "$OUT" ||
          echo "FAILED: $c items=$items workers=$workers claims=$claims" >&2
      done
    done
  done
done
echo "results: $OUT" >&2
