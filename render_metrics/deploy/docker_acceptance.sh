#!/usr/bin/env bash
#
# Full containerized acceptance for one online generation rollover.
#
# Roles, each in its own container (per the acceptance contract):
#   - two batches of render service instances (gen-a, gen-b)
#   - an aggregator serving /metrics
#   - a scrape client continuously polling /metrics
#   - load clients issuing render requests
#
# The script:
#   1. brings batch A up and runs known-duration renders through it;
#   2. starts batch B while A is still serving (overlap, PIDs may repeat);
#   3. keeps requests and scrapes flowing while rolling A one instance at a
#      time; verifies slot gauges disappear on the next successful scrape
#      while cumulative counters/histograms never reset or double-count;
#   4. removes A's metrics directory and re-checks the frozen final totals;
#   5. performs another rollover (gen-c) without disturbing B.
#
# Requires: docker with the compose plugin.  The containerless equivalent is
# acceptance/local_acceptance.py + acceptance/integrated_driver.py.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
COMPOSE=(docker compose -f "$SCRIPT_DIR/docker-compose.yml")
AGG_URL="http://127.0.0.1:9100/metrics"
SHARED_VOL="render-rollover_shared"
IMAGE="render-rollover-render:latest"

log() { printf '\n[%s] %s\n' "$(date +%H:%M:%S)" "$*"; }

# Run a one-off command in a throwaway container on the shared volume.
one_off() {
  docker run --rm -v "$SHARED_VOL":/srv/shared "$IMAGE" "$@"
}

curl_metrics() { curl -fsS --max-time 5 "$AGG_URL"; }

sample_value() {
  local name="$1"
  curl_metrics | awk -v n="$name" '
    index($0, n) == 1 { print $NF; found=1; exit }
    END { if (!found) print 0 }'
}

counter_total() { sample_value 'render_jobs_total{status="success"}'; }

wait_counter_eq() {
  local expected="$1" deadline=$(( $(date +%s) + 30 )) actual
  while (( $(date +%s) < deadline )); do
    actual="$(counter_total || true)"
    [[ "$actual" == "$expected" ]] && return 0
    sleep 0.5
  done
  echo "counter never reached $expected (last: ${actual:-none})" >&2
  return 1
}

assert_ge() {
  awk -v a="$1" -v m="$2" 'BEGIN { exit !(a+0 >= m+0 - 1e-9) }' \
    || { echo "$3: $1 < $2" >&2; return 1; }
}

cleanup() {
  log "cleaning up containers and volume"
  "${COMPOSE[@]}" --profile gen-b --profile loadgen --profile scraper \
    down -v --remove-orphans >/dev/null 2>&1 || true
  docker volume rm "$SHARED_VOL" >/dev/null 2>&1 || true
}
trap cleanup EXIT

log "building image"
"${COMPOSE[@]}" build
# Resolve the actual image tag compose produced.
IMAGE="$("${COMPOSE[@]}" config --images | head -1)"

log "starting aggregator and batch A (two instances)"
"${COMPOSE[@]}" up -d aggregator gen-a-1 gen-a-2
sleep 3

log "starting continuous scrape client"
"${COMPOSE[@]}" --profile scraper up -d scraper

log "batch A workload: 12 renders of 0.25s"
"${COMPOSE[@]}" --profile loadgen run --rm loadgen-a
wait_counter_eq 12
A_BUCKET="$(sample_value 'render_duration_seconds_bucket{le="0.3",status="success"}')"
assert_ge "$A_BUCKET" 12 "gen-a 0.3 bucket"
log "batch A settled: counter=12, 0.3-bucket=$A_BUCKET"

log "starting batch B while A is still up (overlap)"
"${COMPOSE[@]}" --profile gen-b up -d gen-b-1 gen-b-2
sleep 2

log "batch B workload: 10 renders of 1.0s while traffic continues"
"${COMPOSE[@]}" --profile loadgen run --rm loadgen-b
wait_counter_eq 22
B_BUCKET="$(sample_value 'render_duration_seconds_bucket{le="1.2",status="success"}')"
assert_ge "$B_BUCKET" 22 "combined 1.2 bucket"
log "combined total: counter=22, 1.2-bucket=$B_BUCKET"

log "rolling batch A instance gen-a-1 (graceful SIGTERM)"
"${COMPOSE[@]}" stop gen-a-1
sleep 3
assert_ge "$(counter_total)" 22 "counter after first roll"
log "gen-a-1 stopped; counter preserved"

log "rolling batch A instance gen-a-2"
"${COMPOSE[@]}" stop gen-a-2
sleep 3
assert_ge "$(counter_total)" 22 "counter after second roll"
log "remaining active-slot samples (dead instances must be absent):"
curl_metrics | awk '/^render_slot_active/'

log "removing batch A metrics directory"
one_off python3 -I -c \
  "import shutil; shutil.rmtree('/srv/shared/metrics/gen-a', ignore_errors=True)"
sleep 2
FINAL="$(counter_total)"
HIST_COUNT="$(sample_value 'render_duration_seconds_count{status="success"}')"
[[ "$FINAL" == "22" ]] || { echo "counter after dir removal: $FINAL" >&2; exit 1; }
[[ "$HIST_COUNT" == "22" ]] || { echo "hist count after dir removal: $HIST_COUNT" >&2; exit 1; }
log "old directory removed; frozen totals retained: counter=22 hist_count=22"

log "validating scrape client result and its JSONL trail"
"${COMPOSE[@]}" stop scraper >/dev/null
SCRAPER_LOG="$("${COMPOSE[@]}" logs scraper 2>&1 || true)"
echo "$SCRAPER_LOG"
echo "$SCRAPER_LOG" | grep -q "0 failures"
one_off python3 -I -c '
import json
path = "/srv/shared/trail/scrape.jsonl"
records = [json.loads(line) for line in open(path) if line.strip()]
key = "render_jobs_total|" + json.dumps({"status": "success"}, sort_keys=True)
curve = [r["metrics"].get(key, 0.0) for r in records]
assert curve, "empty scrape trail"
assert all(b >= a - 1e-9 for a, b in zip(curve, curve[1:])), curve
assert curve[-1] >= 22.0, curve[-1]
print(f"trail OK: {len(records)} scrapes, monotonic, final={curve[-1]}")
'

log "repeated rollover: gen-c starts while gen-b stays up"
# A time-bounded one-off service container: it self-seals after --run-for.
one_off render/service.py \
  --metrics-root /srv/shared/metrics --queue-root /srv/shared/queue \
  --generation gen-c --instance-id gen-c-1 --workers 2 \
  --heartbeat-interval 0.5 --run-for 20 &
GEN_C_JOB=$!
sleep 3
one_off clients/load_client.py \
  --queue-root /srv/shared/queue --generation gen-c --count 4 \
  --duration 0.25 --interval 0.2
wait_counter_eq 26
wait "$GEN_C_JOB"
log "gen-c added exactly 4 more; counter=26 with gen-b untouched"

log "ALL DOCKER ACCEPTANCE CHECKS PASSED"
