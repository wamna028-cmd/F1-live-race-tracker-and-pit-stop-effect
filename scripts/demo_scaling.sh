#!/usr/bin/env bash
# Scaling demo: 1 worker -> burst -> watch the queue grow -> scale to 4 -> watch it drain faster.
set -euo pipefail
cd "$(dirname "$0")/.."
source scripts/_lib.sh
N="${1:-200}"; export WORKER_ARTIFICIAL_DELAY_MS="${DEMO_DELAY_MS:-300}"; SK="${DEMO_SESSION_KEY:-9900}"

echo "== 1. start with ONE worker (artificial delay ${WORKER_ARTIFICIAL_DELAY_MS} ms/batch)"
docker compose up -d --wait --scale worker=1
wait_idle

echo "== 2. publish a burst of ${N} batches"
tool burst.py --count "$N" --session-key "$SK"
echo "-- queue with 1 worker (it only drains ~1 batch per ${WORKER_ARTIFICIAL_DELAY_MS}ms+):"
T0=$(date +%s)
for _ in 1 2 3 4 5 6; do echo "  t+$(( $(date +%s) - T0 ))s  $(depth)"; sleep 2; done

echo "== 3. scale to 4 workers"
docker compose up -d --wait --scale worker=4
T1=$(date +%s); START=$(total)
while [ "$(total)" != "0" ]; do echo "  t+$(( $(date +%s) - T1 ))s  $(depth)"; sleep 2; done
echo "== queue drained ${START} messages in $(( $(date +%s) - T1 ))s with 4 workers"
echo "== 4. per-worker share (batches_processed_total per instance, from Prometheus)"
curl -s 'http://localhost:9090/api/v1/query?query=sum%20by%20(instance)(batches_processed_total)' \
  | python3 -c 'import sys,json; [print("  ",r["metric"]["instance"], r["value"][1]) for r in json.load(sys.stdin)["data"]["result"]]' || true
echo "== 5. consistency"
tool verify.py --session-key "$SK" --expect-laps "$N" --wait
