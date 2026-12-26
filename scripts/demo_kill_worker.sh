#!/usr/bin/env bash
# Fault-tolerance demo: kill a worker mid-processing; nothing is lost or duplicated.
# Run A (clean) and run B (a worker is killed) process identical data under different session keys; fingerprints must match.
set -euo pipefail
cd "$(dirname "$0")/.."
source scripts/_lib.sh
N="${1:-120}"; export WORKER_ARTIFICIAL_DELAY_MS="${DEMO_DELAY_MS:-400}"; A=9901; B=9902

docker compose up -d --wait --scale worker=4
wait_idle
echo "== RUN A: clean run (session $A)"
tool burst.py --count "$N" --session-key "$A" | tail -2
OUT_A=$(tool verify.py --session-key "$A" --expect-laps "$N" --wait); echo "$OUT_A"

echo; echo "== RUN B: kill a worker mid-batch (session $B)"
tool burst.py --count "$N" --session-key "$B" | tail -2
sleep 3
echo "-- before kill: $(depth)   (each busy worker holds 1 unacked batch)"
VICTIM=$(docker compose ps -q worker | head -1)
echo "-- killing worker container ${VICTIM:0:12} with SIGKILL"
docker kill "$VICTIM" >/dev/null
sleep 1
echo "-- right after kill: $(depth)   (its unacked batch went back to 'ready' and will be taken by another worker)"
OUT_B=$(tool verify.py --session-key "$B" --expect-laps "$N" --wait); echo "$OUT_B"
docker compose up -d --wait --scale worker=4 >/dev/null     # restart policy normally already did this

FA=$(echo "$OUT_A" | sed -n 's/^FINGERPRINT=//p'); FB=$(echo "$OUT_B" | sed -n 's/^FINGERPRINT=//p')
echo; echo "fingerprint A=$FA"; echo "fingerprint B=$FB"
if [ "$FA" = "$FB" ] && [ -n "$FA" ]; then echo "PASS: identical data after a killed worker (no loss, no duplicates)"; else echo "FAIL: runs differ"; exit 1; fi
