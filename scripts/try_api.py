"""Standalone demo: EXTRACT from OpenF1 -> TRANSFORM with the project's transforms -> print (no Docker needed).
Run from the project root:   pip install requests && python scripts/try_api.py [session_key]
Fetches ALL drivers so positions, gaps and pit-stop effects are meaningful (about 25 requests, throttled)."""
import json
import sys
import time

import requests

sys.path.insert(0, "worker")
from app import transforms as T   # noqa: E402

BASE = "https://api.openf1.org/v1"
SESSION = int(sys.argv[1]) if len(sys.argv) > 1 else 9161


def get(path, **params):
    time.sleep(2.1)                                   # polite throttle (free tier is rate limited)
    for attempt in range(4):
        r = requests.get(f"{BASE}/{path}", params={"session_key": SESSION, **params}, timeout=20)
        if r.status_code == 200:
            return r.json()
        time.sleep(2 ** attempt)                      # backoff on 429 / 5xx
    r.raise_for_status()


# 1. EXTRACT
drivers = get("drivers")
print(f"session {SESSION}: {len(drivers)} drivers")
laps_raw = []
for d in drivers:
    laps_raw += get("laps", driver_number=d["driver_number"])
pits_raw, stints_raw = get("pit"), get("stints")
print("raw laps:", len(laps_raw), "| sample:", laps_raw[0])

# 2. TRANSFORM
laps = T.clean_lap_rows(laps_raw)
pits, stints = T.clean_pit_rows(pits_raw), T.clean_stint_rows(stints_raw)
print("valid laps:", len(laps.valid), "| rejected:", laps.rejected)
derived = T.derive_session(laps.valid, stints.valid, pits.valid)
effects = T.compute_pit_effects(derived, pits.valid)

# 3. SHOW (the real pipeline writes to PostgreSQL here)
names = {d["driver_number"]: d["name_acronym"] for d in drivers}
last = max(l["lap_number"] for l in derived)
print(f"\nClassification after lap {last}:")
for l in sorted((x for x in derived if x["lap_number"] == last), key=lambda x: x["position"] or 99)[:10]:
    print(f"  P{l['position']:<2} {names.get(l['driver_number'], l['driver_number'])}  gap {l['gap_to_leader_s']}  tyre {l['tyre_compound']}")
print("\nPit-stop effects:")
for e in effects:
    ch = e["positions_change"]
    print(f"  {names.get(e['driver_number'])} lap {e['lap_number']}: P{e['position_before']} -> P{e['position_after']} "
          f"({'+' if ch and ch > 0 else ''}{ch}) avg lap {e['avg_lap_before_s']} -> {e['avg_lap_after_s']}")
