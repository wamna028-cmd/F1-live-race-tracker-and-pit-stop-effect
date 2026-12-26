"""Download a Grand Prix from OpenF1 and save it as a backup CSV in the format the pipeline's CSV inbox reads.

Default = the latest Abu Dhabi GP (Yas Marina, UAE). Run on your laptop (needs internet):
    pip install requests
    python scripts/export_csv.py                      # Abu Dhabi 2026 race
    python scripts/export_csv.py --year 2025          # any other year
    python scripts/export_csv.py --session-key 9161   # or a known session key
Writes data/backup/<name>.csv (permanent backup) and data/inbox/<name>.csv (picked up by the ingestor on its next tick),
and prints the .env lines to replay the same race. `--selftest` checks the CSV format offline."""
import argparse
import csv
import os
import sys
import time

BASE = "https://api.openf1.org/v1"
COLUMNS = ["session_key", "driver_number", "name_acronym", "lap_number", "lap_time", "sector1", "sector2", "sector3",
           "date_start", "is_pit_out_lap", "speed_trap_kmh"]


def fmt_time(seconds):
    """92.4 -> '1:32.400' (the pipeline converts it back to seconds); empty when the lap has no time."""
    if seconds in (None, ""):
        return ""
    m = int(seconds // 60)
    return f"{m}:{seconds - 60 * m:06.3f}"


def lap_row(sk, acronym, r):
    sec = lambda v: "" if v is None else f"{v:.3f}"
    return {"session_key": sk, "driver_number": r["driver_number"], "name_acronym": acronym, "lap_number": r["lap_number"],
            "lap_time": fmt_time(r.get("lap_duration")), "sector1": sec(r.get("duration_sector_1")),
            "sector2": sec(r.get("duration_sector_2")), "sector3": sec(r.get("duration_sector_3")),
            "date_start": r.get("date_start") or "", "is_pit_out_lap": str(bool(r.get("is_pit_out_lap"))).lower(),
            "speed_trap_kmh": r.get("st_speed") or ""}


def get(path, **params):
    import requests
    for attempt in range(5):
        time.sleep(2.1)                                       # OpenF1 free tier is rate limited
        r = requests.get(f"{BASE}/{path}", params=params, timeout=30)
        if r.status_code == 200:
            return r.json()
        print(f"  HTTP {r.status_code} for {path}, retrying...")
        time.sleep(2 ** attempt)
    raise SystemExit(f"OpenF1 request failed: {path}")


def find_session(year):
    for q in ({"country_name": "United Arab Emirates"}, {"location": "Yas Island"}, {"circuit_short_name": "Yas Marina Circuit"}):
        rows = get("sessions", year=year, session_name="Race", **q)
        if rows:
            return max(rows, key=lambda s: s["date_start"])
    raise SystemExit(f"No Abu Dhabi race session found for {year}. Try --session-key (see {BASE}/sessions?year={year}).")


def write_csv(path, rows):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", newline="", encoding="utf-8") as fh:
        w = csv.DictWriter(fh, fieldnames=COLUMNS)
        w.writeheader()
        w.writerows(rows)


def selftest():
    sys.path[:0] = ["worker", "ingestor/app"]
    import importlib.util
    spec = importlib.util.spec_from_file_location("offline", "ingestor/app/offline.py")
    off = importlib.util.module_from_spec(spec); spec.loader.exec_module(off)
    from app import transforms as T
    import json
    race, rows = off.OfflineRace(session_key=1234), []
    for n, a, *_ in off.GRID[:3]:
        rows += [lap_row(1234, a, r) for r in json.loads(race.laps_json(n, 1, 58))]
    write_csv("/tmp/selftest.csv", rows)
    with open("/tmp/selftest.csv", newline="", encoding="utf-8") as fh:
        res = T.clean_lap_rows(list(csv.DictReader(fh)))
    assert len(res.valid) == len(rows) and not res.rejected, (len(res.valid), res.rejected)
    print(f"selftest OK: {len(rows)} CSV rows -> {len(res.valid)} valid, 0 rejected")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--year", type=int, default=2026)
    ap.add_argument("--session-key", type=int)
    ap.add_argument("--name", default=None, help="file name without .csv")
    ap.add_argument("--selftest", action="store_true")
    a = ap.parse_args()
    if a.selftest:
        return selftest()
    if a.session_key:
        sk, label = a.session_key, f"session_{a.session_key}"
    else:
        s = find_session(a.year)
        sk, label = s["session_key"], f"abu_dhabi_{a.year}"
        print(f"found: {s.get('country_name')} / {s.get('circuit_short_name')} race on {s['date_start']} -> session_key={sk}")
    name = a.name or label
    drivers = get("drivers", session_key=sk)
    print(f"{len(drivers)} drivers; downloading laps (about {len(drivers) * 2.1:.0f} s)...")
    rows = []
    for d in drivers:
        laps = get("laps", session_key=sk, driver_number=d["driver_number"])
        rows += [lap_row(sk, d["name_acronym"], r) for r in laps]
        print(f"  {d['name_acronym']}: {len(laps)} laps")
    rows.sort(key=lambda r: (r["driver_number"], r["lap_number"]))
    for folder in ("data/backup", "data/inbox"):
        write_csv(f"{folder}/{name}.csv", rows)
    print(f"\nwrote {len(rows)} rows -> data/backup/{name}.csv and data/inbox/{name}.csv")
    print("\nTo replay this race in the dashboard, put these lines in .env:")
    print(f"REPLAY_SESSION_KEY={sk}\nJOLPICA_SEASON={a.year}\nJOLPICA_ROUND=<round number, Abu Dhabi 2026 = 23>\nOFFLINE_FALLBACK=false")


if __name__ == "__main__":
    main()
