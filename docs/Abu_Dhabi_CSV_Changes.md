# Abu Dhabi GP 2026 backup CSV — what changed and the code

## 1. Is the CSV in the zip?
Before: only `data/inbox/sample_laps.csv` (3 drivers, 8 laps, deliberately dirty rows, session 9001) — NOT Abu Dhabi.
Now: `data/backup/abu_dhabi_gp_2026_reconstructed.csv` (+ a copy in `data/inbox/` so the ingestor loads it on its first tick).

## 2. What is real and what is not (please say this honestly in your viva)
| | |
|---|---|
| **Real** | official results: Verstappen 1:27:36.635, Piastri +1.672, Antonelli +2.315, Russell +9.533, Norris +13.790 (5 s penalty included), order 1–10 (VER PIA ANT RUS NOR HAM LEC HAD GAS BEA), Colapinto 11th, Hülkenberg 12th, Lawson 13th, Lindblad out on lap 1, Verstappen's 2nd stop lap 34 onto softs, Verstappen passes Piastri on lap 57 |
| **Assumed** | order/gaps of cars 6–20 (beyond what I found), Bottas' retirement lap, other stop laps and tyres, driver numbers (please double check) |
| **Simulated** | every individual lap time — generated so the cumulative times reproduce the official gaps. *I could not download real lap times (no internet in my environment)* |

For the true lap-by-lap data run `python scripts/export_csv.py` on your laptop (downloads from OpenF1).
Race = Abu Dhabi GP (Yas Marina, UAE), 6 Dec 2026, round 23, 58 laps. There is no "Dubai GP" in F1.

## 3. Files changed or added
| File | Change |
|---|---|
| `scripts/make_abu_dhabi_backup.py` | NEW – generates the CSV and checks it (code below) |
| `data/backup/abu_dhabi_gp_2026_reconstructed.csv`, `data/inbox/…` | NEW – 1,191 lap rows, session_key 99023 |
| `data/backup/README.md` | NEW – real / assumed / simulated note |
| `worker/app/transforms.py` | + function `extract_driver_names` |
| `worker/app/processor.py` | + `UPSERT_DRIVER_NAME`, and CSV files now also fill the `drivers` table |
| `api/app/main.py` | 1 line: `total_laps` only taken from replay state if it is the same session |
| `ui/app.js` | `?session_key=99023` support (2 small edits) |
| `tests/test_transforms.py` | + `test_abu_dhabi_backup_csv` |
| `README.md`, `.env.example` | notes |

## 4. How to use it
````bash
docker compose up --build
# the ingestor loads data/inbox/*.csv on its first tick (it is then moved to data/inbox/processed/; the backup copy stays in data/backup/)
# dashboard for this race:   http://localhost:8080/?session_key=99023
# plain http://localhost:8080 shows the API replay session (REPLAY_SESSION_KEY in .env)
docker compose exec postgres psql -U pitwall -c "select driver_number,lap_number,lap_time_s,position,gap_to_leader_s from laps where session_key=99023 and lap_number=58 order by position limit 5;"
````
Expected: positions 1–5 = drivers 3, 81, 12, 63, 1 (VER, PIA, ANT, RUS, NOR) with gaps 0 / 1.672 / 2.315 / 9.533 / 13.790.
One row is rejected on purpose: Lindblad's lap 1 has no lap time (he retired), so `rows_rejected_total{reason="missing_lap_time"}` = 1.
The CSV contains no pit-stop table, so the "Pit stop effect" panel stays empty for this session (pit stops come from the API path).

## 5. Code changes (copy these)

### 5.1 `worker/app/transforms.py` — add this function (above `parse_jolpica_results`)
````python
def extract_driver_names(rows: Iterable[Any]) -> list[dict]:
    """Driver rows from lap rows that carry a `name_acronym` column (CSV backup files)."""
    seen: dict[int, dict] = {}
    for raw in rows:
        if not isinstance(raw, dict):
            continue
        r = _normalize_keys(raw)
        num, acr = to_int(r.get("driver_number")), r.get("name_acronym")
        if num is not None and isinstance(acr, str) and acr.strip():
            seen[num] = {"driver_number": num, "name_acronym": acr.strip().upper(), "team_name": None}
    return list(seen.values())
````

### 5.2 `worker/app/processor.py` — two edits
(a) add next to the other SQL constants:
````python
UPSERT_DRIVER_NAME = """
INSERT INTO drivers (driver_number, name_acronym, team_name)
VALUES (%(driver_number)s, %(name_acronym)s, %(team_name)s)
ON CONFLICT (driver_number) DO UPDATE SET name_acronym = EXCLUDED.name_acronym,
    team_name = COALESCE(EXCLUDED.team_name, drivers.team_name)
"""
````
(b) in `handle_laps`, right after `res.add_rejected(cleaned)`:
````python
    names = T.extract_driver_names(rows) if meta.get("format") == "csv" else []
    if names:                       # CSV backup files carry driver acronyms -> dashboard shows VER instead of #3
        cur.executemany(UPSERT_DRIVER_NAME, names)
        res.rows_written["drivers"] = len(names)
````

### 5.3 `api/app/main.py` — in `state()` replace the `total_laps` line
````python
"total_laps": (ing.get("total_laps") if ing.get("session_key") == sk else None) or (cur["n"] if cur else None),
````

### 5.4 `ui/app.js` — two edits
(a) replace the `getJSON` line (near the top) with:
````javascript
const SK = new URLSearchParams(location.search).get('session_key');   // e.g. http://localhost:8080/?session_key=99023
const withSK = (u) => (SK ? u + (u.includes('?') ? '&' : '?') + 'session_key=' + encodeURIComponent(SK) : u);
const getJSON = async (u) => { const r = await fetch(withSK(u)); if (!r.ok) throw new Error(u + ' ' + r.status); return r.json(); };
````
(b) first line inside `function applySnapshot(s) {`:
````javascript
  if (SK) { scheduleRefresh(); return; }     // a fixed session was requested: ignore the default-session snapshot
````

### 5.5 `tests/test_transforms.py` — append
````python
def test_abu_dhabi_backup_csv():
    path = ROOT / "data" / "backup" / "abu_dhabi_gp_2026_reconstructed.csv"
    with open(path, newline="", encoding="utf-8") as fh:
        rows = list(csv.DictReader(fh))
    res = T.clean_lap_rows(rows)
    assert res.rejected == {"missing_lap_time": 1}                    # Lindblad: out on lap 1, no timed lap
    by = {}
    for r in res.valid:
        by.setdefault(r["driver_number"], []).append(r)
    total = lambda n: sum(r["lap_time_s"] for r in by[n])
    assert len(by[3]) == 58 and total(3) == pytest.approx(5256.635, abs=0.01)           # VER 1:27:36.635
    assert total(81) - total(3) == pytest.approx(1.672, abs=0.01)                      # PIA +1.672
    assert total(12) - total(3) == pytest.approx(2.315, abs=0.01)                      # ANT +2.315
    derived = T.derive_session([dict(r) for r in res.valid], [], [])
    final = sorted((l for l in derived if l["lap_number"] == 58), key=lambda l: l["position"])
    assert [l["driver_number"] for l in final[:5]] == [3, 81, 12, 63, 1]               # VER PIA ANT RUS NOR
    names = {d["driver_number"]: d["name_acronym"] for d in T.extract_driver_names(rows)}
    assert names[3] == "VER" and names[81] == "PIA" and len(names) == 22
````

## 6. The generator script `scripts/make_abu_dhabi_backup.py` (full code)
````python
"""Build the offline BACKUP CSV for the 2026 Abu Dhabi GP (Yas Marina, 6 Dec 2026, round 23, 58 laps).

IMPORTANT - what is real and what is simulated
  REAL (official results): winner Verstappen 1:27:36.635 (5256.635 s), Piastri +1.672, Antonelli +2.315, Russell +9.533,
        Norris +13.790 (after 5 s penalty), classified order 1-10 (VER PIA ANT RUS NOR HAM LEC HAD GAS BEA), 11th Colapinto,
        Hulkenberg 12th, Lawson 13th, Lindblad out on lap 1, Verstappen's 2nd stop on lap 34 onto softs, VER passes PIA on lap 57.
  ASSUMED: finishing order/gaps of the remaining cars, Bottas' retirement lap, all other stop laps and tyre choices,
        driver numbers (check them).
  SIMULATED: every individual lap time (they are generated so the cumulative race times reproduce the official gaps).
For the true lap-by-lap data run scripts/export_csv.py (downloads it from OpenF1).

    python scripts/make_abu_dhabi_backup.py
"""
import csv
import os
import random
from datetime import datetime, timedelta, timezone

SESSION_KEY = 99023            # pseudo key (real OpenF1 keys are different); 23 = round
LAPS = 58
WIN_TOTAL = 5256.635           # 1:27:36.635
START = datetime(2026, 12, 6, 13, 0, 0, tzinfo=timezone.utc)   # 17:00 local (UTC+4)
OUT = "abu_dhabi_gp_2026_reconstructed.csv"

# number, acronym, finish position, gap to winner (s) [real for 1-5, assumed after], retired after lap (None = finished)
FIELD = [
    (3, "VER", 1, 0.0, None), (81, "PIA", 2, 1.672, None), (12, "ANT", 3, 2.315, None), (63, "RUS", 4, 9.533, None),
    (1, "NOR", 5, 13.790, None), (44, "HAM", 6, 22.4, None), (16, "LEC", 7, 25.9, None), (6, "HAD", 8, 31.3, None),
    (10, "GAS", 9, 38.8, None), (87, "BEA", 10, 41.5, None), (43, "COL", 11, 47.0, None), (27, "HUL", 12, 52.6, None),
    (30, "LAW", 13, 58.1, None), (23, "ALB", 14, 63.4, None), (55, "SAI", 15, 66.9, None), (14, "ALO", 16, 71.2, None),
    (18, "STR", 17, 77.5, None), (31, "OCO", 18, 82.0, None), (5, "BOR", 19, 88.3, None), (11, "PER", 20, 94.6, None),
    (77, "BOT", None, None, 30),        # assumed retirement lap (hydraulics reported)
    (41, "LIN", None, None, 0),         # real: out on lap 1 (no timed lap)
]
COMPOUNDS = ["SOFT", "MEDIUM", "HARD"]
OFFSET = {"SOFT": -0.5, "MEDIUM": 0.0, "HARD": 0.4}
DEG = {"SOFT": 0.07, "MEDIUM": 0.045, "HARD": 0.03}


def fixed(c):          # laps that must not be rescaled (lap 1, in-laps, out-laps)
    return {1} | set(c["stops"]) | {s + 1 for s in c["stops"]}


def build():
    rng = random.Random(2026)
    cars = {}
    for idx, (num, acr, fin, gap, retire) in enumerate(FIELD):
        last = LAPS if retire is None else retire
        if acr == "VER":
            stops = [16, 34]                    # lap 34 = real second stop
        elif retire == 0:
            stops = []
        else:
            stops = sorted(rng.sample(range(12, 44), rng.choice([1, 2])))
            while any(b - a < 12 for a, b in zip(stops, stops[1:])):
                stops = sorted(rng.sample(range(12, 44), 2))
        stops = [s for s in stops if s < last]
        plan = ["SOFT", "MEDIUM", "HARD"] if idx % 2 else ["MEDIUM", "HARD", "SOFT"]
        if acr == "VER":
            plan = ["MEDIUM", "HARD", "SOFT"]   # real: softs after the 2nd stop
        base = 88.3 + 0.07 * (fin or 21) + rng.uniform(-0.1, 0.1)
        times, comps, stint = [], [], 0
        for lap in range(1, last + 1):
            if stint < len(stops) and lap > stops[stint]:
                stint += 1
            comp = plan[stint]
            age = lap - (1 if stint == 0 else stops[stint - 1] + 1)
            t = base + OFFSET[comp] + DEG[comp] * age - 0.02 * lap + rng.gauss(0, 0.18)
            if lap == 1:
                t += 7.0
            if lap in stops:
                t += 9.5                         # in-lap
            if lap - 1 in stops:
                t += 11.5                        # out-lap
            times.append(t)
            comps.append(comp)
        cars[num] = dict(acr=acr, fin=fin, gap=gap, last=last, stops=stops, times=times, comps=comps)

    def rescale(c, target):
        free = [i for i in range(len(c["times"])) if (i + 1) not in fixed(c) and (i + 1) <= c["last"]]
        diff = target - sum(c["times"])
        for i in free:
            c["times"][i] += diff / len(free)

    for num, c in cars.items():
        if c["fin"]:
            rescale(c, WIN_TOTAL + c["gap"])
    # Real story: Piastri leads, Verstappen passes him on lap 57 (penultimate lap) and wins by 1.672 s
    ver, pia = cars[3], cars[81]
    ver["times"][55:58] = [pia["times"][55] - 0.6, pia["times"][56] - 1.9, pia["times"][57] - 0.672]
    free = [i for i in range(55) if (i + 1) not in fixed(ver)]
    target55 = sum(pia["times"][:55]) + 1.5          # VER 1.5 s behind PIA after lap 55
    shift = (target55 - sum(ver["times"][:55])) / len(free)      # computed ONCE
    for i in free:
        ver["times"][i] += shift
    return cars


def checks(cars):
    cum = {n: sum(c["times"]) for n, c in cars.items() if c["fin"]}
    order = [n for n, _ in sorted(cum.items(), key=lambda kv: kv[1])]
    expected = [n for n, *_ in sorted((f for f in FIELD if f[2]), key=lambda f: f[2])]
    assert order == expected, (order, expected)
    assert abs(cum[3] - WIN_TOTAL) < 1e-6 and abs(cum[81] - cum[3] - 1.672) < 1e-6 and abs(cum[12] - cum[3] - 2.315) < 1e-6
    at = lambda n, k: sum(cars[n]["times"][:k])
    assert at(81, 56) < at(3, 56) and at(3, 57) < at(81, 57), "VER must pass PIA on lap 57"
    allt = [t for c in cars.values() for i, t in enumerate(c["times"]) if (i + 1) not in fixed(c)]
    assert 84 < min(allt) and max(allt) < 100, (min(allt), max(allt))


def fmt(t):
    m = int(t // 60)
    return f"{m}:{t - 60 * m:06.3f}"


def write(cars, folder):
    os.makedirs(folder, exist_ok=True)
    path = os.path.join(folder, OUT)
    with open(path, "w", newline="", encoding="utf-8") as fh:
        w = csv.writer(fh)
        w.writerow(["session_key", "driver_number", "name_acronym", "lap_number", "lap_time", "sector1", "sector2", "sector3",
                    "date_start", "is_pit_out_lap", "compound"])
        for num, acr, *_ in FIELD:
            c, clock = cars[num], START
            if c["last"] == 0:                                   # Lindblad: lap 1 never completed -> no lap time
                w.writerow([SESSION_KEY, num, acr, 1, "", "", "", "", clock.isoformat(), "false", "MEDIUM"])
                continue
            for lap, t in enumerate(c["times"], 1):
                s1, s2 = t * 0.29, t * 0.41
                w.writerow([SESSION_KEY, num, acr, lap, fmt(t), f"{s1:.3f}", f"{s2:.3f}", f"{t - s1 - s2:.3f}",
                            clock.isoformat(), str((lap - 1) in c["stops"]).lower(), c["comps"][lap - 1]])
                clock += timedelta(seconds=t)
    return path


if __name__ == "__main__":
    cars = build()
    checks(cars)
    for folder in ("data/backup", "data/inbox"):
        print("wrote", write(cars, folder))
    print("checks OK: official order + winner time + gaps reproduced; VER passes PIA on lap 57")

````

## 7. First lines of the CSV (full file in the zip, 1,191 rows)
````csv
session_key,driver_number,name_acronym,lap_number,lap_time,sector1,sector2,sector3,date_start,is_pit_out_lap,compound
99023,3,VER,1,1:35.058,27.567,38.974,28.517,2026-12-06T13:00:00+00:00,false,MEDIUM
99023,3,VER,2,1:30.221,26.164,36.991,27.066,2026-12-06T13:01:35.058290+00:00,false,MEDIUM
99023,3,VER,3,1:30.303,26.188,37.024,27.091,2026-12-06T13:03:05.279679+00:00,false,MEDIUM
99023,3,VER,4,1:30.210,26.161,36.986,27.063,2026-12-06T13:04:35.582873+00:00,false,MEDIUM
99023,3,VER,5,1:30.341,26.199,37.040,27.102,2026-12-06T13:06:05.793123+00:00,false,MEDIUM
...
99023,77,BOT,29,1:30.522,26.251,37.114,27.157,2026-12-06T13:42:13.000566+00:00,false,MEDIUM
99023,77,BOT,30,1:30.251,26.173,37.003,27.075,2026-12-06T13:43:43.522508+00:00,false,MEDIUM
99023,41,LIN,1,,,,,2026-12-06T13:00:00+00:00,false,MEDIUM
````

## 8. Real API download script `scripts/export_csv.py` (full code)
````python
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

````
