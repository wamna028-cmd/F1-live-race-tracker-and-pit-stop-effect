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
