"""Deterministic synthetic Grand Prix in OpenF1/Jolpica JSON shape.

Used (a) as automatic fallback when the public APIs are unreachable and (b) by scripts/burst.py.
Standalone module (stdlib only) so tests can import it by path.
"""
from __future__ import annotations

import json
import random
from datetime import datetime, timedelta, timezone

GRID = [  # number, acronym, full name, team
    (1, "VER", "Max Verstappen", "Red Bull Racing"), (11, "PER", "Sergio Perez", "Red Bull Racing"),
    (44, "HAM", "Lewis Hamilton", "Mercedes"), (63, "RUS", "George Russell", "Mercedes"),
    (16, "LEC", "Charles Leclerc", "Ferrari"), (55, "SAI", "Carlos Sainz", "Ferrari"),
    (4, "NOR", "Lando Norris", "McLaren"), (81, "PIA", "Oscar Piastri", "McLaren"),
    (14, "ALO", "Fernando Alonso", "Aston Martin"), (18, "STR", "Lance Stroll", "Aston Martin"),
    (10, "GAS", "Pierre Gasly", "Alpine"), (31, "OCO", "Esteban Ocon", "Alpine"),
    (23, "ALB", "Alexander Albon", "Williams"), (2, "SAR", "Logan Sargeant", "Williams"),
    (77, "BOT", "Valtteri Bottas", "Alfa Romeo"), (24, "ZHO", "Zhou Guanyu", "Alfa Romeo"),
    (22, "TSU", "Yuki Tsunoda", "AlphaTauri"), (21, "DEV", "Nyck de Vries", "AlphaTauri"),
    (20, "MAG", "Kevin Magnussen", "Haas F1 Team"), (27, "HUL", "Nico Hulkenberg", "Haas F1 Team"),
]
COMPOUND_DELTA = {"SOFT": -0.7, "MEDIUM": 0.0, "HARD": 0.5}
DEG_PER_LAP = {"SOFT": 0.075, "MEDIUM": 0.045, "HARD": 0.03}


class OfflineRace:
    def __init__(self, session_key: int = 9161, total_laps: int = 57, seed: int = 2024, safety_car=(31, 34)):
        self.session_key, self.total_laps, self.safety_car = session_key, total_laps, safety_car
        rng = random.Random(seed)
        start = datetime(2023, 9, 17, 12, 0, tzinfo=timezone.utc)
        self._laps: dict[int, list[dict]] = {}
        self._pits: list[dict] = []
        self._stints: list[dict] = []
        self._ends: dict[int, list] = {}
        for idx, (num, *_rest) in enumerate(GRID):
            base = 91.0 + idx * 0.11 + rng.uniform(-0.15, 0.15)
            n_stops = rng.choice([1, 2, 2])
            stop_laps = sorted(rng.sample(range(11, total_laps - 10), n_stops))
            while any(b - a < 12 for a, b in zip(stop_laps, stop_laps[1:])):
                stop_laps = sorted(rng.sample(range(11, total_laps - 10), n_stops))
            plan = ["MEDIUM", "HARD", "SOFT"] if rng.random() < 0.5 else ["SOFT", "MEDIUM", "HARD"]
            bounds = [1] + [s + 1 for s in stop_laps]
            for i, lap_start in enumerate(bounds):
                lap_end = stop_laps[i] if i < len(stop_laps) else total_laps
                self._stints.append({"session_key": session_key, "driver_number": num, "stint_number": i + 1,
                                     "compound": plan[i], "lap_start": lap_start, "lap_end": lap_end,
                                     "tyre_age_at_start": 0})
            pit_loss = {s: round(rng.uniform(21.0, 24.5), 1) for s in stop_laps}
            for s, dur in pit_loss.items():
                self._pits.append({"session_key": session_key, "driver_number": num, "lap_number": s, "pit_duration": dur})
            clock, rows, cum = start + timedelta(seconds=idx * 0.2), [], 0.0
            self._ends[num] = []
            stint_i = 0
            for lap in range(1, total_laps + 1):
                if stint_i < len(stop_laps) and lap > stop_laps[stint_i]:
                    stint_i += 1
                comp = plan[stint_i]
                age = lap - bounds[stint_i]
                t = base + COMPOUND_DELTA[comp] + DEG_PER_LAP[comp] * age - 0.03 * lap + rng.gauss(0, 0.25)
                if lap == 1:
                    t += 6.0
                if self.safety_car[0] <= lap <= self.safety_car[1]:
                    t *= 1.38
                if lap in pit_loss:
                    t += pit_loss[lap] * 0.45
                if lap - 1 in pit_loss:
                    t += pit_loss[lap - 1] * 0.55
                t = round(t, 3)
                s1, s2 = round(t * 0.29, 3), round(t * 0.41, 3)
                s3 = round(t - s1 - s2, 3)
                row = {"session_key": session_key, "driver_number": num, "lap_number": lap, "lap_duration": t,
                       "duration_sector_1": s1 if rng.random() > 0.02 else None, "duration_sector_2": s2,
                       "duration_sector_3": s3, "date_start": clock.isoformat(),
                       "is_pit_out_lap": (lap - 1) in pit_loss, "st_speed": rng.randint(290, 325)}
                rows.append(row)
                clock += timedelta(seconds=t)
                cum += t
                self._ends[num].append((lap, clock, cum))
            self._laps[num] = rows
        by_lap: dict[int, list] = {}
        for num, ends in self._ends.items():
            for lap, when, cum in ends:
                by_lap.setdefault(lap, []).append((cum, num, when))
        self._positions = [
            {"session_key": session_key, "driver_number": num, "date": when.isoformat(), "position": rank}
            for lst in by_lap.values() for rank, (_c, num, when) in enumerate(sorted(lst), 1)]
        self._positions.sort(key=lambda r: r["date"])

    # --- API-shaped accessors (all return JSON bytes, like an HTTP response body)
    def drivers_json(self) -> bytes:
        return json.dumps([{"session_key": self.session_key, "driver_number": n, "name_acronym": a,
                            "full_name": f, "team_name": t} for n, a, f, t in GRID]).encode()

    def stints_json(self) -> bytes:
        return json.dumps(self._stints).encode()

    def laps_json(self, driver: int, lo: int, hi: int | None) -> bytes:
        hi = hi or self.total_laps
        return json.dumps([r for r in self._laps[driver] if lo <= r["lap_number"] <= hi]).encode()

    def positions_json(self, date_from: datetime | None, date_to: datetime | None, drivers=None) -> bytes:
        """/position rows with date_from <= date <= date_to (None = open ended)."""
        out = []
        for r in self._positions:
            when = datetime.fromisoformat(r["date"])
            if (date_from is None or when >= date_from) and (date_to is None or when <= date_to) \
                    and (drivers is None or r["driver_number"] in drivers):
                out.append(r)
        return json.dumps(out).encode()

    def pit_json(self, lo: int, hi: int | None) -> bytes:
        hi = hi or self.total_laps
        return json.dumps([p for p in self._pits if lo <= p["lap_number"] <= hi]).encode()

    def results_json(self, season: int = 2023, rnd: int = 15) -> bytes:
        order = sorted(self._laps, key=lambda n: sum(r["lap_duration"] for r in self._laps[n]))
        results = []
        for pos, n in enumerate(order, 1):
            code = next(a for num, a, *_ in GRID if num == n)
            results.append({"position": str(pos), "points": str(max(0, 26 - pos * 1.3) // 1), "status": "Finished",
                            "laps": str(self.total_laps), "Driver": {"code": code, "permanentNumber": str(n)}})
        return json.dumps({"MRData": {"RaceTable": {"season": str(season), "round": str(rnd),
                                                    "Races": [{"season": str(season), "round": str(rnd), "Results": results}]}}}).encode()

    def driver_numbers(self) -> list[int]:
        return [g[0] for g in GRID]
