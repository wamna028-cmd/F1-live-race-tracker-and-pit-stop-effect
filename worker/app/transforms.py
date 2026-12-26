"""Pure, dependency-free transformation functions (no I/O) so they are easy to unit test.

Pipeline order used by the worker:
    clean_*_rows -> dedupe_laps -> (DB upsert) -> derive_session -> compute_pit_effects
"""
from __future__ import annotations

import math
import re
from dataclasses import dataclass, field
from bisect import bisect_right
from datetime import datetime, timedelta, timezone
from statistics import mean
from typing import Any, Iterable

MIN_LAP_S = 10.0          # anything faster is physically impossible for an F1 lap
MAX_LAP_S = 600.0         # anything slower is an absurd value (red-flag laps are filtered upstream)
MAX_SECTOR_S = 300.0
MAX_PIT_S = 600.0
MAX_SPEED_KMH = 450.0
MPH_TO_KMH = 1.609344
MS_TO_KMH = 3.6
PIT_WINDOW = 3            # laps before / after a stop used for the pit-stop effect

_TIME_RE = re.compile(r"^(?:(?:(\d+):)?(\d+):)?(\d+(?:\.\d+)?)$")

COMPOUNDS = {
    "SOFT": "SOFT", "S": "SOFT", "MEDIUM": "MEDIUM", "M": "MEDIUM", "HARD": "HARD", "H": "HARD",
    "INTERMEDIATE": "INTERMEDIATE", "INTER": "INTERMEDIATE", "I": "INTERMEDIATE", "WET": "WET", "W": "WET",
}


# --------------------------------------------------------------------------- scalars
def parse_time(value: Any) -> float | None:
    """'1:32.4' -> 92.4, '92.4' -> 92.4, 92 -> 92.0, '1:02:03.5' -> 3723.5. Unparseable -> None."""
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        return float(value) if math.isfinite(value) else None
    s = str(value).strip().replace(",", ".")
    if not s or s.lower() in {"nan", "null", "none", "-", "n/a", "na"}:
        return None
    sign = 1.0
    if s.startswith("-"):
        sign, s = -1.0, s[1:].strip()
    m = _TIME_RE.match(s)
    if not m:
        return None
    hours, minutes, seconds = m.groups()
    secs = float(seconds)
    if (hours or minutes) and secs >= 60:
        return None
    total = int(hours or 0) * 3600 + int(minutes or 0) * 60 + secs
    return sign * total


def format_lap_time(seconds: float, decimals: int = 3) -> str:
    """92.4 -> '1:32.400' (decimals=3) or '1:32.4' (decimals=1)."""
    minutes = int(seconds // 60)
    width = 3 + decimals
    return f"{minutes}:{seconds - 60 * minutes:0{width}.{decimals}f}"


def parse_utc(value: Any) -> datetime | None:
    """Parse ISO-8601 into an aware UTC datetime (naive input is assumed to be UTC)."""
    if value in (None, ""):
        return None
    if isinstance(value, datetime):
        dt = value
    else:
        s = str(value).strip()
        if s.endswith("Z"):
            s = s[:-1] + "+00:00"
        try:
            dt = datetime.fromisoformat(s)
        except ValueError:
            return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def to_int(value: Any) -> int | None:
    if value is None or isinstance(value, bool) or value == "":
        return None
    try:
        f = float(str(value).strip())
    except ValueError:
        return None
    if not math.isfinite(f) or f != int(f):
        return None
    return int(f)


def to_bool(value: Any) -> bool:
    if isinstance(value, bool):
        return value
    return str(value).strip().lower() in {"true", "1", "yes", "y", "t"}


def to_kmh(value: Any, unit: str = "kmh") -> float | None:
    """Convert a speed to km/h. unit in {'kmh','mph','ms'}. Implausible values -> None."""
    try:
        v = float(str(value).strip())
    except (TypeError, ValueError):
        return None
    if not math.isfinite(v):
        return None
    factor = {"kmh": 1.0, "mph": MPH_TO_KMH, "ms": MS_TO_KMH}[unit]
    kmh = v * factor
    return round(kmh, 1) if 0 < kmh <= MAX_SPEED_KMH else None


def normalize_compound(value: Any) -> str | None:
    if value is None:
        return None
    return COMPOUNDS.get(str(value).strip().upper())


def _first(row: dict, keys: Iterable[str]) -> Any:
    for k in keys:
        if k in row and row[k] not in (None, ""):
            return row[k]
    return None


# --------------------------------------------------------------------------- cleaning
MAX_REJECT_SAMPLES = 20   # raw rejected rows kept per batch (the per-reason counters are always exact)


def _sample(row: Any) -> dict:
    """A small JSON-safe copy of a rejected raw row (values cut to 120 chars)."""
    if isinstance(row, dict):
        return {str(k)[:60]: (v if isinstance(v, (int, float, bool)) or v is None else str(v)[:120]) for k, v in list(row.items())[:30]}
    return {"value": str(row)[:200]}


@dataclass
class CleanResult:
    valid: list[dict] = field(default_factory=list)
    rejected: dict[str, int] = field(default_factory=dict)
    samples: list[dict] = field(default_factory=list)     # [{"reason": ..., "row": {...}}] (at most MAX_REJECT_SAMPLES)

    def reject(self, reason: str, n: int = 1, row: Any = None) -> None:
        self.rejected[reason] = self.rejected.get(reason, 0) + n
        if row is not None and len(self.samples) < MAX_REJECT_SAMPLES:
            self.samples.append({"reason": reason, "row": _sample(row)})

    @property
    def rejected_total(self) -> int:
        return sum(self.rejected.values())


def _normalize_keys(row: dict) -> dict:
    return {str(k).strip().lower(): (v.strip() if isinstance(v, str) else v) for k, v in row.items() if k is not None}


def dedupe_laps(rows: list[dict]) -> tuple[list[dict], int]:
    """Drop repeated (session_key, driver_number, lap_number); the LAST occurrence wins."""
    seen: dict[tuple, dict] = {}
    for r in rows:
        seen[(r["session_key"], r["driver_number"], r["lap_number"])] = r
    return list(seen.values()), len(rows) - len(seen)


def clean_lap_rows(rows: Iterable[Any], default_session_key: int | None = None) -> CleanResult:
    """Validate, convert and de-duplicate raw lap rows (OpenF1 JSON or CSV dicts)."""
    res = CleanResult()
    cleaned: list[dict] = []
    for raw in rows:
        if not isinstance(raw, dict):
            res.reject("not_an_object", row=raw)
            continue
        r = _normalize_keys(raw)
        sk = to_int(_first(r, ("session_key", "session"))) or default_session_key
        driver = to_int(_first(r, ("driver_number", "car_number")))
        lap = to_int(_first(r, ("lap_number", "lap")))
        if sk is None:
            res.reject("missing_session_key", row=raw)
            continue
        if driver is None:
            res.reject("missing_driver_number", row=raw)
            continue
        if lap is None or lap < 1:
            res.reject("invalid_lap_number", row=raw)
            continue
        raw_time = _first(r, ("lap_duration", "lap_time", "laptime", "lap_time_s"))
        if raw_time is None:
            res.reject("missing_lap_time", row=raw)
            continue
        t = parse_time(raw_time)
        if t is None:
            res.reject("invalid_lap_time", row=raw)
            continue
        if t <= 0:
            res.reject("non_positive_lap_time", row=raw)
            continue
        if not (MIN_LAP_S <= t <= MAX_LAP_S):
            res.reject("implausible_lap_time", row=raw)
            continue

        def sector(*keys):
            v = parse_time(_first(r, keys))
            return round(v, 3) if v is not None and 0 < v <= MAX_SECTOR_S else None

        speed = None
        for key, unit in (("st_speed", "kmh"), ("speed_trap_kmh", "kmh"), ("speed_trap_mph", "mph"), ("speed_trap_ms", "ms")):
            if r.get(key) not in (None, ""):
                speed = to_kmh(r[key], unit)
                break
        cleaned.append({
            "session_key": sk, "driver_number": driver, "lap_number": lap,
            "lap_time_s": round(t, 3),
            "sector1_s": sector("duration_sector_1", "sector1", "s1", "sector_1"),
            "sector2_s": sector("duration_sector_2", "sector2", "s2", "sector_2"),
            "sector3_s": sector("duration_sector_3", "sector3", "s3", "sector_3"),
            "date_start": parse_utc(_first(r, ("date_start", "timestamp"))),
            "is_pit_out_lap": to_bool(r.get("is_pit_out_lap", False)),
            "speed_trap_kmh": speed,
            "tyre_compound": normalize_compound(_first(r, ("compound", "tyre_compound", "tyre"))),
        })
    res.valid, dupes = dedupe_laps(cleaned)
    if dupes:
        res.reject("duplicate", dupes)
    return res


def clean_pit_rows(rows: Iterable[Any], default_session_key: int | None = None) -> CleanResult:
    res = CleanResult()
    seen: dict[tuple, dict] = {}
    n_in = 0
    for raw in rows:
        n_in += 1
        if not isinstance(raw, dict):
            res.reject("not_an_object", row=raw)
            continue
        r = _normalize_keys(raw)
        sk = to_int(r.get("session_key")) or default_session_key
        driver, lap = to_int(r.get("driver_number")), to_int(r.get("lap_number"))
        if sk is None or driver is None or lap is None or lap < 1:
            res.reject("missing_key_field", row=raw)
            continue
        dur = parse_time(_first(r, ("pit_duration", "lane_duration", "stop_duration")))
        if dur is not None and not (0 < dur <= MAX_PIT_S):
            res.reject("implausible_pit_duration", row=raw)
            continue
        seen[(sk, driver, lap)] = {"session_key": sk, "driver_number": driver, "lap_number": lap,
                                   "pit_duration_s": round(dur, 3) if dur is not None else None}
    res.valid = list(seen.values())
    dupes = n_in - res.rejected_total - len(res.valid)
    if dupes > 0:
        res.reject("duplicate", dupes)
    return res


def clean_stint_rows(rows: Iterable[Any], default_session_key: int | None = None) -> CleanResult:
    res = CleanResult()
    seen: dict[tuple, dict] = {}
    n_in = 0
    for raw in rows:
        n_in += 1
        if not isinstance(raw, dict):
            res.reject("not_an_object", row=raw)
            continue
        r = _normalize_keys(raw)
        sk = to_int(r.get("session_key")) or default_session_key
        driver, stint = to_int(r.get("driver_number")), to_int(r.get("stint_number"))
        start, end = to_int(r.get("lap_start")), to_int(r.get("lap_end"))
        if sk is None or driver is None or stint is None or start is None or start < 1:
            res.reject("missing_key_field", row=raw)
            continue
        if end is not None and end < start:
            res.reject("lap_end_before_start", row=raw)
            continue
        seen[(sk, driver, stint)] = {
            "session_key": sk, "driver_number": driver, "stint_number": stint,
            "compound": normalize_compound(r.get("compound")), "lap_start": start, "lap_end": end,
            "tyre_age_at_start": to_int(r.get("tyre_age_at_start")),
        }
    res.valid = list(seen.values())
    dupes = n_in - res.rejected_total - len(res.valid)
    if dupes > 0:
        res.reject("duplicate", dupes)
    return res


def clean_position_rows(rows: Iterable[Any], default_session_key: int | None = None) -> CleanResult:
    """OpenF1 /position rows: {session_key, driver_number, date, position}."""
    res = CleanResult()
    seen: dict[tuple, dict] = {}
    n_in = 0
    for raw in rows:
        n_in += 1
        if not isinstance(raw, dict):
            res.reject("not_an_object", row=raw)
            continue
        r = _normalize_keys(raw)
        sk = to_int(r.get("session_key")) or default_session_key
        driver, pos, when = to_int(r.get("driver_number")), to_int(r.get("position")), parse_utc(r.get("date"))
        if sk is None or driver is None or pos is None or when is None:
            res.reject("missing_key_field", row=raw)
            continue
        if not 1 <= pos <= 30:
            res.reject("implausible_position", row=raw)
            continue
        seen[(sk, driver, when)] = {"session_key": sk, "driver_number": driver, "date": when, "position": pos}
    res.valid = list(seen.values())
    dupes = n_in - res.rejected_total - len(res.valid)
    if dupes > 0:
        res.reject("duplicate", dupes)
    return res


def clean_driver_rows(rows: Iterable[Any]) -> CleanResult:
    res = CleanResult()
    seen: dict[int, dict] = {}
    for raw in rows:
        if not isinstance(raw, dict):
            res.reject("not_an_object", row=raw)
            continue
        r = _normalize_keys(raw)
        num = to_int(r.get("driver_number"))
        acr = (r.get("name_acronym") or "").strip() if isinstance(r.get("name_acronym"), str) else None
        if num is None or not acr:
            res.reject("missing_key_field", row=raw)
            continue
        seen[num] = {"driver_number": num, "name_acronym": acr.upper(), "team_name": r.get("team_name")}
    res.valid = list(seen.values())
    return res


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


def parse_jolpica_results(payload: Any) -> CleanResult:
    """Ergast/Jolpica JSON -> race_results rows. Raises ValueError on structurally invalid payloads."""
    try:
        races = payload["MRData"]["RaceTable"]["Races"]
    except (KeyError, TypeError) as exc:
        raise ValueError(f"not a Jolpica results payload: {exc!r}") from exc
    res = CleanResult()
    for race in races:
        season, rnd = to_int(race.get("season")), to_int(race.get("round"))
        for item in race.get("Results", []):
            pos = to_int(item.get("position"))
            if season is None or rnd is None or pos is None:
                res.reject("missing_key_field", row=item)
                continue
            drv = item.get("Driver") or {}
            try:
                points = float(item.get("points", 0))
            except (TypeError, ValueError):
                points = None
            res.valid.append({
                "season": season, "round": rnd, "position": pos,
                "driver_number": to_int(drv.get("permanentNumber")), "driver_code": drv.get("code"),
                "points": points, "status": item.get("status"), "laps": to_int(item.get("laps")),
            })
    return res


# --------------------------------------------------------------------------- derived fields
def derive_session(laps: list[dict], stints: list[dict], pit_stops: list[dict], positions: list[dict] | None = None) -> list[dict]:
    """Recompute every derived lap field for one session.

    position                   : OpenF1 /position value in force when the lap ends (date_start + lap time);
                                 fallback = rank of cumulative race time (drivers with gap-free laps 1..n).
    gap_to_leader_s            : cumulative race time minus the leader's, at the end of each lap.
    delta_to_best_s            : lap time minus the driver's own best lap.
    tyre_compound / tyre_age   : looked up from stints.
    is_pit_lap / is_pit_out_lap, is_fastest_lap.
    Deterministic and order independent, which is what makes batch processing idempotent.
    """
    pit_laps: dict[int, set[int]] = {}
    for p in pit_stops:
        pit_laps.setdefault(p["driver_number"], set()).add(p["lap_number"])
    stints_by_driver: dict[int, list[dict]] = {}
    for s in stints:
        stints_by_driver.setdefault(s["driver_number"], []).append(s)

    by_driver: dict[int, list[dict]] = {}
    for lap in laps:
        by_driver.setdefault(lap["driver_number"], []).append(lap)

    cum: dict[tuple[int, int], float] = {}
    best: dict[int, float] = {}
    for d, rows in by_driver.items():
        rows.sort(key=lambda r: r["lap_number"])
        best[d] = min(r["lap_time_s"] for r in rows)
        running, expected, contiguous = 0.0, 1, True
        for r in rows:
            if r["lap_number"] != expected:
                contiguous = False
            expected = r["lap_number"] + 1
            if contiguous:
                running += r["lap_time_s"]
                cum[(d, r["lap_number"])] = running

    by_lap: dict[int, list[tuple[float, int]]] = {}
    for (d, n), c in cum.items():
        by_lap.setdefault(n, []).append((c, d))
    position: dict[tuple[int, int], int] = {}
    gap: dict[tuple[int, int], float] = {}
    for n, lst in by_lap.items():
        lst.sort()
        lead, rank, prev = lst[0][0], 0, None
        for i, (c, d) in enumerate(lst, 1):
            if prev is None or c != prev:
                rank = i
            prev = c
            position[(d, n)] = rank
            gap[(d, n)] = round(c - lead, 3)

    pos_times: dict[int, list] = {}
    pos_values: dict[int, list] = {}
    for p in sorted(positions or [], key=lambda p: p["date"]):
        pos_times.setdefault(p["driver_number"], []).append(p["date"])
        pos_values.setdefault(p["driver_number"], []).append(p["position"])

    def api_position(d, lap):
        times, start = pos_times.get(d), lap.get("date_start")
        if not times or start is None:
            return None
        i = bisect_right(times, start + timedelta(seconds=lap["lap_time_s"])) - 1
        return pos_values[d][i] if i >= 0 else None

    fastest = min((l["lap_time_s"] for l in laps), default=None)
    out: list[dict] = []
    for d, rows in by_driver.items():
        for r in rows:
            n = r["lap_number"]
            new = dict(r)
            api_pos = api_position(d, r)
            new["position"] = api_pos if api_pos is not None else position.get((d, n), r.get("position"))
            new["gap_to_leader_s"] = gap.get((d, n))
            new["delta_to_best_s"] = round(r["lap_time_s"] - best[d], 3)
            new["is_pit_lap"] = n in pit_laps.get(d, ())
            new["is_pit_out_lap"] = bool(r.get("is_pit_out_lap")) or (n - 1) in pit_laps.get(d, ())
            new["is_fastest_lap"] = fastest is not None and r["lap_time_s"] == fastest
            comp, age = r.get("tyre_compound"), r.get("tyre_age")
            for s in stints_by_driver.get(d, ()):
                if s["lap_start"] <= n <= (s["lap_end"] if s["lap_end"] is not None else 10**6):
                    comp = s["compound"] or comp
                    age = n - s["lap_start"] + (s.get("tyre_age_at_start") or 0)
                    break
            new["tyre_compound"], new["tyre_age"] = comp, age
            out.append(new)
    return out


def pit_effect(driver_laps: dict[int, dict], pit_lap: int, all_pit_laps: set[int], window: int = PIT_WINDOW) -> dict | None:
    """Effect of the stop on lap `pit_lap`.

    position_before = position at lap pit_lap-1, position_after = position at lap pit_lap+window.
    positions_change = before - after (positive = positions gained).
    avg_lap_before_s: mean of laps pit_lap-window..pit_lap-1; avg_lap_after_s: mean of laps pit_lap+1..pit_lap+window,
    both excluding in-laps and out-laps (of this and any other stop). Returns None while the window is incomplete.
    """
    before, after = driver_laps.get(pit_lap - 1), driver_laps.get(pit_lap + window)
    if before is None or after is None:
        return None
    if any((pit_lap + i) not in driver_laps for i in range(1, window + 1)):
        return None
    pb, pa = before.get("position"), after.get("position")
    if pb is None or pa is None:
        return None
    excluded = set(all_pit_laps) | {p + 1 for p in all_pit_laps}
    bl = [driver_laps[n]["lap_time_s"] for n in range(pit_lap - window, pit_lap) if n in driver_laps and n not in excluded]
    al = [driver_laps[n]["lap_time_s"] for n in range(pit_lap + 1, pit_lap + window + 1) if n in driver_laps and n not in excluded]
    return {
        "position_before": pb, "position_after": pa, "positions_change": pb - pa,
        "avg_lap_before_s": round(mean(bl), 3) if bl else None,
        "avg_lap_after_s": round(mean(al), 3) if al else None,
    }


_NO_EFFECT = {"position_before": None, "position_after": None, "positions_change": None,
              "avg_lap_before_s": None, "avg_lap_after_s": None}


def compute_pit_effects(derived_laps: list[dict], pit_stops: list[dict]) -> list[dict]:
    """One dict per pit stop (keys + effect fields; effect fields are None until the window is complete)."""
    laps_by_driver: dict[int, dict[int, dict]] = {}
    for l in derived_laps:
        laps_by_driver.setdefault(l["driver_number"], {})[l["lap_number"]] = l
    pit_laps: dict[int, set[int]] = {}
    for p in pit_stops:
        pit_laps.setdefault(p["driver_number"], set()).add(p["lap_number"])
    out = []
    for p in pit_stops:
        d = p["driver_number"]
        eff = pit_effect(laps_by_driver.get(d, {}), p["lap_number"], pit_laps[d]) or _NO_EFFECT
        out.append({"session_key": p["session_key"], "driver_number": d, "lap_number": p["lap_number"], **eff})
    return out


def fastest_lap(laps: list[dict]) -> dict | None:
    """Fastest lap (ties: earliest lap, lowest driver number)."""
    if not laps:
        return None
    return min(laps, key=lambda l: (l["lap_time_s"], l["lap_number"], l["driver_number"]))
