# Amna Waseem (2025-AI-185) — Task File
**Proposal responsibility:** PostgreSQL schema, pit-stop effect calculation, FastAPI + WebSocket, Redis pub/sub, race dashboard, Prometheus + Grafana.

## What you deliver and what you receive
| You deliver to Khadija | You receive from Khadija |
|---|---|
| `db/init.sql` (tables + unique keys), `derive_session` / `pit_effect` / `compute_pit_effects`, `recompute_session` + upsert SQL in `processor.py` | Batches processed by workers: clean rows in PostgreSQL, an event on Redis channel `pitwall:events` after each batch, worker metrics on :8000, ingestor metrics in the Pushgateway |

## Your pipeline from the database to the end user
**Schema** (STEP 1) → **derived fields** (STEP 2) → **pit-stop effect** (STEP 3) → **idempotent write** (STEP 4) → **REST API** (STEP 5) → **Redis → WebSocket** (STEP 6) → **dashboard** (STEP 7) → **Prometheus/Grafana** (STEP 8) → **scaling + verify** (STEP 9).

You can start without Khadija: STEP 1-3 need only the files and the unit tests, and `scripts/try_api.py` shows the transformations on real OpenF1 data.

---
## STEP 1 — PostgreSQL schema
**Goal:** Create all tables with the right keys: batches, drivers, laps, stints, positions, pit_stops, race_results, dead_letter_batches, kv_state. UNIQUE(session_key, driver_number, lap_number) on laps and pit_stops is what makes the upserts idempotent. Add useful indexes.

**Files for this step:**
- `db/init.sql` — executed automatically by the postgres image on first start

**Run / check:**
````bash
docker compose up -d postgres
docker compose exec postgres psql -U pitwall -c "\dt"
docker compose exec postgres psql -U pitwall -c "\d laps"
````

**You should see:** 9 tables; laps shows the unique constraint. (If you change the schema later: docker compose down -v to recreate the volume.)

### Code
#### `db/init.sql`  
*executed automatically by the postgres image on first start*
````sql
-- PitWall schema. Executed once by the postgres image (docker-entrypoint-initdb.d).
CREATE TABLE IF NOT EXISTS batches (
    batch_id    TEXT PRIMARY KEY,
    source      TEXT NOT NULL,
    kind        TEXT NOT NULL,
    file_path   TEXT NOT NULL,
    status      TEXT NOT NULL DEFAULT 'pending'
                CHECK (status IN ('pending','processing','done','failed')),
    metadata    JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_batches_status ON batches (status);
CREATE INDEX IF NOT EXISTS idx_batches_created ON batches (created_at);

CREATE TABLE IF NOT EXISTS drivers (
    driver_number INT PRIMARY KEY,
    name_acronym  TEXT NOT NULL,
    team_name     TEXT
);

CREATE TABLE IF NOT EXISTS laps (
    session_key      INT NOT NULL,
    driver_number    INT NOT NULL,
    lap_number       INT NOT NULL,
    lap_time_s       DOUBLE PRECISION NOT NULL,
    sector1_s        DOUBLE PRECISION,
    sector2_s        DOUBLE PRECISION,
    sector3_s        DOUBLE PRECISION,
    position         INT,
    gap_to_leader_s  DOUBLE PRECISION,
    tyre_compound    TEXT,
    tyre_age         INT,
    is_fastest_lap   BOOLEAN NOT NULL DEFAULT FALSE,
    -- extra derived / source fields
    delta_to_best_s  DOUBLE PRECISION,
    is_pit_lap       BOOLEAN NOT NULL DEFAULT FALSE,
    is_pit_out_lap   BOOLEAN NOT NULL DEFAULT FALSE,
    speed_trap_kmh   DOUBLE PRECISION,
    date_start       TIMESTAMPTZ,
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (session_key, driver_number, lap_number)
);
CREATE INDEX IF NOT EXISTS idx_laps_session_lap ON laps (session_key, lap_number);
CREATE INDEX IF NOT EXISTS idx_laps_session_driver ON laps (session_key, driver_number, lap_number DESC);
CREATE INDEX IF NOT EXISTS idx_laps_updated ON laps (updated_at DESC);

CREATE TABLE IF NOT EXISTS stints (
    session_key        INT NOT NULL,
    driver_number      INT NOT NULL,
    stint_number       INT NOT NULL,
    compound           TEXT,
    lap_start          INT NOT NULL,
    lap_end            INT,
    tyre_age_at_start  INT,
    PRIMARY KEY (session_key, driver_number, stint_number)
);

-- OpenF1 /position time series: a row each time a driver's race position changes
CREATE TABLE IF NOT EXISTS positions (
    session_key   INT NOT NULL,
    driver_number INT NOT NULL,
    date          TIMESTAMPTZ NOT NULL,
    position      INT NOT NULL,
    PRIMARY KEY (session_key, driver_number, date)
);

CREATE TABLE IF NOT EXISTS pit_stops (
    session_key       INT NOT NULL,
    driver_number     INT NOT NULL,
    lap_number        INT NOT NULL,
    pit_duration_s    DOUBLE PRECISION,
    position_before   INT,
    position_after    INT,
    positions_change  INT,          -- positive = positions gained
    avg_lap_before_s  DOUBLE PRECISION,
    avg_lap_after_s   DOUBLE PRECISION,
    UNIQUE (session_key, driver_number, lap_number)
);
CREATE INDEX IF NOT EXISTS idx_pit_session_lap ON pit_stops (session_key, lap_number DESC);

CREATE TABLE IF NOT EXISTS race_results (
    season        INT NOT NULL,
    round         INT NOT NULL,
    driver_number INT,
    driver_code   TEXT,
    position      INT NOT NULL,
    points        DOUBLE PRECISION,
    status        TEXT,
    laps          INT,
    PRIMARY KEY (season, round, position)
);

CREATE TABLE IF NOT EXISTS dead_letter_batches (
    id             BIGSERIAL PRIMARY KEY,
    batch_id       TEXT NOT NULL,
    error_message  TEXT,
    retry_count    INT NOT NULL,
    failed_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_dead_batch ON dead_letter_batches (batch_id);

-- small key/value table: replay progress, ingestor cumulative counters
CREATE TABLE IF NOT EXISTS kv_state (
    key        TEXT PRIMARY KEY,
    value      JSONB NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

````


---
## STEP 2 — TRANSFORM: derived fields
**Goal:** From the clean rows compute: position (OpenF1 /position value when the lap ends, fallback = rank of cumulative time), gap_to_leader_s, lap-time difference to the driver's best lap, tyre compound + tyre age from the stints, pit-lap flag, fastest-lap flag. It is a pure, deterministic function so processing a batch twice gives the same result.

**Files for this step:**
- `worker/app/transforms.py` — YOUR functions: derive_session, pit_effect, compute_pit_effects, fastest_lap, format_lap_time (the clean_* functions are Khadija's)

**Run / check:**
````bash
pip install pytest requests
pytest tests/test_transforms.py -k "derive or position" -v
python scripts/try_api.py 9161      # real OpenF1 data -> classification
````

**You should see:** tests pass; try_api prints the final classification with gaps and tyres.

### Code
#### `worker/app/transforms.py`  
*YOUR functions: derive_session, pit_effect, compute_pit_effects, fastest_lap, format_lap_time (the clean_* functions are Khadija's)*
````python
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
@dataclass
class CleanResult:
    valid: list[dict] = field(default_factory=list)
    rejected: dict[str, int] = field(default_factory=dict)

    def reject(self, reason: str, n: int = 1) -> None:
        self.rejected[reason] = self.rejected.get(reason, 0) + n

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
            res.reject("not_an_object")
            continue
        r = _normalize_keys(raw)
        sk = to_int(_first(r, ("session_key", "session"))) or default_session_key
        driver = to_int(_first(r, ("driver_number", "car_number")))
        lap = to_int(_first(r, ("lap_number", "lap")))
        if sk is None:
            res.reject("missing_session_key")
            continue
        if driver is None:
            res.reject("missing_driver_number")
            continue
        if lap is None or lap < 1:
            res.reject("invalid_lap_number")
            continue
        raw_time = _first(r, ("lap_duration", "lap_time", "laptime", "lap_time_s"))
        if raw_time is None:
            res.reject("missing_lap_time")
            continue
        t = parse_time(raw_time)
        if t is None:
            res.reject("invalid_lap_time")
            continue
        if t <= 0:
            res.reject("non_positive_lap_time")
            continue
        if not (MIN_LAP_S <= t <= MAX_LAP_S):
            res.reject("implausible_lap_time")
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
            res.reject("not_an_object")
            continue
        r = _normalize_keys(raw)
        sk = to_int(r.get("session_key")) or default_session_key
        driver, lap = to_int(r.get("driver_number")), to_int(r.get("lap_number"))
        if sk is None or driver is None or lap is None or lap < 1:
            res.reject("missing_key_field")
            continue
        dur = parse_time(_first(r, ("pit_duration", "lane_duration", "stop_duration")))
        if dur is not None and not (0 < dur <= MAX_PIT_S):
            res.reject("implausible_pit_duration")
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
            res.reject("not_an_object")
            continue
        r = _normalize_keys(raw)
        sk = to_int(r.get("session_key")) or default_session_key
        driver, stint = to_int(r.get("driver_number")), to_int(r.get("stint_number"))
        start, end = to_int(r.get("lap_start")), to_int(r.get("lap_end"))
        if sk is None or driver is None or stint is None or start is None or start < 1:
            res.reject("missing_key_field")
            continue
        if end is not None and end < start:
            res.reject("lap_end_before_start")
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
            res.reject("not_an_object")
            continue
        r = _normalize_keys(raw)
        sk = to_int(r.get("session_key")) or default_session_key
        driver, pos, when = to_int(r.get("driver_number")), to_int(r.get("position")), parse_utc(r.get("date"))
        if sk is None or driver is None or pos is None or when is None:
            res.reject("missing_key_field")
            continue
        if not 1 <= pos <= 30:
            res.reject("implausible_position")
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
            res.reject("not_an_object")
            continue
        r = _normalize_keys(raw)
        num = to_int(r.get("driver_number"))
        acr = (r.get("name_acronym") or "").strip() if isinstance(r.get("name_acronym"), str) else None
        if num is None or not acr:
            res.reject("missing_key_field")
            continue
        seen[num] = {"driver_number": num, "name_acronym": acr.upper(), "team_name": r.get("team_name")}
    res.valid = list(seen.values())
    return res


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
                res.reject("missing_key_field")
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

````


---
## STEP 3 — TRANSFORM: pit-stop effect
**Goal:** For every stop: position one lap BEFORE (lap L-1) vs three laps AFTER (L+3); average lap time of the 3 laps before and after (in/out laps excluded); positions_change = before - after (positive = gained). Because batches arrive out of order, it is recomputed after every batch and stays empty until laps L+1..L+3 exist.

**Files for this step:**
- `worker/app/transforms.py` — pit_effect + compute_pit_effects (see previous step)

**Run / check:**
````bash
pytest tests/test_transforms.py -k pit -v
````

**You should see:** e.g. 'LEC lap 22: P2 -> P4, -2, avg lap 93.3 -> 92.6'. Prepare a hand-calculated example for your viva.

### Code
#### `worker/app/transforms.py`  
*pit_effect + compute_pit_effects (see previous step)*
````python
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
@dataclass
class CleanResult:
    valid: list[dict] = field(default_factory=list)
    rejected: dict[str, int] = field(default_factory=dict)

    def reject(self, reason: str, n: int = 1) -> None:
        self.rejected[reason] = self.rejected.get(reason, 0) + n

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
            res.reject("not_an_object")
            continue
        r = _normalize_keys(raw)
        sk = to_int(_first(r, ("session_key", "session"))) or default_session_key
        driver = to_int(_first(r, ("driver_number", "car_number")))
        lap = to_int(_first(r, ("lap_number", "lap")))
        if sk is None:
            res.reject("missing_session_key")
            continue
        if driver is None:
            res.reject("missing_driver_number")
            continue
        if lap is None or lap < 1:
            res.reject("invalid_lap_number")
            continue
        raw_time = _first(r, ("lap_duration", "lap_time", "laptime", "lap_time_s"))
        if raw_time is None:
            res.reject("missing_lap_time")
            continue
        t = parse_time(raw_time)
        if t is None:
            res.reject("invalid_lap_time")
            continue
        if t <= 0:
            res.reject("non_positive_lap_time")
            continue
        if not (MIN_LAP_S <= t <= MAX_LAP_S):
            res.reject("implausible_lap_time")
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
            res.reject("not_an_object")
            continue
        r = _normalize_keys(raw)
        sk = to_int(r.get("session_key")) or default_session_key
        driver, lap = to_int(r.get("driver_number")), to_int(r.get("lap_number"))
        if sk is None or driver is None or lap is None or lap < 1:
            res.reject("missing_key_field")
            continue
        dur = parse_time(_first(r, ("pit_duration", "lane_duration", "stop_duration")))
        if dur is not None and not (0 < dur <= MAX_PIT_S):
            res.reject("implausible_pit_duration")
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
            res.reject("not_an_object")
            continue
        r = _normalize_keys(raw)
        sk = to_int(r.get("session_key")) or default_session_key
        driver, stint = to_int(r.get("driver_number")), to_int(r.get("stint_number"))
        start, end = to_int(r.get("lap_start")), to_int(r.get("lap_end"))
        if sk is None or driver is None or stint is None or start is None or start < 1:
            res.reject("missing_key_field")
            continue
        if end is not None and end < start:
            res.reject("lap_end_before_start")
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
            res.reject("not_an_object")
            continue
        r = _normalize_keys(raw)
        sk = to_int(r.get("session_key")) or default_session_key
        driver, pos, when = to_int(r.get("driver_number")), to_int(r.get("position")), parse_utc(r.get("date"))
        if sk is None or driver is None or pos is None or when is None:
            res.reject("missing_key_field")
            continue
        if not 1 <= pos <= 30:
            res.reject("implausible_position")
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
            res.reject("not_an_object")
            continue
        r = _normalize_keys(raw)
        num = to_int(r.get("driver_number"))
        acr = (r.get("name_acronym") or "").strip() if isinstance(r.get("name_acronym"), str) else None
        if num is None or not acr:
            res.reject("missing_key_field")
            continue
        seen[num] = {"driver_number": num, "name_acronym": acr.upper(), "team_name": r.get("team_name")}
    res.valid = list(seen.values())
    return res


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
                res.reject("missing_key_field")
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

````


---
## STEP 4 — WRITE to PostgreSQL: idempotent upserts and recomputation
**Goal:** The worker writes with INSERT ... ON CONFLICT DO UPDATE and then recomputes derived fields and pit effects for the session inside the same transaction (advisory lock per session so 4 workers do not collide). Alerts (fastest lap, pit stop) are created here.

**Files for this step:**
- `worker/app/processor.py` — YOUR part: UPSERT_* / UPDATE_* SQL, lock_sessions, recompute_session. Khadija owns the handle_* flow and process_batch

**Run / check:**
````bash
pytest tests/test_integration.py -v      # or: docker compose --profile test run --rm tests
docker compose exec postgres psql -U pitwall -c "select driver_number,lap_number,position,gap_to_leader_s,tyre_compound,tyre_age from laps where session_key=9161 order by lap_number desc, position limit 10;"
docker compose exec postgres psql -U pitwall -c "select * from pit_stops order by lap_number desc limit 5;"
````

**You should see:** test_processing_the_same_batch_twice_is_idempotent passes (identical rows after running every batch twice, also in reverse order).

### Code
#### `worker/app/processor.py`  
*YOUR part: UPSERT_* / UPDATE_* SQL, lock_sessions, recompute_session. Khadija owns the handle_* flow and process_batch*
````python
"""Batch handlers: read raw file -> clean -> upsert -> recompute derived data, all inside ONE transaction."""
from __future__ import annotations

import csv
import io
import json
import logging
from dataclasses import dataclass, field

from . import transforms as T

log = logging.getLogger("pitwall.processor")


@dataclass
class Result:
    rows_written: dict[str, int] = field(default_factory=dict)
    rejected: dict[str, int] = field(default_factory=dict)
    events: list[dict] = field(default_factory=list)   # published to Redis AFTER the commit, BEFORE the ack

    def add_rejected(self, cr: T.CleanResult) -> None:
        for k, v in cr.rejected.items():
            self.rejected[k] = self.rejected.get(k, 0) + v


UPSERT_LAP = """
INSERT INTO laps (session_key, driver_number, lap_number, lap_time_s, sector1_s, sector2_s, sector3_s,
                  date_start, is_pit_out_lap, speed_trap_kmh, tyre_compound)
VALUES (%(session_key)s, %(driver_number)s, %(lap_number)s, %(lap_time_s)s, %(sector1_s)s, %(sector2_s)s,
        %(sector3_s)s, %(date_start)s, %(is_pit_out_lap)s, %(speed_trap_kmh)s, %(tyre_compound)s)
ON CONFLICT (session_key, driver_number, lap_number) DO UPDATE SET
    lap_time_s = EXCLUDED.lap_time_s, sector1_s = EXCLUDED.sector1_s, sector2_s = EXCLUDED.sector2_s,
    sector3_s = EXCLUDED.sector3_s, date_start = EXCLUDED.date_start,
    is_pit_out_lap = EXCLUDED.is_pit_out_lap, speed_trap_kmh = EXCLUDED.speed_trap_kmh,
    tyre_compound = COALESCE(EXCLUDED.tyre_compound, laps.tyre_compound), updated_at = now()
"""
UPSERT_PIT = """
INSERT INTO pit_stops (session_key, driver_number, lap_number, pit_duration_s)
VALUES (%(session_key)s, %(driver_number)s, %(lap_number)s, %(pit_duration_s)s)
ON CONFLICT (session_key, driver_number, lap_number) DO UPDATE SET
    pit_duration_s = COALESCE(EXCLUDED.pit_duration_s, pit_stops.pit_duration_s)
RETURNING (xmax = 0) AS inserted
"""
UPSERT_POSITION = """
INSERT INTO positions (session_key, driver_number, date, position)
VALUES (%(session_key)s, %(driver_number)s, %(date)s, %(position)s)
ON CONFLICT (session_key, driver_number, date) DO UPDATE SET position = EXCLUDED.position
"""
UPSERT_STINT = """
INSERT INTO stints (session_key, driver_number, stint_number, compound, lap_start, lap_end, tyre_age_at_start)
VALUES (%(session_key)s, %(driver_number)s, %(stint_number)s, %(compound)s, %(lap_start)s, %(lap_end)s, %(tyre_age_at_start)s)
ON CONFLICT (session_key, driver_number, stint_number) DO UPDATE SET
    compound = EXCLUDED.compound, lap_start = EXCLUDED.lap_start, lap_end = EXCLUDED.lap_end,
    tyre_age_at_start = EXCLUDED.tyre_age_at_start
"""
UPSERT_DRIVER = """
INSERT INTO drivers (driver_number, name_acronym, team_name)
VALUES (%(driver_number)s, %(name_acronym)s, %(team_name)s)
ON CONFLICT (driver_number) DO UPDATE SET name_acronym = EXCLUDED.name_acronym, team_name = EXCLUDED.team_name
"""
UPSERT_RESULT = """
INSERT INTO race_results (season, round, driver_number, driver_code, position, points, status, laps)
VALUES (%(season)s, %(round)s, %(driver_number)s, %(driver_code)s, %(position)s, %(points)s, %(status)s, %(laps)s)
ON CONFLICT (season, round, position) DO UPDATE SET
    driver_number = EXCLUDED.driver_number, driver_code = EXCLUDED.driver_code, points = EXCLUDED.points,
    status = EXCLUDED.status, laps = EXCLUDED.laps
"""
UPDATE_LAP = """
UPDATE laps SET position = %(position)s, gap_to_leader_s = %(gap_to_leader_s)s, delta_to_best_s = %(delta_to_best_s)s,
    tyre_compound = %(tyre_compound)s, tyre_age = %(tyre_age)s, is_pit_lap = %(is_pit_lap)s,
    is_pit_out_lap = %(is_pit_out_lap)s, is_fastest_lap = %(is_fastest_lap)s
WHERE session_key = %(session_key)s AND driver_number = %(driver_number)s AND lap_number = %(lap_number)s
"""
UPDATE_PIT = """
UPDATE pit_stops SET position_before = %(position_before)s, position_after = %(position_after)s,
    positions_change = %(positions_change)s, avg_lap_before_s = %(avg_lap_before_s)s, avg_lap_after_s = %(avg_lap_after_s)s
WHERE session_key = %(session_key)s AND driver_number = %(driver_number)s AND lap_number = %(lap_number)s
"""


def lock_sessions(cur, session_keys) -> None:
    """Serialise writers of the same session (derived data is recomputed over the whole session)."""
    for sk in sorted(set(session_keys)):
        cur.execute("SELECT pg_advisory_xact_lock(%s::bigint)", (sk,))


def _load_json_list(raw: bytes) -> list:
    payload = json.loads(raw.decode("utf-8"))
    if not isinstance(payload, list):
        raise ValueError(f"expected a JSON array, got {type(payload).__name__}")
    return payload


def _acronyms(cur, numbers) -> dict[int, str]:
    if not numbers:
        return {}
    cur.execute("SELECT driver_number, name_acronym FROM drivers WHERE driver_number = ANY(%s)", (list(numbers),))
    return {r["driver_number"]: r["name_acronym"] for r in cur.fetchall()}


def recompute_session(cur, session_key: int) -> list[dict]:
    """Recompute derived lap fields + pit-stop effects for a session. Returns alert events (new fastest lap)."""
    cur.execute("""SELECT session_key, driver_number, lap_number, lap_time_s, position, tyre_compound, tyre_age,
                          is_pit_out_lap, date_start FROM laps WHERE session_key = %s""", (session_key,))
    laps = cur.fetchall()
    cur.execute("SELECT driver_number, date, position FROM positions WHERE session_key = %s", (session_key,))
    positions = cur.fetchall()
    cur.execute("SELECT * FROM stints WHERE session_key = %s", (session_key,))
    stints = cur.fetchall()
    cur.execute("SELECT session_key, driver_number, lap_number FROM pit_stops WHERE session_key = %s", (session_key,))
    pits = cur.fetchall()
    if not laps:
        return []
    cur.execute("""SELECT driver_number, lap_number, lap_time_s FROM laps WHERE session_key = %s AND is_fastest_lap
                   ORDER BY lap_time_s, lap_number, driver_number LIMIT 1""", (session_key,))
    old = cur.fetchone()

    derived = T.derive_session(laps, stints, pits, positions)
    cur.executemany(UPDATE_LAP, derived)
    cur.executemany(UPDATE_PIT, T.compute_pit_effects(derived, pits))

    events = []
    new = T.fastest_lap([d for d in derived if d["is_fastest_lap"]])
    if new and (old is None or new["lap_time_s"] < old["lap_time_s"] - 1e-9):
        who = _acronyms(cur, [new["driver_number"]]).get(new["driver_number"], f"#{new['driver_number']}")
        events.append({"type": "alert", "kind": "fastest_lap", "session_key": session_key, "lap": new["lap_number"],
                       "text": f"Fastest lap: {who} {T.format_lap_time(new['lap_time_s'], 1)}"})
    return events


# ------------------------------------------------------------------ handlers (cur, raw bytes, metadata) -> Result
def handle_laps(cur, raw: bytes, meta: dict) -> Result:
    res = Result()
    if meta.get("format") == "csv":
        text = raw.decode("utf-8-sig")
        reader = csv.DictReader(io.StringIO(text))
        if not reader.fieldnames:
            raise ValueError("CSV has no header row")
        rows = list(reader)
    else:
        rows = _load_json_list(raw)
    cleaned = T.clean_lap_rows(rows, meta.get("session_key"))
    res.add_rejected(cleaned)
    keys = {r["session_key"] for r in cleaned.valid}
    lock_sessions(cur, keys)
    if cleaned.valid:
        cur.executemany(UPSERT_LAP, cleaned.valid)
    res.rows_written["laps"] = len(cleaned.valid)
    for sk in sorted(keys):
        res.events += recompute_session(cur, sk)
        mine = [r for r in cleaned.valid if r["session_key"] == sk]
        res.events.append({"type": "laps", "session_key": sk, "rows": len(mine),
                           "max_lap": max(r["lap_number"] for r in mine),
                           "drivers": sorted({r["driver_number"] for r in mine})})
    return res


def handle_pit(cur, raw: bytes, meta: dict) -> Result:
    res = Result()
    cleaned = T.clean_pit_rows(_load_json_list(raw), meta.get("session_key"))
    res.add_rejected(cleaned)
    keys = {r["session_key"] for r in cleaned.valid}
    lock_sessions(cur, keys)
    new_stops = []
    for r in cleaned.valid:
        cur.execute(UPSERT_PIT, r)
        if cur.fetchone()["inserted"]:
            new_stops.append(r)
    res.rows_written["pit_stops"] = len(cleaned.valid)
    for sk in sorted(keys):
        res.events += recompute_session(cur, sk)
    names = _acronyms(cur, {r["driver_number"] for r in new_stops})
    for r in new_stops:
        res.events.append({"type": "alert", "kind": "pit_stop", "session_key": r["session_key"], "lap": r["lap_number"],
                           "text": f"Pit stop: {names.get(r['driver_number'], '#' + str(r['driver_number']))} (lap {r['lap_number']})"})
    if keys:
        res.events.append({"type": "pit", "rows": len(cleaned.valid), "session_key": sorted(keys)[0]})
    return res


def handle_stints(cur, raw: bytes, meta: dict) -> Result:
    res = Result()
    cleaned = T.clean_stint_rows(_load_json_list(raw), meta.get("session_key"))
    res.add_rejected(cleaned)
    keys = {r["session_key"] for r in cleaned.valid}
    lock_sessions(cur, keys)
    if cleaned.valid:
        cur.executemany(UPSERT_STINT, cleaned.valid)
    res.rows_written["stints"] = len(cleaned.valid)
    for sk in sorted(keys):
        res.events += recompute_session(cur, sk)
    res.events.append({"type": "refresh", "kind": "stints"})
    return res


def handle_positions(cur, raw: bytes, meta: dict) -> Result:
    res = Result()
    cleaned = T.clean_position_rows(_load_json_list(raw), meta.get("session_key"))
    res.add_rejected(cleaned)
    keys = {r["session_key"] for r in cleaned.valid}
    lock_sessions(cur, keys)
    if cleaned.valid:
        cur.executemany(UPSERT_POSITION, cleaned.valid)
    res.rows_written["positions"] = len(cleaned.valid)
    for sk in sorted(keys):
        res.events += recompute_session(cur, sk)
    res.events.append({"type": "refresh", "kind": "positions"})
    return res


def handle_drivers(cur, raw: bytes, meta: dict) -> Result:
    res = Result()
    cleaned = T.clean_driver_rows(_load_json_list(raw))
    res.add_rejected(cleaned)
    if cleaned.valid:
        cur.executemany(UPSERT_DRIVER, cleaned.valid)
    res.rows_written["drivers"] = len(cleaned.valid)
    res.events.append({"type": "refresh", "kind": "drivers"})
    return res


def handle_results(cur, raw: bytes, meta: dict) -> Result:
    res = Result()
    cleaned = T.parse_jolpica_results(json.loads(raw.decode("utf-8")))
    res.add_rejected(cleaned)
    if cleaned.valid:
        cur.executemany(UPSERT_RESULT, cleaned.valid)
    res.rows_written["race_results"] = len(cleaned.valid)
    res.events.append({"type": "refresh", "kind": "race_results"})
    return res


HANDLERS = {"laps": handle_laps, "positions": handle_positions, "pit": handle_pit, "stints": handle_stints, "drivers": handle_drivers,
            "results": handle_results}


def process_batch(conn, msg: dict) -> Result:
    """Run the handler for `msg` and mark the batch done in the SAME transaction (all-or-nothing)."""
    kind = msg["kind"]
    handler = HANDLERS[kind]  # unknown kind -> KeyError -> retried then dead-lettered
    with open(msg["file_path"], "rb") as fh:
        raw = fh.read()
    meta = dict(msg.get("metadata") or {})
    with conn.transaction():
        cur = conn.cursor()
        result = handler(cur, raw, meta)
        cur.execute("UPDATE batches SET status = 'done', updated_at = now() WHERE batch_id = %s", (msg["batch_id"],))
    return result

````


---
## STEP 5 — API: FastAPI REST
**Goal:** Endpoints /health, /api/leaderboard (latest lap per driver: position, gap, last lap, tyre, number of stops), /api/laps?driver=, /api/pit-stops, /api/race-results, /api/state (current lap, total laps, alerts, safety car). CORS enabled.

**Files for this step:**
- `api/app/main.py` — REST part + WebSocket part
- `api/requirements.txt`
- `api/Dockerfile`

**Run / check:**
````bash
docker compose up -d --build api
curl -s localhost:8000/health
curl -s localhost:8000/api/leaderboard | head -c 600
curl -s localhost:8000/api/state
curl -s "localhost:8000/api/laps?driver=LEC,VER&last=5"
curl -s localhost:8000/api/pit-stops | head -c 600
# Swagger UI: http://localhost:8000/docs
````

**You should see:** JSON that grows as the ingestor feeds more laps.

### Code
#### `api/app/main.py`  
*REST part + WebSocket part*
````python
"""PitWall API: REST + WebSocket (Redis pub/sub fan-out)."""
from __future__ import annotations

import asyncio
import json
import logging
import os
from statistics import median

import redis
import redis.asyncio as aredis
from fastapi import FastAPI, HTTPException, Query, WebSocket, WebSocketDisconnect
from fastapi.concurrency import run_in_threadpool
from fastapi.middleware.cors import CORSMiddleware
from psycopg.rows import dict_row
from psycopg_pool import ConnectionPool

logging.basicConfig(level=logging.INFO)
log = logging.getLogger("pitwall.api")

PG_DSN = os.getenv("PG_DSN") or "postgresql://{u}:{p}@{h}:{port}/{db}".format(
    u=os.getenv("POSTGRES_USER", "pitwall"), p=os.getenv("POSTGRES_PASSWORD", "pitwall"),
    h=os.getenv("POSTGRES_HOST", "postgres"), port=os.getenv("POSTGRES_PORT", "5432"), db=os.getenv("POSTGRES_DB", "pitwall"))
REDIS_URL = os.getenv("REDIS_URL", "redis://redis:6379/0")
EVENT_CHANNEL, ALERT_LIST = "pitwall:events", "pitwall:alerts"
SC_RATIO = 1.3     # median lap time of the latest lap > 1.3x the session baseline => slow / safety car laps

app = FastAPI(title="PitWall API", version="1.0")
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"])
pool = ConnectionPool(PG_DSN, min_size=1, max_size=8, kwargs={"row_factory": dict_row, "autocommit": True}, open=False)
sync_redis = redis.Redis.from_url(REDIS_URL, socket_timeout=3, decode_responses=True)


@app.on_event("startup")
def _startup():
    pool.open(wait=True, timeout=30)


@app.on_event("shutdown")
def _shutdown():
    pool.close()


def _q(sql, params=None, one=False):
    with pool.connection() as conn:
        cur = conn.execute(sql, params or {})
        return cur.fetchone() if one else cur.fetchall()


def resolve_session(session_key: int | None) -> int | None:
    if session_key:
        return session_key
    st = _q("SELECT value FROM kv_state WHERE key = 'ingest_state'", one=True)
    if st and st["value"].get("session_key"):
        return int(st["value"]["session_key"])
    row = _q("SELECT session_key FROM laps ORDER BY updated_at DESC LIMIT 1", one=True)
    return row["session_key"] if row else None


# ------------------------------------------------------------------ builders
def leaderboard(sk):
    if sk is None:
        return []
    return _q("""
        WITH latest AS (SELECT DISTINCT ON (driver_number) * FROM laps WHERE session_key = %(sk)s
                        ORDER BY driver_number, lap_number DESC)
        SELECT l.driver_number, d.name_acronym, d.team_name, l.lap_number, l.position, l.gap_to_leader_s,
               l.lap_time_s, l.tyre_compound, l.tyre_age, l.is_fastest_lap,
               (SELECT COUNT(*) FROM pit_stops p WHERE p.session_key = l.session_key
                  AND p.driver_number = l.driver_number AND p.lap_number <= l.lap_number)::int AS stops
        FROM latest l LEFT JOIN drivers d ON d.driver_number = l.driver_number
        ORDER BY l.lap_number DESC, l.position NULLS LAST, l.driver_number""", {"sk": sk})


def pit_stops(sk):
    if sk is None:
        return []
    return _q("""
        SELECT p.session_key, p.driver_number, d.name_acronym, p.lap_number, p.pit_duration_s, p.position_before,
               p.position_after, p.positions_change, p.avg_lap_before_s, p.avg_lap_after_s
        FROM pit_stops p LEFT JOIN drivers d ON d.driver_number = p.driver_number
        WHERE p.session_key = %(sk)s ORDER BY p.lap_number DESC, p.driver_number""", {"sk": sk})


def safety_car(sk):
    rows = _q("""SELECT lap_number, percentile_cont(0.5) WITHIN GROUP (ORDER BY lap_time_s) AS med
                 FROM laps WHERE session_key = %(sk)s AND NOT is_pit_lap AND NOT is_pit_out_lap
                 GROUP BY lap_number ORDER BY lap_number""", {"sk": sk})
    meds = [r["med"] for r in rows]
    if len(meds) < 5:
        return {"active": False, "label": "Safety car: not active"}
    active = meds[-1] > SC_RATIO * median(meds[:-1])
    return {"active": active, "label": "Safety car: active (estimated)" if active else "Safety car: not active"}


def state(sk):
    ks = _q("SELECT value FROM kv_state WHERE key = 'ingest_state'", one=True)
    ing = ks["value"] if ks else {}
    cur = _q("SELECT MAX(lap_number) AS n FROM laps WHERE session_key = %(sk)s", {"sk": sk}, one=True) if sk else None
    try:
        alerts = [json.loads(x) for x in sync_redis.lrange(ALERT_LIST, 0, 19)]
    except redis.RedisError:
        alerts = []
    alerts = [a for a in alerts if sk is None or a.get("session_key") in (None, sk)]
    return {"session_key": sk, "current_lap": cur["n"] if cur else None,
            "total_laps": ing.get("total_laps") or (cur["n"] if cur else None),
            "mode": ing.get("mode"), "source": ing.get("source"),
            "safety_car": safety_car(sk) if sk else {"active": False, "label": "No data"}, "alerts": alerts}


def snapshot():
    sk = resolve_session(None)
    return {"type": "snapshot", "state": state(sk), "leaderboard": leaderboard(sk), "pit_stops": pit_stops(sk)}


# ------------------------------------------------------------------ REST
@app.get("/health")
def health():
    try:
        _q("SELECT 1", one=True)
    except Exception as exc:  # noqa: BLE001
        raise HTTPException(503, f"db unavailable: {exc}")
    return {"status": "ok"}


@app.get("/api/leaderboard")
def api_leaderboard(session_key: int | None = None):
    return leaderboard(resolve_session(session_key))


@app.get("/api/laps")
def api_laps(driver: str | None = Query(None, description="driver number(s) or acronym(s), comma separated"),
             session_key: int | None = None, last: int = Query(20, ge=1, le=500)):
    sk = resolve_session(session_key)
    if sk is None:
        return []
    drivers = [x.strip() for x in driver.split(",") if x.strip()] if driver else []
    nums = [int(x) for x in drivers if x.isdigit()]
    codes = [x.upper() for x in drivers if not x.isdigit()]
    where, params = "l.session_key = %(sk)s", {"sk": sk, "last": last}
    if drivers:
        where += " AND (l.driver_number = ANY(%(nums)s) OR d.name_acronym = ANY(%(codes)s))"
        params.update(nums=nums, codes=codes)
    return _q(f"""
        SELECT l.driver_number, d.name_acronym, l.lap_number, l.lap_time_s, l.sector1_s, l.sector2_s, l.sector3_s,
               l.position, l.gap_to_leader_s, l.delta_to_best_s, l.tyre_compound, l.tyre_age, l.is_pit_lap,
               l.is_pit_out_lap, l.is_fastest_lap
        FROM laps l LEFT JOIN drivers d ON d.driver_number = l.driver_number
        WHERE {where} AND l.lap_number > (SELECT COALESCE(MAX(lap_number), 0) FROM laps WHERE session_key = %(sk)s) - %(last)s
        ORDER BY l.driver_number, l.lap_number""", params)


@app.get("/api/pit-stops")
def api_pit_stops(session_key: int | None = None):
    return pit_stops(resolve_session(session_key))


@app.get("/api/race-results")
def api_race_results(season: int | None = None, round: int | None = None):
    if season is None or round is None:
        row = _q("SELECT season, round FROM race_results ORDER BY season DESC, round DESC LIMIT 1", one=True)
        if not row:
            return []
        season, round = row["season"], row["round"]
    return _q("""SELECT r.season, r.round, r.position, r.driver_number, COALESCE(r.driver_code, d.name_acronym) AS driver,
                        d.team_name, r.points, r.status, r.laps
                 FROM race_results r LEFT JOIN drivers d ON d.driver_number = r.driver_number
                 WHERE r.season = %s AND r.round = %s ORDER BY r.position""", (season, round))


@app.get("/api/state")
def api_state(session_key: int | None = None):
    return state(resolve_session(session_key))


# ------------------------------------------------------------------ WebSocket
@app.websocket("/ws")
async def ws_endpoint(ws: WebSocket):
    await ws.accept()
    r = aredis.Redis.from_url(REDIS_URL, decode_responses=True)
    pubsub = r.pubsub()
    try:
        await pubsub.subscribe(EVENT_CHANNEL)             # subscribe first so no event is missed during the snapshot
        await ws.send_json(await run_in_threadpool(snapshot))
        while True:
            msg = await pubsub.get_message(ignore_subscribe_messages=True, timeout=15.0)
            if msg is None:
                await ws.send_json({"type": "ping"})      # keep-alive; also detects dead clients
                continue
            ev = json.loads(msg["data"])
            await ws.send_json({"type": "event", "event": ev.pop("type", None), **ev})   # envelope type stays "event"
    except (WebSocketDisconnect, RuntimeError):
        pass
    except Exception:  # noqa: BLE001
        log.exception("websocket error")
    finally:
        try:
            await pubsub.unsubscribe(EVENT_CHANNEL)
            await pubsub.close()
            await r.close()
        except Exception:  # noqa: BLE001
            pass

````

#### `api/requirements.txt`
````text
fastapi==0.112.2
uvicorn[standard]==0.30.6
psycopg[binary]==3.2.1
psycopg-pool==3.2.2
redis==5.0.8

````

#### `api/Dockerfile`
````dockerfile
FROM python:3.12-slim-bookworm
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
WORKDIR /srv
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY app ./app
EXPOSE 8000
CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000"]

````


---
## STEP 6 — Redis pub/sub and WebSocket
**Goal:** Workers publish an event to Redis after each batch; the API's /ws subscribes first, sends a snapshot to the new client, then forwards every event. Keep-alive ping every 15 s.

**Files for this step:**
- `api/app/main.py` — see the /ws endpoint at the bottom

**Run / check:**
````bash
# in the browser console on http://localhost:8080 :
#   const w=new WebSocket('ws://localhost:8000/ws'); w.onmessage=m=>console.log(JSON.parse(m.data))
docker compose exec redis redis-cli subscribe pitwall:events
````

**You should see:** first message type 'snapshot', then 'event' messages every time a worker finishes a batch.

### Code
#### `api/app/main.py`  
*see the /ws endpoint at the bottom*
````python
"""PitWall API: REST + WebSocket (Redis pub/sub fan-out)."""
from __future__ import annotations

import asyncio
import json
import logging
import os
from statistics import median

import redis
import redis.asyncio as aredis
from fastapi import FastAPI, HTTPException, Query, WebSocket, WebSocketDisconnect
from fastapi.concurrency import run_in_threadpool
from fastapi.middleware.cors import CORSMiddleware
from psycopg.rows import dict_row
from psycopg_pool import ConnectionPool

logging.basicConfig(level=logging.INFO)
log = logging.getLogger("pitwall.api")

PG_DSN = os.getenv("PG_DSN") or "postgresql://{u}:{p}@{h}:{port}/{db}".format(
    u=os.getenv("POSTGRES_USER", "pitwall"), p=os.getenv("POSTGRES_PASSWORD", "pitwall"),
    h=os.getenv("POSTGRES_HOST", "postgres"), port=os.getenv("POSTGRES_PORT", "5432"), db=os.getenv("POSTGRES_DB", "pitwall"))
REDIS_URL = os.getenv("REDIS_URL", "redis://redis:6379/0")
EVENT_CHANNEL, ALERT_LIST = "pitwall:events", "pitwall:alerts"
SC_RATIO = 1.3     # median lap time of the latest lap > 1.3x the session baseline => slow / safety car laps

app = FastAPI(title="PitWall API", version="1.0")
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"])
pool = ConnectionPool(PG_DSN, min_size=1, max_size=8, kwargs={"row_factory": dict_row, "autocommit": True}, open=False)
sync_redis = redis.Redis.from_url(REDIS_URL, socket_timeout=3, decode_responses=True)


@app.on_event("startup")
def _startup():
    pool.open(wait=True, timeout=30)


@app.on_event("shutdown")
def _shutdown():
    pool.close()


def _q(sql, params=None, one=False):
    with pool.connection() as conn:
        cur = conn.execute(sql, params or {})
        return cur.fetchone() if one else cur.fetchall()


def resolve_session(session_key: int | None) -> int | None:
    if session_key:
        return session_key
    st = _q("SELECT value FROM kv_state WHERE key = 'ingest_state'", one=True)
    if st and st["value"].get("session_key"):
        return int(st["value"]["session_key"])
    row = _q("SELECT session_key FROM laps ORDER BY updated_at DESC LIMIT 1", one=True)
    return row["session_key"] if row else None


# ------------------------------------------------------------------ builders
def leaderboard(sk):
    if sk is None:
        return []
    return _q("""
        WITH latest AS (SELECT DISTINCT ON (driver_number) * FROM laps WHERE session_key = %(sk)s
                        ORDER BY driver_number, lap_number DESC)
        SELECT l.driver_number, d.name_acronym, d.team_name, l.lap_number, l.position, l.gap_to_leader_s,
               l.lap_time_s, l.tyre_compound, l.tyre_age, l.is_fastest_lap,
               (SELECT COUNT(*) FROM pit_stops p WHERE p.session_key = l.session_key
                  AND p.driver_number = l.driver_number AND p.lap_number <= l.lap_number)::int AS stops
        FROM latest l LEFT JOIN drivers d ON d.driver_number = l.driver_number
        ORDER BY l.lap_number DESC, l.position NULLS LAST, l.driver_number""", {"sk": sk})


def pit_stops(sk):
    if sk is None:
        return []
    return _q("""
        SELECT p.session_key, p.driver_number, d.name_acronym, p.lap_number, p.pit_duration_s, p.position_before,
               p.position_after, p.positions_change, p.avg_lap_before_s, p.avg_lap_after_s
        FROM pit_stops p LEFT JOIN drivers d ON d.driver_number = p.driver_number
        WHERE p.session_key = %(sk)s ORDER BY p.lap_number DESC, p.driver_number""", {"sk": sk})


def safety_car(sk):
    rows = _q("""SELECT lap_number, percentile_cont(0.5) WITHIN GROUP (ORDER BY lap_time_s) AS med
                 FROM laps WHERE session_key = %(sk)s AND NOT is_pit_lap AND NOT is_pit_out_lap
                 GROUP BY lap_number ORDER BY lap_number""", {"sk": sk})
    meds = [r["med"] for r in rows]
    if len(meds) < 5:
        return {"active": False, "label": "Safety car: not active"}
    active = meds[-1] > SC_RATIO * median(meds[:-1])
    return {"active": active, "label": "Safety car: active (estimated)" if active else "Safety car: not active"}


def state(sk):
    ks = _q("SELECT value FROM kv_state WHERE key = 'ingest_state'", one=True)
    ing = ks["value"] if ks else {}
    cur = _q("SELECT MAX(lap_number) AS n FROM laps WHERE session_key = %(sk)s", {"sk": sk}, one=True) if sk else None
    try:
        alerts = [json.loads(x) for x in sync_redis.lrange(ALERT_LIST, 0, 19)]
    except redis.RedisError:
        alerts = []
    alerts = [a for a in alerts if sk is None or a.get("session_key") in (None, sk)]
    return {"session_key": sk, "current_lap": cur["n"] if cur else None,
            "total_laps": ing.get("total_laps") or (cur["n"] if cur else None),
            "mode": ing.get("mode"), "source": ing.get("source"),
            "safety_car": safety_car(sk) if sk else {"active": False, "label": "No data"}, "alerts": alerts}


def snapshot():
    sk = resolve_session(None)
    return {"type": "snapshot", "state": state(sk), "leaderboard": leaderboard(sk), "pit_stops": pit_stops(sk)}


# ------------------------------------------------------------------ REST
@app.get("/health")
def health():
    try:
        _q("SELECT 1", one=True)
    except Exception as exc:  # noqa: BLE001
        raise HTTPException(503, f"db unavailable: {exc}")
    return {"status": "ok"}


@app.get("/api/leaderboard")
def api_leaderboard(session_key: int | None = None):
    return leaderboard(resolve_session(session_key))


@app.get("/api/laps")
def api_laps(driver: str | None = Query(None, description="driver number(s) or acronym(s), comma separated"),
             session_key: int | None = None, last: int = Query(20, ge=1, le=500)):
    sk = resolve_session(session_key)
    if sk is None:
        return []
    drivers = [x.strip() for x in driver.split(",") if x.strip()] if driver else []
    nums = [int(x) for x in drivers if x.isdigit()]
    codes = [x.upper() for x in drivers if not x.isdigit()]
    where, params = "l.session_key = %(sk)s", {"sk": sk, "last": last}
    if drivers:
        where += " AND (l.driver_number = ANY(%(nums)s) OR d.name_acronym = ANY(%(codes)s))"
        params.update(nums=nums, codes=codes)
    return _q(f"""
        SELECT l.driver_number, d.name_acronym, l.lap_number, l.lap_time_s, l.sector1_s, l.sector2_s, l.sector3_s,
               l.position, l.gap_to_leader_s, l.delta_to_best_s, l.tyre_compound, l.tyre_age, l.is_pit_lap,
               l.is_pit_out_lap, l.is_fastest_lap
        FROM laps l LEFT JOIN drivers d ON d.driver_number = l.driver_number
        WHERE {where} AND l.lap_number > (SELECT COALESCE(MAX(lap_number), 0) FROM laps WHERE session_key = %(sk)s) - %(last)s
        ORDER BY l.driver_number, l.lap_number""", params)


@app.get("/api/pit-stops")
def api_pit_stops(session_key: int | None = None):
    return pit_stops(resolve_session(session_key))


@app.get("/api/race-results")
def api_race_results(season: int | None = None, round: int | None = None):
    if season is None or round is None:
        row = _q("SELECT season, round FROM race_results ORDER BY season DESC, round DESC LIMIT 1", one=True)
        if not row:
            return []
        season, round = row["season"], row["round"]
    return _q("""SELECT r.season, r.round, r.position, r.driver_number, COALESCE(r.driver_code, d.name_acronym) AS driver,
                        d.team_name, r.points, r.status, r.laps
                 FROM race_results r LEFT JOIN drivers d ON d.driver_number = r.driver_number
                 WHERE r.season = %s AND r.round = %s ORDER BY r.position""", (season, round))


@app.get("/api/state")
def api_state(session_key: int | None = None):
    return state(resolve_session(session_key))


# ------------------------------------------------------------------ WebSocket
@app.websocket("/ws")
async def ws_endpoint(ws: WebSocket):
    await ws.accept()
    r = aredis.Redis.from_url(REDIS_URL, decode_responses=True)
    pubsub = r.pubsub()
    try:
        await pubsub.subscribe(EVENT_CHANNEL)             # subscribe first so no event is missed during the snapshot
        await ws.send_json(await run_in_threadpool(snapshot))
        while True:
            msg = await pubsub.get_message(ignore_subscribe_messages=True, timeout=15.0)
            if msg is None:
                await ws.send_json({"type": "ping"})      # keep-alive; also detects dead clients
                continue
            ev = json.loads(msg["data"])
            await ws.send_json({"type": "event", "event": ev.pop("type", None), **ev})   # envelope type stays "event"
    except (WebSocketDisconnect, RuntimeError):
        pass
    except Exception:  # noqa: BLE001
        log.exception("websocket error")
    finally:
        try:
            await pubsub.unsubscribe(EVENT_CHANNEL)
            await pubsub.close()
            await r.close()
        except Exception:  # noqa: BLE001
            pass

````


---
## STEP 7 — Race dashboard (nginx)
**Goal:** Header 'PitWall · Live race tracker', 'Lap 23 / 57', 'Live via WebSocket'; leaderboard (POS, DRIVER, GAP, LAST LAP, TYRE badge S/M/H, PITS); Chart.js lap times of the last 20 laps with dashed pit markers; Pit stop effect panel; Alerts panel; auto-reconnect.

**Files for this step:**
- `ui/index.html`
- `ui/styles.css`
- `ui/app.js` — WebSocket client, rendering, chart
- `ui/nginx.conf` — serves UI and proxies /api and /ws to the API
- `ui/Dockerfile`

**Run / check:**
````bash
docker compose up -d --build ui
# open http://localhost:8080
docker compose restart api    # the 'Live via WebSocket' badge goes to Reconnecting... and comes back
````

**You should see:** laps appear progressively; pit panel shows e.g. 'LEC, lap 22 · Pit lane time: 22.1 s · P2 → P4 · −2 · Avg lap: 93.3 → 92.6 s'.

### Code
#### `ui/index.html`
````html
<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>PitWall · Live race tracker</title>
  <link rel="stylesheet" href="styles.css">
  <script src="https://cdn.jsdelivr.net/npm/chart.js@4.4.3/dist/chart.umd.min.js"></script>
</head>
<body>
  <header>
    <h1>PitWall <span class="dot">·</span> Live race tracker</h1>
    <div class="head-right">
      <span id="lap" class="lap">Lap – / –</span>
      <span id="sc" class="sc hidden"></span>
      <span id="live" class="live off"><i></i><b>Reconnecting…</b></span>
    </div>
  </header>

  <main>
    <section class="card leaderboard">
      <h2>Leaderboard <small id="session"></small></h2>
      <div class="table-wrap">
        <table>
          <thead><tr><th>POS</th><th>DRIVER</th><th>GAP</th><th>LAST LAP</th><th>TYRE</th><th>PITS</th></tr></thead>
          <tbody id="board"><tr><td colspan="6" class="muted">Waiting for data…</td></tr></tbody>
        </table>
      </div>
    </section>

    <section class="card chart">
      <h2>Lap time (s), last 20 laps <small>dashed line = pit lap · click a driver to toggle</small></h2>
      <div id="chips" class="chips"></div>
      <div class="chart-box"><canvas id="lapchart"></canvas></div>
    </section>

    <section class="card pit">
      <h2>Pit stop effect</h2>
      <ul id="pits" class="plain"><li class="muted">No pit stops yet.</li></ul>
    </section>

    <section class="card alerts">
      <h2>Alerts</h2>
      <ul id="alerts" class="plain"><li class="muted">No alerts yet.</li></ul>
    </section>
  </main>
  <script src="app.js"></script>
</body>
</html>

````

#### `ui/styles.css`
````css
:root { --bg:#0e1117; --card:#171b24; --line:#262c3a; --text:#e8ecf3; --muted:#8a93a6; --accent:#e10600; --green:#2fd27e; --red:#ff5d5d; }
* { box-sizing: border-box; }
body { margin:0; background:var(--bg); color:var(--text); font:14px/1.45 system-ui,-apple-system,"Segoe UI",Roboto,sans-serif; }
header { display:flex; justify-content:space-between; align-items:center; gap:12px; padding:14px 22px; border-bottom:2px solid var(--accent); background:#12151d; position:sticky; top:0; z-index:5; flex-wrap:wrap; }
h1 { margin:0; font-size:20px; letter-spacing:.3px; } h1 .dot { color:var(--accent); }
.head-right { display:flex; align-items:center; gap:14px; }
.lap { font-weight:700; font-size:18px; font-variant-numeric:tabular-nums; }
.sc { background:#ffb800; color:#111; font-weight:700; padding:2px 10px; border-radius:999px; font-size:12px; }
.live { display:inline-flex; align-items:center; gap:6px; font-size:12px; letter-spacing:.3px; }
.live i { width:10px; height:10px; border-radius:50%; background:var(--green); box-shadow:0 0 0 0 rgba(47,210,126,.7); animation:pulse 1.6s infinite; }
.live.off i { background:var(--red); animation:none; } .live.off b { color:var(--red); } .live b { color:var(--green); }
@keyframes pulse { 70% { box-shadow:0 0 0 8px rgba(47,210,126,0); } 100% { box-shadow:0 0 0 0 rgba(47,210,126,0); } }
main { display:grid; gap:16px; padding:16px 22px 28px; grid-template-columns: minmax(0,1.1fr) minmax(0,1.4fr); grid-template-areas:"board chart" "board pit" "board alerts"; }
.leaderboard { grid-area:board; } .chart { grid-area:chart; } .pit { grid-area:pit; } .alerts { grid-area:alerts; }
@media (max-width: 960px) { main { grid-template-columns:1fr; grid-template-areas:"board" "chart" "pit" "alerts"; padding:12px; } }
.card { background:var(--card); border:1px solid var(--line); border-radius:12px; padding:14px 16px; min-width:0; }
.card h2 { margin:0 0 10px; font-size:13px; text-transform:uppercase; letter-spacing:1px; color:var(--muted); }
.card h2 small { text-transform:none; letter-spacing:0; font-weight:400; margin-left:8px; }
.table-wrap { overflow-x:auto; }
table { width:100%; border-collapse:collapse; font-variant-numeric:tabular-nums; }
th { text-align:left; font-size:11px; color:var(--muted); letter-spacing:1px; padding:6px 8px; border-bottom:1px solid var(--line); }
td { padding:6px 8px; border-bottom:1px solid #1f2430; white-space:nowrap; }
tr.row { cursor:pointer; } tr.row:hover { background:#1d2230; } tr.sel td:nth-child(2) { box-shadow:inset 3px 0 0 var(--c); }
td.pos { font-weight:700; width:44px; } td.drv b { letter-spacing:.5px; } td.drv small { color:var(--muted); margin-left:6px; }
.fl { color:#c04cff; font-weight:700; }
.tyre { display:inline-flex; align-items:center; justify-content:center; width:22px; height:22px; border-radius:50%; font-weight:800; font-size:12px; border:3px solid; color:#fff; }
.tyre.S { border-color:#ff3b30; } .tyre.M { border-color:#ffd60a; } .tyre.H { border-color:#e5e5ea; } .tyre.I { border-color:#30d158; } .tyre.W { border-color:#0a84ff; }
.tyre-age { color:var(--muted); margin-left:6px; font-size:12px; }
.chips { display:flex; flex-wrap:wrap; gap:6px; margin-bottom:8px; }
.chip { border:1px solid var(--line); background:transparent; color:var(--text); border-radius:999px; padding:2px 10px; font-size:12px; cursor:pointer; }
.chip.on { background:var(--c); border-color:var(--c); color:#000; font-weight:700; }
.chart-box { position:relative; height:280px; }
ul.plain { list-style:none; margin:0; padding:0; display:flex; flex-direction:column; gap:6px; max-height:260px; overflow-y:auto; }
ul.plain li { padding:8px 10px; background:#1b202b; border-radius:8px; border-left:3px solid var(--line); }
ul.plain li.pitrow.gain { border-left-color:var(--green); } ul.plain li.pitrow.loss { border-left-color:var(--red); }
.gain-t { color:var(--green); font-weight:700; } .loss-t { color:var(--red); font-weight:700; } .muted { color:var(--muted); }
li.alert.fastest_lap { border-left-color:#c04cff; } li.alert.pit_stop { border-left-color:#ffb800; }
.hidden { display:none; }

````

#### `ui/app.js`  
*WebSocket client, rendering, chart*
````javascript
'use strict';
const PALETTE = ['#ff5d5d','#4cc3ff','#ffd60a','#2fd27e','#c04cff','#ff9f0a','#64d2ff','#ff6ec7','#a3e635','#f0abfc'];
const state = { board: [], pits: [], st: null, selected: new Set(), seeded: false, laps: [], alerts: [] };
const $ = (id) => document.getElementById(id);
const colorOf = (num) => PALETTE[Math.abs(Number(num)) % PALETTE.length];
const fmt = (s, d = 3) => { if (s == null) return '–'; const m = Math.floor(s / 60); return `${m}:${(s - 60 * m).toFixed(d).padStart(d + 3, '0')}`; };
const esc = (t) => String(t ?? '').replace(/[&<>"']/g, (c) => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
const getJSON = async (u) => { const r = await fetch(u); if (!r.ok) throw new Error(u + ' ' + r.status); return r.json(); };

/* ---------- rendering ---------- */
function renderHeader() {
  const st = state.st || {};
  $('lap').textContent = `Lap ${st.current_lap ?? '–'} / ${st.total_laps ?? '–'}`;
  $('session').textContent = st.session_key ? `session ${st.session_key}${st.source ? ' · ' + st.source : ''}${st.mode ? ' · ' + st.mode : ''}` : '';
  const sc = $('sc'); const active = st.safety_car && st.safety_car.active;
  sc.classList.toggle('hidden', !active); sc.textContent = active ? '⚠ ' + st.safety_car.label : '';
}
function renderBoard() {
  const body = $('board');
  if (!state.board.length) { body.innerHTML = '<tr><td colspan="6" class="muted">Waiting for data…</td></tr>'; return; }
  body.innerHTML = state.board.map((r) => {
    const c = (r.tyre_compound || '?')[0];
    const gap = r.position === 1 ? 'Leader' : (r.gap_to_leader_s == null ? '–' : '+' + r.gap_to_leader_s.toFixed(1) + ' s');
    const sel = state.selected.has(r.driver_number) ? ' sel' : '';
    return `<tr class="row${sel}" data-d="${r.driver_number}" style="--c:${colorOf(r.driver_number)}">
      <td class="pos">${r.position ?? '–'}</td>
      <td class="drv"><b>${esc(r.name_acronym || '#' + r.driver_number)}</b><small>${esc(r.team_name || '')}</small></td>
      <td>${gap}</td><td class="${r.is_fastest_lap ? 'fl' : ''}">${fmt(r.lap_time_s, 1)}</td>
      <td><span class="tyre ${c}">${c}</span>${r.tyre_age != null ? `<span class="tyre-age">${r.tyre_age} laps</span>` : ''}</td>
      <td>${r.stops}</td></tr>`;
  }).join('');
}
function renderChips() {
  $('chips').innerHTML = state.board.map((r) =>
    `<button class="chip${state.selected.has(r.driver_number) ? ' on' : ''}" data-d="${r.driver_number}" style="--c:${colorOf(r.driver_number)}">${esc(r.name_acronym || r.driver_number)}</button>`).join('');
}
function renderPits() {
  const ul = $('pits');
  if (!state.pits.length) { ul.innerHTML = '<li class="muted">No pit stops yet.</li>'; return; }
  ul.innerHTML = state.pits.map((p) => {
    const name = esc(p.name_acronym || '#' + p.driver_number);
    const lane = p.pit_duration_s != null ? `${p.pit_duration_s.toFixed(1)} s` : 'n/a';
    if (p.positions_change == null) return `<li class="pitrow"><b>${name}</b>, lap ${p.lap_number} · Pit lane time: ${lane} · <span class="muted">effect pending (needs 3 laps after the stop)</span></li>`;
    const ch = p.positions_change; const cls = ch > 0 ? 'gain' : ch < 0 ? 'loss' : '';
    const sign = ch > 0 ? '+' + ch : ch < 0 ? '−' + Math.abs(ch) : '0';
    const avg = (p.avg_lap_before_s != null && p.avg_lap_after_s != null) ? ` · Avg lap: ${p.avg_lap_before_s.toFixed(1)} → ${p.avg_lap_after_s.toFixed(1)} s` : '';
    return `<li class="pitrow ${cls}"><b>${name}</b>, lap ${p.lap_number} · Pit lane time: ${lane} · P${p.position_before} → P${p.position_after} · <span class="${ch > 0 ? 'gain-t' : ch < 0 ? 'loss-t' : ''}">${sign}</span>${avg}</li>`;
  }).join('');
}
function renderAlerts() {
  const ul = $('alerts'); const items = [];
  const sc = state.st && state.st.safety_car;
  for (const a of state.alerts.slice(0, 15)) items.push(`<li class="alert ${esc(a.kind)}">${esc(a.text)}</li>`);
  items.push(`<li class="alert ${sc && sc.active ? 'pit_stop' : ''}">${esc(sc ? sc.label : 'Safety car: not active')}</li>`);
  ul.innerHTML = items.join('');
}

/* ---------- chart ---------- */
const pitMarkers = {
  id: 'pitMarkers',
  afterDatasetsDraw(chart) {
    const { ctx, chartArea, scales } = chart; if (!scales.x) return;
    chart.data.datasets.forEach((ds, i) => {
      if (!chart.isDatasetVisible(i)) return;
      (ds.pitLaps || []).forEach((lap) => {
        const idx = chart.data.labels.indexOf(lap); if (idx < 0) return;
        const x = scales.x.getPixelForValue(idx);
        ctx.save(); ctx.setLineDash([5, 4]); ctx.strokeStyle = ds.borderColor; ctx.lineWidth = 1.2; ctx.globalAlpha = .8;
        ctx.beginPath(); ctx.moveTo(x, chartArea.top); ctx.lineTo(x, chartArea.bottom); ctx.stroke(); ctx.restore();
      });
    });
  },
};
let chart;
function ensureChart() {
  if (chart || typeof Chart === 'undefined') return;
  Chart.defaults.color = '#8a93a6'; Chart.defaults.borderColor = '#262c3a';
  chart = new Chart($('lapchart'), {
    type: 'line', data: { labels: [], datasets: [] }, plugins: [pitMarkers],
    options: { responsive: true, maintainAspectRatio: false, animation: false, interaction: { mode: 'nearest', intersect: false },
      scales: { x: { title: { display: true, text: 'Lap' } }, y: { title: { display: true, text: 'Lap time (s)' }, ticks: { callback: (v) => fmt(v) } } },
      plugins: { legend: { display: false }, tooltip: { callbacks: { label: (c) => `${c.dataset.label}: ${fmt(c.parsed.y)}` } } } },
  });
}
async function refreshChart() {
  ensureChart(); if (!chart) return;
  const drivers = [...state.selected]; if (!drivers.length) { chart.data.labels = []; chart.data.datasets = []; chart.update(); return; }
  const rows = await getJSON('/api/laps?last=20&driver=' + drivers.join(','));
  const labels = [...new Set(rows.map((r) => r.lap_number))].sort((a, b) => a - b);
  chart.data.labels = labels;
  chart.data.datasets = drivers.map((d) => {
    const mine = rows.filter((r) => r.driver_number === d); const by = Object.fromEntries(mine.map((r) => [r.lap_number, r]));
    const color = colorOf(d);
    const times = labels.map((n) => (by[n] ? by[n].lap_time_s : null));
    // clip the y axis to normal racing laps so pit/safety-car laps do not flatten the chart
    return { label: (mine[0] && mine[0].name_acronym) || String(d), data: times, borderColor: color, backgroundColor: color, tension: .25, pointRadius: 2.5,
             spanGaps: true, pitLaps: mine.filter((r) => r.is_pit_lap).map((r) => r.lap_number) };
  });
  const all = chart.data.datasets.flatMap((d) => d.data).filter((v) => v != null).sort((a, b) => a - b);
  if (all.length) { const med = all[Math.floor(all.length / 2)]; chart.options.scales.y.min = Math.floor(med - 4); chart.options.scales.y.max = Math.ceil(med + 14); }
  chart.update();
}

/* ---------- data loading ---------- */
function seedSelection() {
  if (state.seeded || !state.board.length) return;
  state.board.slice(0, 3).forEach((r) => state.selected.add(r.driver_number)); state.seeded = true;
}
function renderAll() { seedSelection(); renderHeader(); renderBoard(); renderChips(); renderPits(); renderAlerts(); }
function applySnapshot(s) {
  state.st = s.state; state.board = s.leaderboard; state.pits = s.pit_stops; state.alerts = (s.state && s.state.alerts) || [];
  renderAll(); refreshChart().catch(console.error);
}
let refreshTimer = null;
function scheduleRefresh() {
  clearTimeout(refreshTimer);
  refreshTimer = setTimeout(async () => {      // debounce bursts of events (4 workers => many events)
    try {
      const [board, pits, st] = await Promise.all([getJSON('/api/leaderboard'), getJSON('/api/pit-stops'), getJSON('/api/state')]);
      state.board = board; state.pits = pits; state.st = st; state.alerts = st.alerts || [];
      renderAll(); await refreshChart();
    } catch (e) { console.error(e); }
  }, 350);
}

/* ---------- WebSocket with auto-reconnect ---------- */
let ws, backoff = 1000;
function setLive(on) { const el = $('live'); el.classList.toggle('off', !on); el.querySelector('b').textContent = on ? 'Live via WebSocket' : 'Reconnecting…'; }
function connect() {
  ws = new WebSocket(`${location.protocol === 'https:' ? 'wss' : 'ws'}://${location.host}/ws`);
  ws.onopen = () => { setLive(true); backoff = 1000; };
  ws.onmessage = (m) => {
    const msg = JSON.parse(m.data);
    if (msg.type === 'snapshot') applySnapshot(msg);
    else if (msg.type === 'event') {
      if (msg.event === 'alert' && msg.text) { state.alerts.unshift({ kind: msg.kind, text: msg.text }); renderAlerts(); }
      scheduleRefresh();
    }
  };
  ws.onclose = () => { setLive(false); setTimeout(connect, backoff); backoff = Math.min(backoff * 2, 10000); };
  ws.onerror = () => ws.close();
}

document.addEventListener('click', (e) => {
  const el = e.target.closest('[data-d]'); if (!el) return;
  const d = Number(el.dataset.d);
  state.selected.has(d) ? state.selected.delete(d) : state.selected.add(d);
  renderBoard(); renderChips(); refreshChart().catch(console.error);
});

setLive(false);
getJSON('/api/state').then(() => scheduleRefresh()).catch(() => {});   // first paint even before the socket is up
connect();

````

#### `ui/nginx.conf`  
*serves UI and proxies /api and /ws to the API*
````nginx
map $http_upgrade $connection_upgrade { default upgrade; '' close; }

server {
    listen 80;
    server_name _;
    root /usr/share/nginx/html;
    index index.html;

    location / { try_files $uri /index.html; }

    location /api/ {
        proxy_pass http://api:8000;
        proxy_set_header Host $host;
    }
    location = /health { proxy_pass http://api:8000/health; }
    location = /ws {
        proxy_pass http://api:8000/ws;
        proxy_http_version 1.1;
        proxy_set_header Upgrade $http_upgrade;
        proxy_set_header Connection $connection_upgrade;
        proxy_set_header Host $host;
        proxy_read_timeout 3600s;
    }
}

````

#### `ui/Dockerfile`
````dockerfile
FROM nginx:1.27.1-alpine
COPY nginx.conf /etc/nginx/conf.d/default.conf
COPY index.html app.js styles.css /usr/share/nginx/html/

````


---
## STEP 8 — Prometheus, alerts and Grafana
**Goal:** Prometheus scrapes workers (Docker DNS service discovery, so scaling works), RabbitMQ :15692 and Pushgateway every 15 s. Grafana is provisioned from files: datasource, dashboard 'PitWall Pipeline Health' (workers up, queue depth, batches/min, dead-letter count, rows rejected, p95 processing time, ingestor last success) and alert rules (no workers, queue backlog > 2 min, dead letters increasing, stale ingestor).

**Files for this step:**
- `monitoring/prometheus.yml`
- `monitoring/alert_rules.yml` — Prometheus alert rules
- `monitoring/grafana/provisioning/datasources/prometheus.yml`
- `monitoring/grafana/provisioning/dashboards/dashboards.yml`
- `monitoring/grafana/provisioning/alerting/pitwall-alerts.yml` — Grafana alert rules
- `monitoring/grafana/dashboards/pitwall-health.json`

**Run / check:**
````bash
docker compose up -d prometheus grafana
# Prometheus -> Status -> Targets: 4 worker targets, rabbitmq, pushgateway all UP (http://localhost:9090/targets)
# Grafana http://localhost:3000 -> Dashboards -> PitWall -> PitWall Pipeline Health; Alerting -> Alert rules
````

**You should see:** all panels show data; stopping all workers (docker compose stop worker) makes 'No workers up' fire after ~1-2 min.

### Code
#### `monitoring/prometheus.yml`
````yaml
global:
  scrape_interval: 15s
  evaluation_interval: 15s

rule_files:
  - /etc/prometheus/alert_rules.yml

scrape_configs:
  # Every worker replica is discovered through Docker DNS (the A record of the service name returns all replica IPs),
  # so `docker compose up --scale worker=N` is picked up automatically within refresh_interval.
  - job_name: workers
    dns_sd_configs:
      - names: [worker]
        type: A
        port: 8000
        refresh_interval: 15s

  - job_name: rabbitmq
    static_configs:
      - targets: ['rabbitmq:15692']

  # honor_labels keeps job="ingestor" that the ingestor pushed
  - job_name: pushgateway
    honor_labels: true
    static_configs:
      - targets: ['pushgateway:9091']

````

#### `monitoring/alert_rules.yml`  
*Prometheus alert rules*
````yaml
groups:
  - name: pitwall-pipeline
    rules:
      - alert: NoWorkersUp
        expr: (count(up{job="workers"} == 1) or vector(0)) < 1
        for: 1m
        labels: {severity: critical}
        annotations:
          summary: "No PitWall worker is up"
      - alert: QueueBacklog
        expr: sum(rabbitmq_queue_messages_ready) + sum(rabbitmq_queue_messages_unacked) > 100
        for: 2m
        labels: {severity: warning}
        annotations:
          summary: "More than 100 batches waiting/in flight for over 2 minutes"
      - alert: DeadLetterIncreasing
        expr: sum(increase(dead_letter_total[5m])) > 0
        labels: {severity: warning}
        annotations:
          summary: "Batches are being dead-lettered"
      - alert: IngestorStale
        expr: time() - max(last_success_timestamp{job="ingestor"}) > 900
        for: 1m
        labels: {severity: warning}
        annotations:
          summary: "Ingestor has not completed a successful run for 15 minutes"

````

#### `monitoring/grafana/provisioning/datasources/prometheus.yml`
````yaml
apiVersion: 1
datasources:
  - name: Prometheus
    uid: prometheus
    type: prometheus
    access: proxy
    url: http://prometheus:9090
    isDefault: true
    editable: false

````

#### `monitoring/grafana/provisioning/dashboards/dashboards.yml`
````yaml
apiVersion: 1
providers:
  - name: pitwall
    folder: PitWall
    type: file
    disableDeletion: false
    allowUiUpdates: true
    options:
      path: /var/lib/grafana/dashboards

````

#### `monitoring/grafana/provisioning/alerting/pitwall-alerts.yml`  
*Grafana alert rules*
````yaml
apiVersion: 1
groups:
  - orgId: 1
    name: pitwall-pipeline
    folder: PitWall
    interval: 1m
    rules:
      - uid: pw-no-workers
        title: No workers up
        condition: C
        data:
          - refId: A
            relativeTimeRange: {from: 600, to: 0}
            datasourceUid: prometheus
            model:
              expr: 'count(up{job="workers"} == 1) or vector(0)'
              instant: true
              refId: A
          - refId: B
            datasourceUid: __expr__
            model:
              type: reduce
              expression: A
              reducer: last
              refId: B
          - refId: C
            datasourceUid: __expr__
            model:
              type: threshold
              expression: B
              conditions:
                - evaluator: {type: lt, params: [1]}
              refId: C
        noDataState: Alerting
        execErrorState: Error
        for: 1m
        labels: {severity: critical}
        annotations: {summary: 'No PitWall worker is running'}
      - uid: pw-queue-backlog
        title: Queue depth above threshold
        condition: C
        data:
          - refId: A
            relativeTimeRange: {from: 600, to: 0}
            datasourceUid: prometheus
            model:
              expr: 'sum(rabbitmq_queue_messages_ready) + sum(rabbitmq_queue_messages_unacked)'
              instant: true
              refId: A
          - refId: B
            datasourceUid: __expr__
            model:
              type: reduce
              expression: A
              reducer: last
              refId: B
          - refId: C
            datasourceUid: __expr__
            model:
              type: threshold
              expression: B
              conditions:
                - evaluator: {type: gt, params: [100]}
              refId: C
        noDataState: OK
        execErrorState: Error
        for: 2m
        labels: {severity: warning}
        annotations: {summary: 'More than 100 batches waiting or in flight for 2 minutes'}
      - uid: pw-dead-letter
        title: Dead-letter count increasing
        condition: C
        data:
          - refId: A
            relativeTimeRange: {from: 600, to: 0}
            datasourceUid: prometheus
            model:
              expr: 'sum(increase(dead_letter_total[5m])) or vector(0)'
              instant: true
              refId: A
          - refId: B
            datasourceUid: __expr__
            model:
              type: reduce
              expression: A
              reducer: last
              refId: B
          - refId: C
            datasourceUid: __expr__
            model:
              type: threshold
              expression: B
              conditions:
                - evaluator: {type: gt, params: [0]}
              refId: C
        noDataState: OK
        execErrorState: Error
        for: 0s
        labels: {severity: warning}
        annotations: {summary: 'Batches are being dead-lettered'}
      - uid: pw-ingestor-stale
        title: Ingestor has not succeeded recently
        condition: C
        data:
          - refId: A
            relativeTimeRange: {from: 600, to: 0}
            datasourceUid: prometheus
            model:
              expr: 'time() - max(last_success_timestamp{job="ingestor"})'
              instant: true
              refId: A
          - refId: B
            datasourceUid: __expr__
            model:
              type: reduce
              expression: A
              reducer: last
              refId: B
          - refId: C
            datasourceUid: __expr__
            model:
              type: threshold
              expression: B
              conditions:
                - evaluator: {type: gt, params: [900]}
              refId: C
        noDataState: OK
        execErrorState: Error
        for: 1m
        labels: {severity: warning}
        annotations: {summary: 'No successful ingestor run for 15 minutes'}

````

#### `monitoring/grafana/dashboards/pitwall-health.json`
````json
{
  "uid": "pitwall-health",
  "title": "PitWall Pipeline Health",
  "tags": [
    "pitwall"
  ],
  "timezone": "browser",
  "schemaVersion": 39,
  "version": 1,
  "refresh": "15s",
  "time": {
    "from": "now-30m",
    "to": "now"
  },
  "panels": [
    {
      "id": 1,
      "title": "Workers up",
      "type": "stat",
      "datasource": {
        "type": "prometheus",
        "uid": "prometheus"
      },
      "gridPos": {
        "x": 0,
        "y": 0,
        "w": 4,
        "h": 5
      },
      "targets": [
        {
          "refId": "A",
          "expr": "count(up{job=\"workers\"} == 1) or vector(0)",
          "legendFormat": "",
          "datasource": {
            "type": "prometheus",
            "uid": "prometheus"
          }
        }
      ],
      "fieldConfig": {
        "defaults": {
          "thresholds": {
            "mode": "absolute",
            "steps": [
              {
                "color": "red",
                "value": null
              },
              {
                "color": "green",
                "value": 1
              }
            ]
          }
        },
        "overrides": []
      },
      "options": {
        "reduceOptions": {
          "calcs": [
            "lastNotNull"
          ]
        },
        "colorMode": "background"
      }
    },
    {
      "id": 2,
      "title": "Dead-letter batches (total)",
      "type": "stat",
      "datasource": {
        "type": "prometheus",
        "uid": "prometheus"
      },
      "gridPos": {
        "x": 4,
        "y": 0,
        "w": 4,
        "h": 5
      },
      "targets": [
        {
          "refId": "A",
          "expr": "sum(dead_letter_total) or vector(0)",
          "legendFormat": "",
          "datasource": {
            "type": "prometheus",
            "uid": "prometheus"
          }
        }
      ],
      "fieldConfig": {
        "defaults": {
          "thresholds": {
            "mode": "absolute",
            "steps": [
              {
                "color": "green",
                "value": null
              },
              {
                "color": "red",
                "value": 1
              }
            ]
          }
        },
        "overrides": []
      },
      "options": {
        "reduceOptions": {
          "calcs": [
            "lastNotNull"
          ]
        },
        "colorMode": "background"
      }
    },
    {
      "id": 3,
      "title": "Rows rejected (total)",
      "type": "stat",
      "datasource": {
        "type": "prometheus",
        "uid": "prometheus"
      },
      "gridPos": {
        "x": 8,
        "y": 0,
        "w": 4,
        "h": 5
      },
      "targets": [
        {
          "refId": "A",
          "expr": "sum(rows_rejected_total) or vector(0)",
          "legendFormat": "",
          "datasource": {
            "type": "prometheus",
            "uid": "prometheus"
          }
        }
      ],
      "fieldConfig": {
        "defaults": {
          "thresholds": {
            "mode": "absolute",
            "steps": [
              {
                "color": "green",
                "value": null
              },
              {
                "color": "yellow",
                "value": 1
              }
            ]
          }
        },
        "overrides": []
      },
      "options": {
        "reduceOptions": {
          "calcs": [
            "lastNotNull"
          ]
        },
        "colorMode": "background"
      }
    },
    {
      "id": 4,
      "title": "Ingestor: seconds since last success",
      "type": "stat",
      "datasource": {
        "type": "prometheus",
        "uid": "prometheus"
      },
      "gridPos": {
        "x": 12,
        "y": 0,
        "w": 6,
        "h": 5
      },
      "targets": [
        {
          "refId": "A",
          "expr": "time() - max(last_success_timestamp{job=\"ingestor\"})",
          "legendFormat": "",
          "datasource": {
            "type": "prometheus",
            "uid": "prometheus"
          }
        }
      ],
      "fieldConfig": {
        "defaults": {
          "unit": "s",
          "thresholds": {
            "mode": "absolute",
            "steps": [
              {
                "color": "green",
                "value": null
              },
              {
                "color": "yellow",
                "value": 400
              },
              {
                "color": "red",
                "value": 900
              }
            ]
          }
        },
        "overrides": []
      },
      "options": {
        "reduceOptions": {
          "calcs": [
            "lastNotNull"
          ]
        },
        "colorMode": "background"
      }
    },
    {
      "id": 5,
      "title": "Processing time p95",
      "type": "stat",
      "datasource": {
        "type": "prometheus",
        "uid": "prometheus"
      },
      "gridPos": {
        "x": 18,
        "y": 0,
        "w": 6,
        "h": 5
      },
      "targets": [
        {
          "refId": "A",
          "expr": "histogram_quantile(0.95, sum(rate(processing_seconds_bucket[5m])) by (le))",
          "legendFormat": "",
          "datasource": {
            "type": "prometheus",
            "uid": "prometheus"
          }
        }
      ],
      "fieldConfig": {
        "defaults": {
          "unit": "s"
        },
        "overrides": []
      },
      "options": {
        "reduceOptions": {
          "calcs": [
            "lastNotNull"
          ]
        },
        "colorMode": "background"
      }
    },
    {
      "id": 6,
      "title": "Queue depth (ready + unacked)",
      "type": "timeseries",
      "datasource": {
        "type": "prometheus",
        "uid": "prometheus"
      },
      "gridPos": {
        "x": 0,
        "y": 5,
        "w": 12,
        "h": 8
      },
      "targets": [
        {
          "refId": "A",
          "expr": "sum(rabbitmq_queue_messages_ready)",
          "legendFormat": "ready",
          "datasource": {
            "type": "prometheus",
            "uid": "prometheus"
          }
        },
        {
          "refId": "B",
          "expr": "sum(rabbitmq_queue_messages_unacked)",
          "legendFormat": "unacked",
          "datasource": {
            "type": "prometheus",
            "uid": "prometheus"
          }
        }
      ],
      "fieldConfig": {
        "defaults": {},
        "overrides": []
      },
      "options": {}
    },
    {
      "id": 7,
      "title": "Batches per minute",
      "type": "timeseries",
      "datasource": {
        "type": "prometheus",
        "uid": "prometheus"
      },
      "gridPos": {
        "x": 12,
        "y": 5,
        "w": 12,
        "h": 8
      },
      "targets": [
        {
          "refId": "A",
          "expr": "sum(rate(batches_processed_total[1m])) * 60",
          "legendFormat": "processed / min",
          "datasource": {
            "type": "prometheus",
            "uid": "prometheus"
          }
        }
      ],
      "fieldConfig": {
        "defaults": {},
        "overrides": []
      },
      "options": {}
    },
    {
      "id": 8,
      "title": "Batches per worker (per minute)",
      "type": "timeseries",
      "datasource": {
        "type": "prometheus",
        "uid": "prometheus"
      },
      "gridPos": {
        "x": 0,
        "y": 13,
        "w": 12,
        "h": 8
      },
      "targets": [
        {
          "refId": "A",
          "expr": "sum by (instance) (rate(batches_processed_total[1m])) * 60",
          "legendFormat": "{{instance}}",
          "datasource": {
            "type": "prometheus",
            "uid": "prometheus"
          }
        }
      ],
      "fieldConfig": {
        "defaults": {},
        "overrides": []
      },
      "options": {}
    },
    {
      "id": 9,
      "title": "Rows written / rejected per minute",
      "type": "timeseries",
      "datasource": {
        "type": "prometheus",
        "uid": "prometheus"
      },
      "gridPos": {
        "x": 12,
        "y": 13,
        "w": 12,
        "h": 8
      },
      "targets": [
        {
          "refId": "A",
          "expr": "sum by (table) (rate(rows_written_total[1m])) * 60",
          "legendFormat": "written {{table}}",
          "datasource": {
            "type": "prometheus",
            "uid": "prometheus"
          }
        },
        {
          "refId": "B",
          "expr": "sum by (reason) (rate(rows_rejected_total[1m])) * 60",
          "legendFormat": "rejected {{reason}}",
          "datasource": {
            "type": "prometheus",
            "uid": "prometheus"
          }
        }
      ],
      "fieldConfig": {
        "defaults": {},
        "overrides": []
      },
      "options": {}
    }
  ],
  "templating": {
    "list": []
  },
  "annotations": {
    "list": []
  }
}
````


---
## STEP 9 — Scaling demo and consistency check
**Goal:** Show that more workers drain a burst faster, and verify no duplicates / lost rows.

**Files for this step:**
- `scripts/verify.py` — row counts, duplicate check, batch statuses, queue depth, md5 fingerprint
- `scripts/demo_scaling.sh` — 1 worker -> burst of 200 -> queue grows -> scale to 4 -> drains faster

**Run / check:**
````bash
./scripts/demo_scaling.sh
docker compose run --rm --no-deps ingestor python /scripts/verify.py --session-key 9900 --expect-laps 200
````

**You should see:** queue 'ready' climbs with 1 worker and drains noticeably faster after scaling; verify prints RESULT: OK.

### Code
#### `scripts/verify.py`  
*row counts, duplicate check, batch statuses, queue depth, md5 fingerprint*
````python
"""Consistency check. Run inside the ingestor image:
    docker compose run --rm --no-deps ingestor python /scripts/verify.py --session-key 9900 --expect-laps 200 --wait
Prints row counts, duplicate check, batch status counts, dead letters, queue depth and a content FINGERPRINT
(md5 over all lap + pit rows of the session, independent of the session key) so two runs can be compared.
Exit code 1 when an expectation fails."""
import argparse
import hashlib
import sys
import time

sys.path.insert(0, "/app")
from app import mq, store   # noqa: E402


def queue_depth():
    conn, ch = store.connect_mq()
    n = ch.queue_declare(queue=mq.QUEUE, passive=True).method.message_count
    dead = ch.queue_declare(queue=mq.DEAD_QUEUE, passive=True).method.message_count
    conn.close()
    return n, dead


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--session-key", type=int, required=True)
    ap.add_argument("--expect-laps", type=int)
    ap.add_argument("--wait", action="store_true", help="wait until the queue is drained and no batch is pending/processing")
    ap.add_argument("--timeout", type=int, default=600)
    a = ap.parse_args()
    db, sk = store.connect_db(), a.session_key
    inflight_sql = ("SELECT COUNT(*) AS n FROM batches WHERE status IN ('pending','processing') "
                    "AND metadata->>'session_key' = %s")
    if a.wait:
        t0 = time.time()
        while time.time() - t0 < a.timeout:
            ready, _ = queue_depth()
            inflight = db.execute(inflight_sql, (str(sk),)).fetchone()["n"]
            if ready == 0 and inflight == 0:
                break
            time.sleep(1)
        else:
            print("TIMEOUT waiting for drain")
            return 1
    ok = True
    laps = db.execute("SELECT COUNT(*) AS n FROM laps WHERE session_key = %s", (sk,)).fetchone()["n"]
    pits = db.execute("SELECT COUNT(*) AS n FROM pit_stops WHERE session_key = %s", (sk,)).fetchone()["n"]
    dupes = db.execute("""SELECT COUNT(*) AS n FROM (SELECT 1 FROM laps WHERE session_key = %s
                          GROUP BY driver_number, lap_number HAVING COUNT(*) > 1) x""", (sk,)).fetchone()["n"]
    statuses = {r["status"]: r["n"] for r in db.execute(
        "SELECT status, COUNT(*) AS n FROM batches WHERE metadata->>'session_key' = %s GROUP BY status", (str(sk),))}
    dead = db.execute("SELECT COUNT(*) AS n FROM dead_letter_batches").fetchone()["n"]
    ready, dead_q = queue_depth()
    print(f"session_key={sk} laps={laps} pit_stops={pits} duplicate_lap_keys={dupes}")
    print(f"batch statuses: {statuses or '{}'} | dead_letter_batches rows (all): {dead} | queue ready={ready} dead_queue={dead_q}")
    if dupes:
        ok = False
    if a.expect_laps is not None and laps != a.expect_laps:
        print(f"FAIL: expected {a.expect_laps} laps, found {laps}")
        ok = False
    rows = db.execute("""SELECT driver_number, lap_number, lap_time_s, position, gap_to_leader_s, tyre_compound, tyre_age,
                                is_fastest_lap, is_pit_lap FROM laps WHERE session_key = %s ORDER BY 1, 2""", (sk,)).fetchall()
    rows += db.execute("""SELECT driver_number, lap_number, pit_duration_s, position_before, position_after, positions_change,
                                 avg_lap_before_s, avg_lap_after_s FROM pit_stops WHERE session_key = %s ORDER BY 1, 2""", (sk,)).fetchall()
    h = hashlib.md5(repr([tuple(r.values()) for r in rows]).encode()).hexdigest()
    print(f"FINGERPRINT={h}")
    print("RESULT: OK" if ok else "RESULT: FAILED")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())

````

#### `scripts/demo_scaling.sh`  
*1 worker -> burst of 200 -> queue grows -> scale to 4 -> drains faster*
````bash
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

````

---
## Viva questions you must be able to answer
1. Why UNIQUE(session_key, driver_number, lap_number) and `ON CONFLICT DO UPDATE`? (idempotency: same batch twice = same rows)
2. Explain the pit-stop effect with numbers. (position at lap L-1 vs L+3; positions_change = before − after; avg of 3 laps before/after without in/out laps)
3. Why is it recomputed after every batch? (batches arrive out of order; the 3-lap window may be incomplete at first)
4. How are position and gap derived? (OpenF1 /position at lap end; gap = cumulative race time minus the leader's)
5. Redis pub/sub → WebSocket flow; why subscribe before sending the snapshot? (no event is lost in between)
6. How does Prometheus discover 4 workers? (Docker DNS `dns_sd_configs` on service name `worker`)
7. What does each Grafana panel show and which alert fires when? 
8. Why an advisory lock per session? (derived data is recomputed for the whole session, so writers of one session are serialised)

## Evidence checklist (screenshots)
- [ ] `\dt` + `\d laps` · [ ] pytest green · [ ] idempotency test · [ ] curl of the endpoints / Swagger
- [ ] dashboard with leaderboard, chart, pit panel, alerts · [ ] Prometheus targets (4 workers UP) · [ ] Grafana dashboard + alert rules · [ ] scaling demo output
