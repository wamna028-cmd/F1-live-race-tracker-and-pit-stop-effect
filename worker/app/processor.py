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
    rejected_samples: list[dict] = field(default_factory=list)   # raw rows kept in the rejected_rows table

    def add_rejected(self, cr: T.CleanResult) -> None:
        for k, v in cr.rejected.items():
            self.rejected[k] = self.rejected.get(k, 0) + v
        room = T.MAX_REJECT_SAMPLES - len(self.rejected_samples)
        if room > 0:
            self.rejected_samples.extend(cr.samples[:room])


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
UPSERT_DRIVER_NAME = """
INSERT INTO drivers (driver_number, name_acronym, team_name)
VALUES (%(driver_number)s, %(name_acronym)s, %(team_name)s)
ON CONFLICT (driver_number) DO UPDATE SET name_acronym = EXCLUDED.name_acronym,
    team_name = COALESCE(EXCLUDED.team_name, drivers.team_name)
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


INSERT_REJECTED = """
INSERT INTO rejected_rows (batch_id, kind, reason, raw_row) VALUES (%s, %s, %s, %s::jsonb)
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
    names = T.extract_driver_names(rows) if meta.get("format") == "csv" else []
    if names:                       # CSV backup files carry driver acronyms -> dashboard shows VER instead of #3
        cur.executemany(UPSERT_DRIVER_NAME, names)
        res.rows_written["drivers"] = len(names)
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
        if result.rejected_samples:       # same transaction: a redelivered batch replaces its own samples
            cur.execute("DELETE FROM rejected_rows WHERE batch_id = %s", (msg["batch_id"],))
            cur.executemany(INSERT_REJECTED, [(msg["batch_id"], kind, x["reason"], json.dumps(x["row"], default=str))
                                              for x in result.rejected_samples])
        cur.execute("UPDATE batches SET status = 'done', updated_at = now() WHERE batch_id = %s", (msg["batch_id"],))
    return result
