"""PitWall API: REST + WebSocket (Redis pub/sub fan-out)."""
from __future__ import annotations

import asyncio
import json
import logging
import os
import time
from datetime import datetime, timezone
from statistics import median

import redis
import redis.asyncio as aredis
from fastapi import FastAPI, HTTPException, Query, WebSocket, WebSocketDisconnect
from fastapi.concurrency import run_in_threadpool
from fastapi.middleware.cors import CORSMiddleware
from psycopg.rows import dict_row
from psycopg.types.json import Json
from psycopg_pool import ConnectionPool

logging.basicConfig(level=logging.INFO)
log = logging.getLogger("pitwall.api")

PG_DSN = os.getenv("PG_DSN") or "postgresql://{u}:{p}@{h}:{port}/{db}".format(
    u=os.getenv("POSTGRES_USER", "pitwall"),
    p=os.getenv("POSTGRES_PASSWORD", "pitwall"),
    h=os.getenv("POSTGRES_HOST", "postgres"),
    port=os.getenv("POSTGRES_PORT", "5432"),
    db=os.getenv("POSTGRES_DB", "pitwall")
)

REDIS_URL = os.getenv("REDIS_URL", "redis://redis:6379/0")
EVENT_CHANNEL, ALERT_LIST = "pitwall:events", "pitwall:alerts"
SC_RATIO = 1.3
# Demo playback: the UI shows one more lap every N seconds. 0 = off (the UI then shows whatever laps the pipeline has stored).
REPLAY_SECONDS_PER_LAP = float(os.getenv("REPLAY_SECONDS_PER_LAP", "0"))
CLOCK_KEY = "replay_clock"
# Dedicated advisory lock shared with the ingestor so replay restarts and ticks never race.
REPLAY_LOCK_ID = 987654321

app = FastAPI(title="PitWall API", version="1.0")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"]
)

pool = ConnectionPool(
    PG_DSN,
    min_size=1,
    max_size=8,
    kwargs={"row_factory": dict_row, "autocommit": True},
    open=False
)

sync_redis = redis.Redis.from_url(
    REDIS_URL,
    socket_timeout=3,
    decode_responses=True
)


# ------------------------------------------------------------------
# DATABASE
# ------------------------------------------------------------------

def _q(sql, params=None, one=False):
    with pool.connection() as conn:
        cur = conn.execute(sql, params or {})
        return cur.fetchone() if one else cur.fetchall()


# ------------------------------------------------------------------
# REPLAY CLOCK  (synchronized with ingest_state via replay_gen)
# ------------------------------------------------------------------

def _ingest_state() -> dict:
    row = _q("SELECT value FROM kv_state WHERE key = 'ingest_state'", one=True)
    return row["value"] if row else {}


def _clock_get():
    row = _q("SELECT value FROM kv_state WHERE key = %s", (CLOCK_KEY,), True)
    return row["value"] if row else None


def _kv_set_tx(conn, key: str, value: dict) -> None:
    conn.execute(
        """INSERT INTO kv_state (key, value) VALUES (%s, %s)
           ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value, updated_at = now()""",
        (key, Json(value)))


def _clock_set(value: dict) -> None:
    with pool.connection() as conn:
        _kv_set_tx(conn, CLOCK_KEY, value)


def _clock_new(ing: dict, now: float | None = None) -> dict:
    now = time.time() if now is None else now
    total = int(ing["total_laps"])
    gen = int(ing.get("replay_gen", 0))
    return {
        "session_key": int(ing["session_key"]),
        "total_laps": total,
        "current_lap": 1,
        "running": total > 1,
        "replay_gen": gen,
        "last_tick_at": now,
        "next_tick_at": (now + REPLAY_SECONDS_PER_LAP) if REPLAY_SECONDS_PER_LAP > 0 else None,
    }


def _clock_sync():
    """Keep replay_clock synchronized with ingest_state (session_key, total_laps, replay_gen).
    A new race or a new ingestor replay_gen resets the clock to Lap 1.
    Restarting the API alone does NOT reset an ongoing replay."""
    now = time.time()
    reset_clock = None
    with pool.connection() as conn:
        with conn.transaction():
            conn.execute("SELECT pg_advisory_xact_lock(%s)", (REPLAY_LOCK_ID,))
            ing_row = conn.execute("SELECT value FROM kv_state WHERE key = 'ingest_state' FOR UPDATE").fetchone()
            ing = dict(ing_row["value"]) if ing_row and isinstance(ing_row["value"], dict) else {}
            if not ing.get("session_key") or not ing.get("total_laps"):
                return None, False
            clk_row = conn.execute("SELECT value FROM kv_state WHERE key = %s FOR UPDATE", (CLOCK_KEY,)).fetchone()
            clock = dict(clk_row["value"]) if clk_row and isinstance(clk_row["value"], dict) else None
            ing_sk = int(ing["session_key"])
            ing_total = int(ing["total_laps"])
            ing_gen = int(ing.get("replay_gen", 0))
            if (not clock
                    or clock.get("session_key") != ing_sk
                    or clock.get("total_laps") != ing_total
                    or int(clock.get("replay_gen", -1)) != ing_gen):
                clock = _clock_new(ing, now=now)
                _kv_set_tx(conn, CLOCK_KEY, clock)
                reset_clock = clock
            elif clock.get("running") and clock.get("next_tick_at") is None and REPLAY_SECONDS_PER_LAP > 0:
                base = float(clock.get("last_tick_at") or now)
                clock["last_tick_at"] = base
                clock["next_tick_at"] = base + REPLAY_SECONDS_PER_LAP
                _kv_set_tx(conn, CLOCK_KEY, clock)
    return clock, reset_clock is not None


def _clock_tick():
    now = time.time()
    with pool.connection() as conn:
        with conn.transaction():
            conn.execute("SELECT pg_advisory_xact_lock(%s)", (REPLAY_LOCK_ID,))
            ing_row = conn.execute("SELECT value FROM kv_state WHERE key = 'ingest_state' FOR UPDATE").fetchone()
            ing = dict(ing_row["value"]) if ing_row and isinstance(ing_row["value"], dict) else {}
            clk_row = conn.execute("SELECT value FROM kv_state WHERE key = %s FOR UPDATE", (CLOCK_KEY,)).fetchone()
            clock = dict(clk_row["value"]) if clk_row and isinstance(clk_row["value"], dict) else None
            if not clock or not clock.get("running"):
                return None
            if (not ing.get("session_key") or not ing.get("total_laps")
                    or int(ing["session_key"]) != int(clock["session_key"])
                    or int(ing["total_laps"]) != int(clock["total_laps"])
                    or int(ing.get("replay_gen", 0)) != int(clock.get("replay_gen", -1))):
                return None
            next_tick_at = clock.get("next_tick_at")
            if next_tick_at is None:
                base = float(clock.get("last_tick_at") or now)
                next_tick_at = base + REPLAY_SECONDS_PER_LAP
            else:
                next_tick_at = float(next_tick_at)
            if now < next_tick_at - 0.05:
                return None
            target_lap = min(int(clock["total_laps"]), int(clock["current_lap"]) + 1)
            # Keep API from advancing ahead of the ingestor during the active replay generation.
            if (ing.get("mode") == "replay"
                    and ing.get("last_fed_lap") is not None
                    and not ing.get("finished")
                    and int(ing["last_fed_lap"]) < target_lap):
                return None
            clock["current_lap"] = target_lap
            clock["running"] = target_lap < int(clock["total_laps"])
            clock["last_tick_at"] = now
            nxt = next_tick_at + REPLAY_SECONDS_PER_LAP
            if nxt < now:
                nxt = now + REPLAY_SECONDS_PER_LAP
            clock["next_tick_at"] = nxt if clock["running"] else None
            _kv_set_tx(conn, CLOCK_KEY, clock)
            return clock


def _publish_tick(clock: dict, restarted: bool = False) -> None:
    payload = {
        "type": "replay_tick",
        "session_key": clock["session_key"],
        "current_lap": clock["current_lap"],
        "total_laps": clock["total_laps"],
        "replay_gen": clock.get("replay_gen", 0),
        "running": bool(clock.get("running")),
    }
    if restarted:
        payload["restarted"] = True
        try:
            sync_redis.delete(ALERT_LIST)       # alerts of the previous run must not appear in the new one
        except redis.RedisError:
            pass
    sync_redis.publish(EVENT_CHANNEL, json.dumps(payload))


async def replay_clock():
    """Advance the replay by one lap every REPLAY_SECONDS_PER_LAP seconds (stopping at total_laps)."""
    while True:
        try:
            if REPLAY_SECONDS_PER_LAP <= 0:
                await asyncio.sleep(5)
                continue
            clock, was_reset = await run_in_threadpool(_clock_sync)
            if was_reset and clock:
                await run_in_threadpool(_publish_tick, clock, True)
                log.info("Replay synchronized to lap %s/%s (gen=%s)",
                         clock["current_lap"], clock["total_laps"], clock.get("replay_gen"))
            if not clock or not clock.get("running"):
                await asyncio.sleep(1.0)
                continue
            next_tick_at = clock.get("next_tick_at")
            if next_tick_at is None:
                wait_s = 0.5
            else:
                wait_s = max(0.1, min(0.5, float(next_tick_at) - time.time()))
            await asyncio.sleep(wait_s)
            ticked = await run_in_threadpool(_clock_tick)
            if ticked:
                await run_in_threadpool(_publish_tick, ticked, False)
                log.info("Replay advanced to lap %s/%s (gen=%s running=%s)",
                         ticked["current_lap"], ticked["total_laps"],
                         ticked.get("replay_gen"), ticked.get("running"))
        except asyncio.CancelledError:
            raise
        except Exception:
            log.exception("Replay clock error")
            await asyncio.sleep(2)


# ------------------------------------------------------------------
# STARTUP / SHUTDOWN
# ------------------------------------------------------------------

@app.on_event("startup")
async def _startup():
    pool.open(wait=True, timeout=30)
    app.state.replay_task = asyncio.create_task(replay_clock())


@app.on_event("shutdown")
async def _shutdown():
    task = getattr(app.state, "replay_task", None)

    if task:
        task.cancel()

        try:
            await task
        except asyncio.CancelledError:
            pass

    pool.close()


# ------------------------------------------------------------------
# SESSION
# ------------------------------------------------------------------

def resolve_session(session_key: int | None) -> int | None:
    if session_key:
        return session_key

    st = _q(
        "SELECT value FROM kv_state WHERE key = 'ingest_state'",
        one=True
    )

    if st and st["value"].get("session_key"):
        return int(st["value"]["session_key"])

    row = _q(
        "SELECT session_key FROM laps ORDER BY updated_at DESC LIMIT 1",
        one=True
    )

    return row["session_key"] if row else None


# ------------------------------------------------------------------
# LEADERBOARD
# ------------------------------------------------------------------

def leaderboard(sk, lap_limit=None):
    if sk is None:
        return []

    return _q("""
        WITH latest AS (
            SELECT DISTINCT ON (driver_number) *
            FROM laps
            WHERE session_key = %(sk)s
              AND (%(lap)s IS NULL OR lap_number <= %(lap)s)
            ORDER BY driver_number, lap_number DESC
        )
        SELECT l.driver_number, d.name_acronym, d.team_name,
               l.lap_number, l.position, l.gap_to_leader_s,
               l.lap_time_s, l.tyre_compound, l.tyre_age,
               l.is_fastest_lap,
               (SELECT COUNT(*)
                FROM pit_stops p
                WHERE p.session_key = l.session_key
                  AND p.driver_number = l.driver_number
                  AND p.lap_number <= l.lap_number)::int AS stops
        FROM latest l
        LEFT JOIN drivers d ON d.driver_number = l.driver_number
        ORDER BY l.lap_number DESC, l.position NULLS LAST,
                 l.driver_number
    """, {"sk": sk, "lap": lap_limit})


# ------------------------------------------------------------------
# PIT STOPS
# ------------------------------------------------------------------

def pit_stops(sk, lap_limit=None):
    if sk is None:
        return []

    return _q("""
        SELECT p.session_key, p.driver_number, d.name_acronym,
               p.lap_number, p.pit_duration_s, p.position_before,
               p.position_after, p.positions_change,
               p.avg_lap_before_s, p.avg_lap_after_s
        FROM pit_stops p
        LEFT JOIN drivers d ON d.driver_number = p.driver_number
        WHERE p.session_key = %(sk)s
          AND (%(lap)s IS NULL OR p.lap_number <= %(lap)s)
        ORDER BY p.lap_number DESC, p.driver_number
    """, {"sk": sk, "lap": lap_limit})


# ------------------------------------------------------------------
# PIT ANALYSIS
# ------------------------------------------------------------------

def pit_analysis(sk, current_lap=None):
    """Analyze pit-stop performance."""

    if sk is None:
        return {
            "by_compound": [],
            "by_driver": [],
            "summary": {"stops": 0}
        }

    by_compound = _q("""
        SELECT COALESCE(n.tyre_compound, 'UNKNOWN') AS new_compound,
               COUNT(*)::int AS stops,
               ROUND(AVG(p.positions_change)::numeric, 2)::float AS avg_positions_change,
               COUNT(*) FILTER (WHERE p.positions_change > 0)::int AS gained,
               COUNT(*) FILTER (WHERE p.positions_change < 0)::int AS lost,
               ROUND(AVG(p.pit_duration_s)::numeric, 1)::float AS avg_pit_duration_s,
               ROUND(AVG(p.avg_lap_after_s - p.avg_lap_before_s)::numeric, 2)::float AS avg_lap_delta_s
        FROM pit_stops p
        LEFT JOIN laps n
          ON n.session_key = p.session_key
         AND n.driver_number = p.driver_number
         AND n.lap_number = p.lap_number + 1
        WHERE p.session_key = %(sk)s
          AND p.positions_change IS NOT NULL
          AND (%(lap)s IS NULL OR p.lap_number + 3 <= %(lap)s)
        GROUP BY 1
        ORDER BY stops DESC, new_compound
    """, {"sk": sk, "lap": current_lap})

    by_driver = _q("""
        SELECT p.driver_number, d.name_acronym,
               COUNT(*)::int AS stops,
               SUM(p.positions_change)::int AS net_positions_change,
               ROUND(AVG(p.pit_duration_s)::numeric, 1)::float AS avg_pit_duration_s
        FROM pit_stops p
        LEFT JOIN drivers d ON d.driver_number = p.driver_number
        WHERE p.session_key = %(sk)s
          AND p.positions_change IS NOT NULL
          AND (%(lap)s IS NULL OR p.lap_number + 3 <= %(lap)s)
        GROUP BY p.driver_number, d.name_acronym
        ORDER BY net_positions_change DESC, p.driver_number
    """, {"sk": sk, "lap": current_lap})

    total = sum(r["stops"] for r in by_compound)

    summary = _q("""
        SELECT COUNT(*)::int AS stops,
               ROUND(AVG(positions_change)::numeric, 2)::float AS avg_positions_change,
               ROUND(AVG(pit_duration_s)::numeric, 1)::float AS avg_pit_duration_s
        FROM pit_stops
        WHERE session_key = %(sk)s
          AND positions_change IS NOT NULL
          AND (%(lap)s IS NULL OR lap_number + 3 <= %(lap)s)
    """, {"sk": sk, "lap": current_lap}, one=True)

    return {
        "by_compound": by_compound,
        "by_driver": by_driver,
        "summary": summary if total else {"stops": 0}
    }


# ------------------------------------------------------------------
# SAFETY CAR
# ------------------------------------------------------------------

def safety_car(sk, lap_limit=None):
    rows = _q("""
        SELECT lap_number,
               percentile_cont(0.5)
               WITHIN GROUP (ORDER BY lap_time_s) AS med
        FROM laps
        WHERE session_key = %(sk)s
          AND NOT is_pit_lap
          AND NOT is_pit_out_lap
          AND (%(lap)s IS NULL OR lap_number <= %(lap)s)
        GROUP BY lap_number
        ORDER BY lap_number
    """, {"sk": sk, "lap": lap_limit})

    meds = [r["med"] for r in rows]

    if len(meds) < 5:
        return {
            "active": False,
            "label": "Safety car: not active"
        }

    active = meds[-1] > SC_RATIO * median(meds[:-1])

    return {
        "active": active,
        "label": (
            "Safety car: active (estimated)"
            if active
            else "Safety car: not active"
        )
    }


# ------------------------------------------------------------------
# STATE
# ------------------------------------------------------------------

def derive_alerts(sk, current_lap):
    """Alerts built from the database (not from a one-time event), so they are right after every restart:
    every pit stop up to the current lap, and the fastest lap so far. Newest first."""
    pits = _q("""
        SELECT p.lap_number, COALESCE(d.name_acronym, '#' || p.driver_number) AS who
        FROM pit_stops p
        LEFT JOIN drivers d ON d.driver_number = p.driver_number
        WHERE p.session_key = %s AND p.lap_number <= %s
        ORDER BY p.lap_number DESC, p.driver_number
        LIMIT 40
    """, (sk, current_lap))
    alerts = [{"kind": "pit_stop", "session_key": sk, "lap": r["lap_number"],
               "text": f"Pit stop: {r['who']} (lap {r['lap_number']})"} for r in pits]
    fast = _q("""
        SELECT l.lap_number, l.lap_time_s, COALESCE(d.name_acronym, '#' || l.driver_number) AS who
        FROM laps l
        LEFT JOIN drivers d ON d.driver_number = l.driver_number
        WHERE l.session_key = %s AND l.lap_number <= %s
        ORDER BY l.lap_time_s, l.lap_number
        LIMIT 1
    """, (sk, current_lap), True)
    if fast:
        m, sec = divmod(float(fast["lap_time_s"]), 60)
        alerts.append({"kind": "fastest_lap", "session_key": sk, "lap": fast["lap_number"],
                       "text": f"Fastest lap: {fast['who']} {int(m)}:{sec:04.1f} (lap {fast['lap_number']})"})
    alerts.sort(key=lambda a: (-a["lap"], a["kind"]))
    return alerts


def state(sk):
    ks = _q(
        "SELECT value FROM kv_state WHERE key = 'ingest_state'",
        one=True
    )

    ing = ks["value"] if ks else {}

    cur = _q(
        "SELECT MAX(lap_number) AS n FROM laps WHERE session_key = %(sk)s",
        {"sk": sk},
        one=True
    ) if sk else None

    db_lap = cur["n"] if cur else None

    total = (
        ing.get("total_laps")
        if ing.get("session_key") == sk
        else None
    ) or db_lap

    clock = _clock_get() if REPLAY_SECONDS_PER_LAP > 0 else None

    if clock and clock.get("session_key") == sk:
        current_lap = min(int(clock["current_lap"]), db_lap or 0)   # never show laps that are not stored yet
    else:
        current_lap = db_lap

    alerts = derive_alerts(sk, current_lap) if (sk and current_lap) else []

    return {
        "session_key": sk,
        "current_lap": current_lap,
        "total_laps": total,
        "mode": ing.get("mode"),
        "source": ing.get("source"),
        "running": bool(clock.get("running")) if (clock and clock.get("session_key") == sk) else False,
        "finished": bool(ing.get("finished")) if ing.get("session_key") == sk else False,
        "replay_gen": int(ing.get("replay_gen", 0)) if ing.get("session_key") == sk else 0,
        "ingestor_next_lap": ing.get("next_lap") if ing.get("session_key") == sk else None,
        "last_fed_lap": ing.get("last_fed_lap") if ing.get("session_key") == sk else None,
        "safety_car": safety_car(sk, current_lap) if sk else {
            "active": False,
            "label": "No data"
        },
        "alerts": alerts
    }


# ------------------------------------------------------------------
# SNAPSHOT
# ------------------------------------------------------------------

def snapshot():
    sk = resolve_session(None)
    st = state(sk)

    return {
        "type": "snapshot",
        "state": st,
        "leaderboard": leaderboard(sk, st["current_lap"]),
        "pit_stops": pit_stops(sk, st["current_lap"])
    }


# ------------------------------------------------------------------
# REST API
# ------------------------------------------------------------------

@app.get("/health")
def health():
    try:
        _q("SELECT 1", one=True)
    except Exception as exc:
        raise HTTPException(503, f"db unavailable: {exc}")

    return {"status": "ok"}


@app.get("/api/leaderboard")
def api_leaderboard(session_key: int | None = None):
    sk = resolve_session(session_key)
    st = state(sk)

    return leaderboard(sk, st["current_lap"])


@app.get("/api/laps")
def api_laps(
    driver: str | None = Query(
        None,
        description="driver number(s) or acronym(s), comma separated"
    ),
    session_key: int | None = None,
    last: int = Query(20, ge=1, le=500)
):
    sk = resolve_session(session_key)

    if sk is None:
        return []

    drivers = [
        x.strip()
        for x in driver.split(",")
        if x.strip()
    ] if driver else []

    nums = [int(x) for x in drivers if x.isdigit()]
    codes = [x.upper() for x in drivers if not x.isdigit()]

    st = state(sk)

    where = """
        l.session_key = %(sk)s
        AND l.lap_number <= %(current_lap)s
    """

    params = {
        "sk": sk,
        "last": last,
        "current_lap": st["current_lap"] or 0
    }

    if drivers:
        where += """
            AND (
                l.driver_number = ANY(%(nums)s)
                OR d.name_acronym = ANY(%(codes)s)
            )
        """

        params.update(nums=nums, codes=codes)

    return _q(f"""
        SELECT l.driver_number, d.name_acronym,
               l.lap_number, l.lap_time_s,
               l.sector1_s, l.sector2_s, l.sector3_s,
               l.position, l.gap_to_leader_s,
               l.delta_to_best_s, l.tyre_compound,
               l.tyre_age, l.is_pit_lap,
               l.is_pit_out_lap, l.is_fastest_lap
        FROM laps l
        LEFT JOIN drivers d
          ON d.driver_number = l.driver_number
        WHERE {where}
          AND l.lap_number > GREATEST(
              0,
              %(current_lap)s - %(last)s
          )
        ORDER BY l.driver_number, l.lap_number
    """, params)


@app.get("/api/pit-stops")
def api_pit_stops(session_key: int | None = None):
    sk = resolve_session(session_key)
    st = state(sk)

    return pit_stops(sk, st["current_lap"])


@app.get("/api/pit-analysis")
def api_pit_analysis(session_key: int | None = None):
    sk = resolve_session(session_key)
    return pit_analysis(sk, state(sk)["current_lap"] if sk else None)


@app.get("/api/rejected")
def api_rejected(
    reason: str | None = None,
    limit: int = Query(50, ge=1, le=500)
):
    """Data-quality view."""

    where, params = (
        ("WHERE reason = %(reason)s", {"reason": reason})
        if reason
        else ("", {})
    )

    summary = _q(
        f"""
        SELECT kind, reason, COUNT(*)::int AS sampled_rows
        FROM rejected_rows
        {where}
        GROUP BY kind, reason
        ORDER BY sampled_rows DESC
        """,
        params
    )

    latest = _q(
        f"""
        SELECT batch_id, kind, reason, raw_row, rejected_at
        FROM rejected_rows
        {where}
        ORDER BY id DESC
        LIMIT %(limit)s
        """,
        {**params, "limit": limit}
    )

    return {
        "note": "rows are a sample (max 20 per batch); exact totals are in Prometheus rows_rejected",
        "summary": summary,
        "latest": latest
    }


@app.get("/api/race-results")
def api_race_results(
    season: int | None = None,
    round: int | None = None
):
    if season is None or round is None:
        row = _q(
            """
            SELECT season, round
            FROM race_results
            ORDER BY season DESC, round DESC
            LIMIT 1
            """,
            one=True
        )

        if not row:
            return []

        season, round = row["season"], row["round"]

    return _q("""
        SELECT r.season, r.round, r.position,
               r.driver_number,
               COALESCE(r.driver_code, d.name_acronym) AS driver,
               d.team_name, r.points, r.status, r.laps
        FROM race_results r
        LEFT JOIN drivers d
          ON d.driver_number = r.driver_number
        WHERE r.season = %s AND r.round = %s
        ORDER BY r.position
    """, (season, round))


@app.post("/api/replay/restart")
def api_replay_restart():
    """Atomically restart BOTH the ingestor replay progress and the API replay clock from lap 1
    without deleting any PostgreSQL data or restarting containers."""
    now = time.time()
    now_iso = datetime.now(timezone.utc).isoformat()
    with pool.connection() as conn:
        with conn.transaction():
            conn.execute("SELECT pg_advisory_xact_lock(%s)", (REPLAY_LOCK_ID,))
            row = conn.execute("SELECT value FROM kv_state WHERE key = 'ingest_state' FOR UPDATE").fetchone()
            ing = dict(row["value"]) if row and isinstance(row["value"], dict) else {}
            if not ing.get("session_key") or not ing.get("total_laps"):
                raise HTTPException(409, "replay is not ready yet (the ingestor has not loaded the race)")
            new_gen = int(ing.get("replay_gen", 0)) + 1
            ing.update(
                mode="replay",
                session_key=int(ing["session_key"]),
                next_lap=1,
                last_fed_lap=0,
                finished=False,
                replay_gen=new_gen,
                restarted_at=now_iso,
            )
            _kv_set_tx(conn, "ingest_state", ing)
            clock = _clock_new(ing, now=now)
            _kv_set_tx(conn, CLOCK_KEY, clock)
    _publish_tick(clock, restarted=True)
    log.info("Replay restarted: session_key=%s total_laps=%s gen=%s",
             clock["session_key"], clock["total_laps"], new_gen)
    return {
        **clock,
        "ingestor_next_lap": 1,
        "ingestor_finished": False,
    }


@app.get("/api/state")
def api_state(session_key: int | None = None):
    return state(resolve_session(session_key))


# ------------------------------------------------------------------
# WEBSOCKET
# ------------------------------------------------------------------

@app.websocket("/ws")
async def ws_endpoint(ws: WebSocket):
    await ws.accept()

    r = aredis.Redis.from_url(
        REDIS_URL,
        decode_responses=True
    )

    pubsub = r.pubsub()

    try:
        await pubsub.subscribe(EVENT_CHANNEL)

        await ws.send_json(
            await run_in_threadpool(snapshot)
        )

        while True:
            msg = await pubsub.get_message(
                ignore_subscribe_messages=True,
                timeout=15.0
            )

            if msg is None:
                await ws.send_json({"type": "ping"})
                continue

            ev = json.loads(msg["data"])

            await ws.send_json({
                "type": "event",
                "event": ev.pop("type", None),
                **ev
            })

    except (WebSocketDisconnect, RuntimeError):
        pass

    except Exception:
        log.exception("websocket error")

    finally:
        try:
            await pubsub.unsubscribe(EVENT_CHANNEL)
            await pubsub.close()
            await r.close()
        except Exception:
            pass