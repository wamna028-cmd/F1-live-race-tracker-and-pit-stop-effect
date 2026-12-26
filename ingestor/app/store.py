"""Staging files, `batches` rows, RabbitMQ publishing and small kv state."""
from __future__ import annotations

import json
import logging
import os
import time
import uuid
from datetime import datetime, timezone

import pika
import psycopg
from psycopg.rows import dict_row
from psycopg.types.json import Json

from . import config, mq

log = logging.getLogger("pitwall.store")

# Dedicated advisory lock shared with the API so replay restarts and ingestor ticks never race.
REPLAY_LOCK_ID = 987654321


def connect_db() -> psycopg.Connection:
    return psycopg.connect(config.PG_DSN, autocommit=True, row_factory=dict_row, connect_timeout=10)


def connect_mq():
    params = pika.ConnectionParameters(config.RABBIT_HOST, config.RABBIT_PORT, heartbeat=60,
                                       credentials=pika.PlainCredentials(config.RABBIT_USER, config.RABBIT_PASS))
    conn = pika.BlockingConnection(params)
    ch = conn.channel()
    ch.confirm_delivery()
    mq.declare_topology(ch)
    return conn, ch


def kv_get(conn, key, default=None):
    row = conn.execute("SELECT value FROM kv_state WHERE key = %s", (key,)).fetchone()
    return row["value"] if row else default


def kv_set(conn, key, value):
    conn.execute("""INSERT INTO kv_state (key, value) VALUES (%s, %s)
                    ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value, updated_at = now()""", (key, Json(value)))


def get_replay_control(conn) -> dict:
    """Lightweight read of replay progress & generation counter for the scheduler loop."""
    row = conn.execute(
        """SELECT COALESCE((value->>'replay_gen')::int, 0) AS replay_gen,
                  (value->>'next_lap')::int AS next_lap,
                  (value->>'last_fed_lap')::int AS last_fed_lap,
                  (value->>'total_laps')::int AS total_laps,
                  COALESCE((value->>'finished')::boolean, false) AS finished,
                  value->>'session_key' AS session_key,
                  COALESCE((value->>'static_done')::boolean, false) AS static_done
           FROM kv_state WHERE key = 'ingest_state'"""
    ).fetchone()
    if not row:
        return {"replay_gen": 0, "next_lap": None, "last_fed_lap": None, "total_laps": None,
                "finished": False, "session_key": None, "static_done": False}
    return row


def reset_replay_state(conn, session_key: int) -> dict:
    """Atomically reset replay progress to Lap 1 and bump replay_gen without deleting any race data.
    Also resets replay_clock so the API starts at Lap 1 in lockstep with the ingestor."""
    now_ts = time.time()
    now_iso = datetime.now(timezone.utc).isoformat()
    with conn.transaction():
        conn.execute("SELECT pg_advisory_xact_lock(%s)", (REPLAY_LOCK_ID,))
        row = conn.execute("SELECT value FROM kv_state WHERE key = 'ingest_state' FOR UPDATE").fetchone()
        state = dict(row["value"]) if row and isinstance(row["value"], dict) else {}
        new_gen = int(state.get("replay_gen", 0)) + 1
        same_session = (state.get("mode") == "replay"
                        and str(state.get("session_key")) == str(session_key))
        if same_session and state.get("static_done") and state.get("total_laps"):
            state.update(
                mode="replay",
                session_key=int(session_key),
                next_lap=1,
                last_fed_lap=0,
                finished=False,
                replay_gen=new_gen,
                restarted_at=now_iso,
            )
            total_laps = int(state["total_laps"])
            clock = {
                "session_key": int(session_key),
                "total_laps": total_laps,
                "current_lap": 1,
                "running": total_laps > 1,
                "replay_gen": new_gen,
                "last_tick_at": now_ts,
                "next_tick_at": None,
            }
            kv_set(conn, "replay_clock", clock)
        else:
            preserved_source = state.get("source") if same_session else None
            state = {
                "mode": "replay",
                "session_key": int(session_key),
                "next_lap": 1,
                "last_fed_lap": 0,
                "finished": False,
                "static_done": False,
                "results_done": False,
                "replay_gen": new_gen,
                "restarted_at": now_iso,
            }
            if preserved_source:
                state["source"] = preserved_source
        kv_set(conn, "ingest_state", state)
    return state


def update_ingest_state_if_gen(conn, expected_gen: int, updates: dict) -> tuple[bool, dict]:
    """Commit ingest_state updates only if replay_gen has not been bumped by a restart mid-tick."""
    with conn.transaction():
        conn.execute("SELECT pg_advisory_xact_lock(%s)", (REPLAY_LOCK_ID,))
        row = conn.execute("SELECT value FROM kv_state WHERE key = 'ingest_state' FOR UPDATE").fetchone()
        cur = dict(row["value"]) if row and isinstance(row["value"], dict) else {}
        cur_gen = int(cur.get("replay_gen", 0))
        if cur_gen != expected_gen:
            return False, cur
        cur.update(updates)
        kv_set(conn, "ingest_state", cur)
        return True, cur


def save_raw(source: str, raw: bytes, ext: str = "json", batch_id: str | None = None) -> tuple[str, str]:
    """Write the payload byte-for-byte to <staging>/<source>/<timestamp>_<id>.<ext> (atomic rename)."""
    batch_id = batch_id or uuid.uuid4().hex
    ts = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
    folder = os.path.join(config.STAGING_DIR, source)
    os.makedirs(folder, exist_ok=True)
    path = os.path.join(folder, f"{ts}_{batch_id[:12]}.{ext}")
    with open(path + ".tmp", "wb") as fh:
        fh.write(raw)
    os.replace(path + ".tmp", path)
    return batch_id, path


def create_and_publish(conn, channel, *, source: str, kind: str, path: str, batch_id: str, metadata: dict) -> None:
    """Insert batch row (pending) then publish ONE persistent message on the durable queue."""
    conn.execute("INSERT INTO batches (batch_id, source, kind, file_path, metadata) VALUES (%s,%s,%s,%s,%s)",
                 (batch_id, source, kind, path, Json(metadata)))
    body = json.dumps({"batch_id": batch_id, "source": source, "kind": kind, "file_path": path, "metadata": metadata})
    channel.basic_publish("", mq.QUEUE, body.encode(), pika.BasicProperties(
        delivery_mode=2, content_type="application/json", message_id=batch_id), mandatory=True)