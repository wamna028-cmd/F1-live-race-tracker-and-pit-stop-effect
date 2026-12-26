"""Integration tests: need Postgres + RabbitMQ. Run with: docker compose --profile test run --rm tests
Skipped automatically when TEST_PG_ADMIN_DSN / TEST_AMQP_URL are not set."""
import json
import os
import pathlib
import threading
import time
import uuid

import pytest

ADMIN_DSN = os.getenv("TEST_PG_ADMIN_DSN")
AMQP_URL = os.getenv("TEST_AMQP_URL")
ROOT = pathlib.Path(__file__).resolve().parents[1]
needs_pg = pytest.mark.skipif(not ADMIN_DSN, reason="TEST_PG_ADMIN_DSN not set")
needs_all = pytest.mark.skipif(not (ADMIN_DSN and AMQP_URL), reason="TEST_PG_ADMIN_DSN / TEST_AMQP_URL not set")


@pytest.fixture()
def db_dsn():
    import psycopg
    name = "pitwall_test_" + uuid.uuid4().hex[:8]
    admin = psycopg.connect(ADMIN_DSN, autocommit=True)
    admin.execute(f"CREATE DATABASE {name}")
    dsn = ADMIN_DSN.rsplit("/", 1)[0] + "/" + name
    with psycopg.connect(dsn, autocommit=True) as c:
        c.execute((ROOT / "db" / "init.sql").read_text())
    yield dsn
    admin.execute(f"DROP DATABASE {name} WITH (FORCE)")
    admin.close()


def _conn(dsn):
    import psycopg
    from psycopg.rows import dict_row
    return psycopg.connect(dsn, autocommit=True, row_factory=dict_row)


def _snapshot(conn):
    out = {}
    for t, order in (("laps", "driver_number, lap_number"), ("pit_stops", "driver_number, lap_number"),
                     ("stints", "driver_number, stint_number"), ("drivers", "driver_number"), ("positions", "driver_number, date")):
        rows = conn.execute(f"SELECT * FROM {t} ORDER BY {order}").fetchall()
        for r in rows:
            r.pop("updated_at", None)
        out[t] = rows
    return out


def _write(tmp_path, name, payload):
    p = tmp_path / name
    p.write_bytes(payload if isinstance(payload, bytes) else json.dumps(payload).encode())
    return str(p)


@needs_pg
def test_processing_the_same_batch_twice_is_idempotent(db_dsn, tmp_path):
    from conftest import offline
    from app import processor
    race = offline.OfflineRace(session_key=9161)
    conn = _conn(db_dsn)
    batches = [("drivers", race.drivers_json()), ("stints", race.stints_json())]
    for d in race.driver_numbers()[:3]:
        batches.append(("laps", race.laps_json(d, 1, 57)))
    batches.append(("positions", race.positions_json(None, None, drivers=set(race.driver_numbers()[:3]))))
    batches.append(("pit", race.pit_json(1, None)))
    msgs = []
    for i, (kind, raw) in enumerate(batches):
        bid = f"b{i}"
        conn.execute("INSERT INTO batches (batch_id, source, kind, file_path) VALUES (%s,'test',%s,'x')", (bid, kind))
        msgs.append({"batch_id": bid, "kind": kind, "file_path": _write(tmp_path, f"{bid}.json", raw),
                     "metadata": {"session_key": 9161}})
    for m in msgs:
        processor.process_batch(conn, m)
    first = _snapshot(conn)
    assert len(first["laps"]) == 3 * 57 and first["pit_stops"] and first["positions"]
    for m in msgs + msgs[::-1]:               # again, and again in reverse order
        processor.process_batch(conn, m)
    assert _snapshot(conn) == first
    assert {r["status"] for r in conn.execute("SELECT status FROM batches").fetchall()} == {"done"}
    assert any(p["positions_change"] is not None for p in first["pit_stops"])


@needs_pg
def test_csv_batch_cleaning_in_db(db_dsn):
    from app import processor
    conn = _conn(db_dsn)
    path = str(ROOT / "data" / "sample" / "sample_laps.csv")
    conn.execute("INSERT INTO batches (batch_id, source, kind, file_path) VALUES ('csv1','csv_inbox','laps','x')")
    res = processor.process_batch(conn, {"batch_id": "csv1", "kind": "laps", "file_path": path,
                                         "metadata": {"format": "csv"}})
    assert res.rows_written["laps"] == 25 and sum(res.rejected.values()) == 7
    assert conn.execute("SELECT lap_time_s FROM laps WHERE driver_number=1 AND lap_number=1").fetchone()["lap_time_s"] == 92.4
    assert conn.execute("SELECT COUNT(*) AS n FROM laps").fetchone()["n"] == 25
    # 5 row-level rejections keep a raw sample (the 2 duplicates are only counted); re-processing must not double them
    assert conn.execute("SELECT COUNT(*) AS n FROM rejected_rows WHERE batch_id='csv1'").fetchone()["n"] == 5
    processor.process_batch(conn, {"batch_id": "csv1", "kind": "laps", "file_path": path, "metadata": {"format": "csv"}})
    assert conn.execute("SELECT COUNT(*) AS n FROM rejected_rows WHERE batch_id='csv1'").fetchone()["n"] == 5


@needs_pg
def test_failed_transaction_leaves_no_partial_rows(db_dsn, tmp_path):
    from app import processor
    conn = _conn(db_dsn)
    bad = [{"session_key": 1, "driver_number": 1, "lap_number": 1, "lap_duration": 90.0},
           {"session_key": 1, "driver_number": 1, "lap_number": 2, "lap_duration": 90.0}]
    path = _write(tmp_path, "x.json", bad)
    conn.execute("INSERT INTO batches (batch_id, source, kind, file_path) VALUES ('t1','t','nonsense','x')")
    with pytest.raises(KeyError):
        processor.process_batch(conn, {"batch_id": "t1", "kind": "nonsense", "file_path": path})
    assert conn.execute("SELECT COUNT(*) AS n FROM laps").fetchone()["n"] == 0


@needs_all
def test_poison_batch_is_dead_lettered_after_three_failures(db_dsn, tmp_path, monkeypatch):
    import pika
    from app import config, consumer, mq
    suffix = uuid.uuid4().hex[:6]
    monkeypatch.setattr(mq, "QUEUE", f"test.raw.{suffix}")      # isolated from the real workers
    monkeypatch.setattr(mq, "DEAD_QUEUE", f"test.dead.{suffix}")
    monkeypatch.setattr(mq, "DLX", f"test.dlx.{suffix}")
    monkeypatch.setattr(config, "PG_DSN", db_dsn)
    monkeypatch.setattr(config, "REDIS_URL", os.getenv("REDIS_URL", "redis://redis:6379/0"))
    amqp = pika.BlockingConnection(pika.URLParameters(AMQP_URL))
    ch = amqp.channel()
    mq.declare_topology(ch)
    conn = _conn(db_dsn)
    poison = _write(tmp_path, "poison.json", b"{this is not json [")
    conn.execute("INSERT INTO batches (batch_id, source, kind, file_path) VALUES ('poison1','test','laps',%s)", (poison,))
    good = _write(tmp_path, "good.json", [{"session_key": 5, "driver_number": 1, "lap_number": 1, "lap_duration": 90.5}])
    conn.execute("INSERT INTO batches (batch_id, source, kind, file_path) VALUES ('good1','test','laps',%s)", (good,))
    for bid, path in (("poison1", poison), ("good1", good)):
        ch.basic_publish("", mq.QUEUE, json.dumps({"batch_id": bid, "kind": "laps", "file_path": path,
                                                    "metadata": {"session_key": 5}}).encode(),
                         pika.BasicProperties(delivery_mode=2))
    w = consumer.Worker(max_retries=3, retry_delay_s=0.05, artificial_delay_ms=0)
    t = threading.Thread(target=w.run, daemon=True)
    t.start()
    try:
        deadline = time.time() + 40
        while time.time() < deadline:
            if conn.execute("SELECT 1 FROM dead_letter_batches WHERE batch_id='poison1'").fetchone() and \
               conn.execute("SELECT 1 FROM laps WHERE session_key=5").fetchone():
                break
            time.sleep(0.3)
    finally:
        w.request_stop()
        t.join(timeout=15)
    dl = conn.execute("SELECT * FROM dead_letter_batches WHERE batch_id='poison1'").fetchall()
    assert len(dl) == 1 and dl[0]["retry_count"] == 3 and dl[0]["error_message"]
    assert conn.execute("SELECT status FROM batches WHERE batch_id='poison1'").fetchone()["status"] == "failed"
    assert conn.execute("SELECT status FROM batches WHERE batch_id='good1'").fetchone()["status"] == "done"
    assert ch.queue_declare(queue=mq.DEAD_QUEUE, passive=True).method.message_count == 1
    assert ch.queue_declare(queue=mq.QUEUE, passive=True).method.message_count == 0
    ch.queue_delete(mq.QUEUE); ch.queue_delete(mq.DEAD_QUEUE); ch.exchange_delete(mq.DLX)
    amqp.close()
