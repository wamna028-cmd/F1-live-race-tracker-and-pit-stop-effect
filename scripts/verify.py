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
