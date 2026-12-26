"""Publish a burst of N one-lap batches from the (synthetic) race to batches.raw.

Run inside the ingestor image so it has pika/psycopg and the app modules:
    docker compose run --rm --no-deps ingestor python /scripts/burst.py --count 200 --session-key 9900
"""
import argparse
import json
import sys
import time

sys.path.insert(0, "/app")
from app import store                      # noqa: E402
from app.offline import OfflineRace        # noqa: E402


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--count", type=int, default=200, help="number of lap batches (one driver-lap each)")
    ap.add_argument("--session-key", type=int, default=9900, help="use a dedicated key so the live replay is untouched")
    ap.add_argument("--poison", action="store_true", help="also publish one corrupt batch (-> dead-letter queue)")
    a = ap.parse_args()

    race = OfflineRace(session_key=a.session_key)
    # driver-major so even a small burst contains complete stints, pit stops and their 3-lap effect windows
    tasks = [(d, lap) for d in race.driver_numbers() for lap in range(1, race.total_laps + 1)][: a.count]
    conn = store.connect_db()
    mqc, ch = store.connect_mq()
    t0 = time.time()

    def pub(kind, raw, meta, ext="json"):
        batch_id, path = store.save_raw("burst", raw, ext)
        store.create_and_publish(conn, ch, source="burst", kind=kind, path=path, batch_id=batch_id, metadata=meta)
        return batch_id

    meta = {"session_key": a.session_key}
    pub("drivers", race.drivers_json(), meta)
    pub("stints", race.stints_json(), meta)
    for d, lap in tasks:
        pub("laps", race.laps_json(d, lap, lap), {**meta, "driver_number": d, "lap_from": lap, "lap_to": lap})
    pub("positions", race.positions_json(None, None, drivers={d for d, _ in tasks}), meta)
    pub("pit", json.dumps([p for p in json.loads(race.pit_json(1, None))
                           if (p["driver_number"], p["lap_number"]) in set(tasks)]).encode(), meta)
    poison = None
    if a.poison:
        batch_id, path = store.save_raw("burst", b'{"this is": not valid json [', "json")
        store.create_and_publish(conn, ch, source="burst", kind="laps", path=path, batch_id=batch_id, metadata=meta)
        poison = batch_id
    print(f"published {len(tasks)} lap batches (+drivers, stints, pit{', +1 poison' if poison else ''}) "
          f"for session_key={a.session_key} in {time.time() - t0:.2f}s")
    print(f"EXPECT_LAPS={len(tasks)}")
    if poison:
        print(f"POISON_BATCH_ID={poison}")
    mqc.close()
    conn.close()


if __name__ == "__main__":
    main()
