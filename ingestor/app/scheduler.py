"""Tiny cron-style scheduler: runs `python -m app.run` (a run-once job) on INGEST_CRON/INGEST_INTERVAL_S;
watches kv_state.ingest_state.replay_gen so POST /api/replay/restart triggers an immediate Lap 1 run;
writes a heartbeat for the healthcheck."""
import glob
import logging
import os
import signal
import subprocess
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

from croniter import croniter

from . import config, store

HEARTBEAT = Path("/tmp/scheduler.heartbeat")
FINISHED_HEARTBEAT_S = 60.0
stop = False


def _sig(*_):
    global stop
    stop = True


def _has_inbox_csv() -> bool:
    return bool(glob.glob(os.path.join(config.INBOX_DIR, "*.csv")))


def _connect_control_db():
    try:
        return store.connect_db()
    except Exception as exc:  # noqa: BLE001
        logging.warning("control DB connect failed: %s", exc)
        return None


def _reset_replay_on_start() -> int | None:
    if not (config.REPLAY_MODE and config.REPLAY_RESET_ON_START):
        return None
    for attempt in range(1, 16):
        conn = None
        try:
            conn = store.connect_db()
            state = store.reset_replay_state(conn, config.REPLAY_SESSION_KEY)
            gen = int(state.get("replay_gen", 0))
            logging.info(
                "reset replay state on start: session_key=%s next_lap=%s gen=%d (existing race data preserved)",
                config.REPLAY_SESSION_KEY, state.get("next_lap"), gen,
            )
            return gen
        except Exception as exc:  # noqa: BLE001
            logging.warning("replay reset on start waiting for DB (%d/15): %s", attempt, exc)
            time.sleep(1.0)
        finally:
            if conn:
                conn.close()
    return None


def _read_control(conn):
    if conn is None or conn.closed or conn.broken:
        conn = _connect_control_db()
    if conn is None:
        return None, None
    try:
        return conn, store.get_replay_control(conn)
    except Exception as exc:  # noqa: BLE001
        logging.warning("could not read replay control state: %s", exc)
        try:
            conn.close()
        except Exception:  # noqa: BLE001
            pass
        return None, None


def run_job():
    logging.info("starting ingestor run")
    rc = subprocess.run([sys.executable, "-m", "app.run"]).returncode
    logging.info("ingestor run exited rc=%s", rc)


def main():
    logging.basicConfig(level=logging.INFO, stream=sys.stdout, format="%(asctime)s %(levelname)s scheduler %(message)s")
    signal.signal(signal.SIGTERM, _sig)
    signal.signal(signal.SIGINT, _sig)
    expr = os.getenv("INGEST_CRON", "*/5 * * * *")
    interval = float(os.getenv("INGEST_INTERVAL_S", "0") or 0)    # > 0 overrides the cron expression
    if interval <= 0 and not croniter.is_valid(expr):
        raise SystemExit(f"invalid INGEST_CRON: {expr!r}")
    logging.info("schedule: every %.0f s" % interval if interval > 0 else "schedule: %s (UTC)" % expr)

    def next_time(started=None):
        now = datetime.now(timezone.utc)
        if interval > 0:            # counted from the START of the last run, so the pace stays steady
            return max(now, (started or now) + timedelta(seconds=interval))
        return croniter(expr, now).get_next(datetime)

    last_seen_gen = _reset_replay_on_start()
    ctrl_conn = None
    last_check = 0.0
    last_finished_heartbeat = time.time()

    if os.getenv("INGEST_RUN_ON_START", "true").lower() == "true":
        started = datetime.now(timezone.utc)
        run_job()
        last_finished_heartbeat = time.time()
        if config.REPLAY_MODE:
            ctrl_conn, ctrl = _read_control(ctrl_conn)
            if ctrl is not None:
                last_seen_gen = int(ctrl["replay_gen"])
    else:
        started = datetime.now(timezone.utc)
        if config.REPLAY_MODE and last_seen_gen is None:
            ctrl_conn, ctrl = _read_control(ctrl_conn)
            if ctrl is not None:
                last_seen_gen = int(ctrl["replay_gen"])

    nxt = next_time(started)
    ctrl = None
    while not stop:
        HEARTBEAT.touch()
        now = datetime.now(timezone.utc)
        now_m = time.time()
        force_restart_run = False

        if config.REPLAY_MODE and (now_m - last_check >= 0.5):
            last_check = now_m
            ctrl_conn, ctrl = _read_control(ctrl_conn)
            if ctrl is not None:
                cur_gen = int(ctrl["replay_gen"])
                if last_seen_gen is None:
                    last_seen_gen = cur_gen
                elif cur_gen != last_seen_gen:
                    logging.info("detected replay restart (gen %s -> %s); running immediately from lap 1",
                                 last_seen_gen, cur_gen)
                    last_seen_gen = cur_gen
                    force_restart_run = True

        finished = bool(config.REPLAY_MODE and ctrl and ctrl.get("finished")
                        and str(ctrl.get("session_key")) == str(config.REPLAY_SESSION_KEY))
        due = force_restart_run or (now >= nxt)
        if due:
            if finished and not force_restart_run:
                if _has_inbox_csv() or (now_m - last_finished_heartbeat >= FINISHED_HEARTBEAT_S):
                    started = datetime.now(timezone.utc)
                    run_job()
                    last_finished_heartbeat = time.time()
                    nxt = next_time(started)
                else:
                    nxt = next_time(now)
            else:
                started = datetime.now(timezone.utc)
                run_job()
                last_finished_heartbeat = time.time()
                if config.REPLAY_MODE:
                    ctrl_conn, ctrl = _read_control(ctrl_conn)
                    if ctrl is not None and not (int(ctrl.get("last_fed_lap") or 0) == 0 and int(ctrl.get("next_lap") or 0) == 1):
                        last_seen_gen = int(ctrl["replay_gen"])
                nxt = next_time(started)   # skip missed ticks
                logging.info("next run at %s", nxt.isoformat())
        time.sleep(0.2)

    if ctrl_conn and not ctrl_conn.closed:
        ctrl_conn.close()


if __name__ == "__main__":
    main()
