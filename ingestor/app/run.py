"""One ingestion run (invoked by the scheduler, exits afterwards). Pushes metrics to the Pushgateway."""
from __future__ import annotations

import glob
import json
from datetime import datetime, timedelta, timezone
import logging
import os
import shutil
import sys
import time

from prometheus_client import CollectorRegistry, Counter, Gauge, push_to_gateway

from . import config, store
from .http import FetchError
from .sources import CachedSource, LiveSource, OfflineSource

log = logging.getLogger("pitwall.ingestor")


class Ingestor:
    def __init__(self, conn, channel):
        self.conn, self.ch = conn, channel
        self.published = 0
        self.errors = 0
        self.source = None

    # ------------------------------------------------------------ publishing helper
    def publish(self, kind: str, source: str, raw: bytes, meta: dict, ext: str = "json") -> None:
        batch_id, path = store.save_raw(source, raw, ext)
        store.create_and_publish(self.conn, self.ch, source=source, kind=kind, path=path, batch_id=batch_id, metadata=meta)
        self.published += 1
        log.info("published batch_id=%s kind=%s source=%s meta=%s", batch_id, kind, source, meta)

    @staticmethod
    def lap_window(rows: list[dict]):
        """(first lap start, last lap end + margin) covered by raw lap rows, as aware datetimes."""
        starts, ends = [], []
        for r in rows:
            if r.get("date_start"):
                s = datetime.fromisoformat(str(r["date_start"]).replace("Z", "+00:00"))
                s = s if s.tzinfo else s.replace(tzinfo=timezone.utc)
                starts.append(s)
                ends.append(s + timedelta(seconds=r.get("lap_duration") or 150))
        return (min(starts), max(ends) + timedelta(seconds=5)) if starts else (None, None)

    def _safe(self, fn, what):
        try:
            return fn()
        except FetchError as exc:
            self.errors += 1
            log.error("%s failed: %s", what, exc)
            return None

    # ------------------------------------------------------------ source selection (sticky once chosen)
    def pick_source(self, state: dict):
        sk = config.REPLAY_SESSION_KEY
        if state.get("source") == "offline" or config.FORCE_OFFLINE:
            state["source"] = "offline"
            return OfflineSource(sk)
        live = LiveSource()
        if state.get("source") == "openf1":
            return live
        try:
            live.drivers(sk)
            state["source"] = "openf1"
            return live
        except FetchError as exc:
            if not config.OFFLINE_FALLBACK:
                raise
            log.warning("OpenF1 unreachable (%s) -> using bundled synthetic race (OFFLINE_FALLBACK=true)", exc)
            state["source"] = "offline"
            return OfflineSource(sk)

    # ------------------------------------------------------------ replay mode
    def replay_tick(self):
        state = store.kv_get(self.conn, "ingest_state", {}) or {}
        sk = config.REPLAY_SESSION_KEY
        start_gen = int(state.get("replay_gen", 0))
        if state.get("mode") != "replay" or str(state.get("session_key")) != str(sk):
            new_gen = start_gen + 1
            log.info("replay session changed (%s -> %s); resetting to lap 1 (gen=%d)",
                     state.get("session_key"), sk, new_gen)
            state = {
                "mode": "replay",
                "session_key": sk,
                "next_lap": 1,
                "last_fed_lap": 0,
                "finished": False,
                "static_done": False,
                "results_done": False,
                "replay_gen": new_gen,
            }
            applied, cur = store.update_ingest_state_if_gen(self.conn, start_gen, state)
            if not applied:
                log.info("replay state changed concurrently (gen %d -> %s); skipping tick",
                         start_gen, cur.get("replay_gen"))
                return
            state = cur
            start_gen = new_gen

        src = self.source = self.pick_source(state)
        if config.REPLAY_CACHE and isinstance(src, LiveSource):
            src = self.source = CachedSource(src, sk)
        state.update(mode="replay", session_key=sk, replay_gen=start_gen)
        if not state.get("static_done"):
            self.ingest_static(src, sk, state)
            applied, cur = store.update_ingest_state_if_gen(self.conn, start_gen, state)
            if not applied:
                log.info("replay was restarted mid-tick during static load (gen %d -> %s); keeping restarted state",
                         start_gen, cur.get("replay_gen"))
                return
            state = cur
        if not state.get("static_done"):
            log.error("static data incomplete; will retry next tick")
            return
        if not state.get("results_done"):
            self.ingest_results(src, state)      # Jolpica may have been down on the first tick
        lo, total = int(state["next_lap"]), int(state["total_laps"])
        if lo > total:
            if not state.get("finished"):
                store.update_ingest_state_if_gen(self.conn, start_gen, {
                    "finished": True, "last_fed_lap": total, "results_done": state.get("results_done", False),
                })
            log.info("replay finished (%d laps); nothing more to feed", total)
            return

        # On a restarted replay (lap 1 with last_fed_lap=0), re-publish cached static metadata once (idempotent).
        if lo == 1 and int(state.get("last_fed_lap", 0)) == 0 and isinstance(src, (CachedSource, OfflineSource)):
            drivers_raw = self._safe(lambda: src.drivers(sk), "drivers (restart)")
            stints_raw = self._safe(lambda: src.stints(sk), "stints (restart)")
            if drivers_raw is not None:
                self.publish("drivers", src.name, drivers_raw, {"session_key": sk, "replay_gen": start_gen})
            if stints_raw is not None:
                self.publish("stints", src.name, stints_raw, {"session_key": sk, "replay_gen": start_gen})

        hi = min(total, lo + config.REPLAY_LAPS_PER_TICK - 1)
        ok = True
        window_rows: list[dict] = []
        for d in state["drivers"]:
            raw = self._safe(lambda d=d: src.laps(sk, d, lo, hi), f"laps driver={d}")
            if raw is None:
                ok = False
                continue
            window_rows += json.loads(raw)
            self.publish("laps", src.name, raw,
                         {"session_key": sk, "driver_number": d, "lap_from": lo, "lap_to": hi, "replay_gen": start_gen})
        d_from, d_to = self.lap_window(window_rows)
        if d_from:      # OpenF1 /position for exactly the time span of these laps
            raw = self._safe(lambda: src.positions(sk, d_from, d_to), "positions")
            if raw is None:
                ok = False
            else:
                self.publish("positions", src.name, raw,
                             {"session_key": sk, "lap_from": lo, "lap_to": hi, "replay_gen": start_gen})
        raw = self._safe(lambda: src.pit(sk, lo, hi), "pit")
        if raw is None:
            ok = False
        else:
            self.publish("pit", src.name, raw,
                         {"session_key": sk, "lap_from": lo, "lap_to": hi, "replay_gen": start_gen})

        updates = {"source": state.get("source"), "results_done": bool(state.get("results_done"))}
        if ok:     # only advance when the whole window was fetched; re-publishing is idempotent
            updates["next_lap"] = hi + 1
            updates["last_fed_lap"] = hi
            updates["finished"] = hi >= total
        applied, cur = store.update_ingest_state_if_gen(self.conn, start_gen, updates)
        if not applied:
            log.info("replay was restarted mid-tick (gen %d -> %s); keeping restarted state",
                     start_gen, cur.get("replay_gen"))
        elif ok:
            log.info("replay advanced to lap %d / %d (gen=%d)", hi, total, start_gen)
            if hi >= total:
                log.info("replay reached final lap %d / %d; stopping (no auto-loop)", hi, total)

    def ingest_static(self, src, sk: int, state: dict) -> None:
        drivers_raw = self._safe(lambda: src.drivers(sk), "drivers")
        stints_raw = self._safe(lambda: src.stints(sk), "stints")
        if drivers_raw is None or stints_raw is None:
            return
        drivers = [d["driver_number"] for d in json.loads(drivers_raw)]
        if not drivers:
            log.error("no drivers for session %s", sk)
            return
        probe = self._safe(lambda: src.laps(sk, drivers[0], 1, None), "total-laps probe")
        if probe is None:
            return
        laps = [r["lap_number"] for r in json.loads(probe) if r.get("lap_number")]
        if not laps:
            log.error("no laps for session %s", sk)
            return
        store.save_raw(src.name + "/_probe", probe)    # raw kept, but NOT published (would leak the whole race)
        self.publish("drivers", src.name, drivers_raw, {"session_key": sk})
        self.publish("stints", src.name, stints_raw, {"session_key": sk})
        state.update(drivers=drivers, total_laps=max(laps), next_lap=1, last_fed_lap=0, finished=False, static_done=True)
        self.ingest_results(src, state)

    def ingest_results(self, src, state: dict) -> None:
        res = self._safe(lambda: src.results(config.JOLPICA_SEASON, config.JOLPICA_ROUND), "jolpica results")
        if res is not None:
            self.publish("results", "jolpica" if src.name == "openf1" else "offline", res,
                         {"season": config.JOLPICA_SEASON, "round": config.JOLPICA_ROUND})
            state["results_done"] = True

    # ------------------------------------------------------------ live mode
    def live_tick(self):
        state = store.kv_get(self.conn, "ingest_state", {}) or {}
        src = self.source = LiveSource()
        sk = src.latest_session_key()
        if state.get("session_key") != sk or state.get("mode") != "live":
            state = {"mode": "live", "session_key": sk, "source": "openf1", "live_next": {}, "total_laps": None}
        drivers_raw = src.drivers(sk)
        self.publish("drivers", src.name, drivers_raw, {"session_key": sk})
        nxt = state.setdefault("live_next", {})
        live_rows: list[dict] = []
        for d in [x["driver_number"] for x in json.loads(drivers_raw)]:
            raw = self._safe(lambda d=d: src.laps(sk, d, nxt.get(str(d), 1), None), f"laps driver={d}")
            if raw is None:
                continue
            rows = json.loads(raw)
            live_rows += rows
            self.publish("laps", src.name, raw, {"session_key": sk, "driver_number": d})
            done = [r["lap_number"] for r in rows if r.get("lap_duration") is not None]
            if done:      # never skip a lap that is still in progress (lap_duration null)
                nxt[str(d)] = max(done) + 1
        lo_p = datetime.fromisoformat(state["pos_from"]) if state.get("pos_from") else None
        raw = self._safe(lambda: src.positions(sk, lo_p, None), "positions")
        if raw is not None:
            self.publish("positions", src.name, raw, {"session_key": sk})
            dates = [r["date"] for r in json.loads(raw) if r.get("date")]
            if dates:
                state["pos_from"] = max(dates).replace("Z", "+00:00")
        for kind, fetch in (("pit", lambda: src.pit(sk, 1, None)), ("stints", lambda: src.stints(sk))):
            raw = self._safe(fetch, kind)
            if raw is not None:
                self.publish(kind, src.name, raw, {"session_key": sk})
        store.kv_set(self.conn, "ingest_state", state)

    # ------------------------------------------------------------ CSV inbox
    def ingest_inbox(self) -> None:
        processed = os.path.join(config.INBOX_DIR, "processed")
        os.makedirs(processed, exist_ok=True)
        for path in sorted(glob.glob(os.path.join(config.INBOX_DIR, "*.csv"))):
            with open(path, "rb") as fh:
                raw = fh.read()
            self.publish("laps", "csv_inbox", raw, {"format": "csv", "original_name": os.path.basename(path)}, ext="csv")
            dest = os.path.join(processed, f"{time.strftime('%Y%m%dT%H%M%S')}_{os.path.basename(path)}")
            shutil.move(path, dest)
            log.info("moved %s -> %s", path, dest)


def setup_logging():
    logging.basicConfig(level=logging.INFO, stream=sys.stdout,
                        format='{"ts":"%(asctime)s","level":"%(levelname)s","logger":"%(name)s","msg":"%(message)s"}')


def push_metrics(published_total, errors_total, duration, success, replay_state=None):
    reg = CollectorRegistry()
    Counter("batches_published", "Batches published to RabbitMQ (cumulative)", registry=reg).inc(published_total)
    Counter("errors", "Ingestor errors (cumulative)", registry=reg).inc(errors_total)
    Gauge("run_duration_seconds", "Duration of the last ingestor run", registry=reg).set(duration)
    if success:
        Gauge("last_success_timestamp", "Unix time of the last successful run", registry=reg).set(time.time())
    if replay_state:
        if replay_state.get("last_fed_lap") is not None:
            Gauge("replay_current_lap", "Last lap published by the ingestor in the current replay", registry=reg).set(
                float(replay_state["last_fed_lap"]))
        if replay_state.get("total_laps") is not None:
            Gauge("replay_total_laps", "Total laps in the active replay session", registry=reg).set(
                float(replay_state["total_laps"]))
        if replay_state.get("replay_gen") is not None:
            Gauge("replay_generation", "Monotonic replay restart generation counter", registry=reg).set(
                float(replay_state["replay_gen"]))
    try:
        # pushadd keeps last_success_timestamp from the previous good run when this one failed
        from prometheus_client import pushadd_to_gateway
        pushadd_to_gateway(config.PUSHGATEWAY, job="ingestor", registry=reg)
    except Exception as exc:  # noqa: BLE001
        logging.getLogger("pitwall.ingestor").error("pushgateway push failed: %s", exc)


def main() -> int:
    setup_logging()
    t0, success, ing, conn, mqc = time.time(), False, None, None, None
    published = errors = 0
    try:
        conn = store.connect_db()
        mqc, ch = store.connect_mq()
        ing = Ingestor(conn, ch)
        if config.REPLAY_MODE:
            ing.replay_tick()
        else:
            ing.live_tick()
        ing.ingest_inbox()
        success = ing.errors == 0
    except Exception:  # noqa: BLE001
        log.exception("ingestor run failed")
        errors += 1
    finally:
        if ing:
            published, errors = published + ing.published, errors + ing.errors
        if conn:
            try:    # cumulative counters survive across run-once processes
                tot = store.kv_get(conn, "ingestor_totals", {"published": 0, "errors": 0})
                tot = {"published": tot["published"] + published, "errors": tot["errors"] + errors}
                store.kv_set(conn, "ingestor_totals", tot)
                replay_state = store.get_replay_control(conn) if config.REPLAY_MODE else None
                push_metrics(tot["published"], tot["errors"], time.time() - t0, success, replay_state=replay_state)
            except Exception:  # noqa: BLE001
                log.exception("could not update totals / push metrics")
            conn.close()
        if mqc and mqc.is_open:
            mqc.close()
    log.info("run finished success=%s published=%d errors=%d in %.1fs", success, published, errors, time.time() - t0)
    return 0 if success else 1


if __name__ == "__main__":
    sys.exit(main())
