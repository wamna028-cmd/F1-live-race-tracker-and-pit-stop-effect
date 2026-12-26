"""Data sources behind one interface. Every method returns the raw response body (bytes), untouched."""
from __future__ import annotations

import json
import logging
import os
from datetime import datetime, timezone

from . import config
from .http import Client, FetchError
from .offline import OfflineRace

log = logging.getLogger("pitwall.ingestor")


class LiveSource:
    """OpenF1 (laps, pit, stints, drivers, sessions) + Jolpica-F1 (results)."""
    name = "openf1"

    def __init__(self):
        self.openf1 = Client(config.OPENF1_MIN_INTERVAL_S)
        self.jolpica = Client(config.JOLPICA_MIN_INTERVAL_S)

    def _of1(self, path: str) -> bytes:
        return self.openf1.get_bytes(f"{config.OPENF1_BASE}/{path}")

    def latest_session_key(self) -> int:
        rows = json.loads(self._of1("sessions?session_key=latest"))
        if not rows:
            raise FetchError("no latest session")
        return int(rows[-1]["session_key"])

    def drivers(self, sk): return self._of1(f"drivers?session_key={sk}")
    def stints(self, sk): return self._of1(f"stints?session_key={sk}")

    def laps(self, sk, driver, lo, hi):
        q = f"laps?session_key={sk}&driver_number={driver}&lap_number>={lo}"
        return self._of1(q + (f"&lap_number<={hi}" if hi else ""))

    def pit(self, sk, lo, hi):
        q = f"pit?session_key={sk}&lap_number>={lo}"
        return self._of1(q + (f"&lap_number<={hi}" if hi else ""))

    def positions(self, sk, date_from, date_to):
        """OpenF1 /position between two datetimes (naive UTC strings are accepted by the API)."""
        fmt = lambda d: d.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")
        q = f"position?session_key={sk}"
        if date_from:
            q += f"&date>={fmt(date_from)}"
        if date_to:
            q += f"&date<={fmt(date_to)}"
        return self._of1(q)

    def results(self, season, rnd):
        return self.jolpica.get_bytes(f"{config.JOLPICA_BASE}/{season}/{rnd}/results.json")


class CachedSource:
    """Wraps LiveSource for replay mode. The whole race is downloaded ONCE and saved in the staging folder;
    every later tick is answered from that file. That is what makes "one lap every 5 seconds" possible,
    because the free OpenF1 API only allows about one request every 2 seconds."""

    def __init__(self, inner, session_key: int):
        self.inner, self.name, self.sk = inner, inner.name, session_key
        self.path = os.path.join(config.STAGING_DIR, "_replay_cache", f"{inner.name}_{session_key}.json")
        self._data = None
        self._rows: dict = {}

    # -- cache file ---------------------------------------------------------------
    def _cache(self) -> dict:
        if self._data is None:
            if os.path.exists(self.path):
                with open(self.path, encoding="utf-8") as f:
                    self._data = json.load(f)
            else:
                self._data = self._download()
        return self._data

    def _download(self) -> dict:
        sk = self.sk
        log.info("downloading the whole race once (about 1 minute); later ticks are instant")
        drivers_raw = self.inner.drivers(sk)
        data = {"drivers": drivers_raw.decode(), "stints": self.inner.stints(sk).decode(), "laps": {}}
        for d in json.loads(drivers_raw):
            n = d["driver_number"]
            data["laps"][str(n)] = self.inner.laps(sk, n, 1, None).decode()
        data["pit"] = self.inner.pit(sk, 1, None).decode()
        data["positions"] = self.inner.positions(sk, None, None).decode()
        os.makedirs(os.path.dirname(self.path), exist_ok=True)
        tmp = self.path + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(data, f)
        os.replace(tmp, self.path)          # written only when complete, so a half download is never used
        return data

    def _parsed(self, key: str, raw: str) -> list:
        if key not in self._rows:
            self._rows[key] = json.loads(raw)
        return self._rows[key]

    @staticmethod
    def _dump(rows) -> bytes:
        return json.dumps(rows).encode()

    @staticmethod
    def _in_range(n, lo, hi) -> bool:
        return n is not None and n >= lo and (not hi or n <= hi)

    @staticmethod
    def _when(value):
        try:
            d = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
        except ValueError:
            return None
        return d if d.tzinfo else d.replace(tzinfo=timezone.utc)

    # -- same interface as LiveSource ------------------------------------------------
    def latest_session_key(self): return self.inner.latest_session_key()
    def drivers(self, sk): return self._cache()["drivers"].encode()
    def stints(self, sk): return self._cache()["stints"].encode()
    def results(self, season, rnd): return self.inner.results(season, rnd)

    def laps(self, sk, driver, lo, hi):
        rows = self._parsed(f"laps:{driver}", self._cache()["laps"].get(str(driver), "[]"))
        return self._dump([r for r in rows if self._in_range(r.get("lap_number"), lo, hi)])

    def pit(self, sk, lo, hi):
        rows = self._parsed("pit", self._cache()["pit"])
        return self._dump([r for r in rows if self._in_range(r.get("lap_number"), lo, hi)])

    def positions(self, sk, date_from, date_to):
        rows = self._parsed("positions", self._cache()["positions"])
        out = []
        for r in rows:
            d = self._when(r.get("date"))
            if d and (date_from is None or d >= date_from) and (date_to is None or d <= date_to):
                out.append(r)
        return self._dump(out)


class OfflineSource:
    name = "offline"

    def __init__(self, session_key: int):
        self.race = OfflineRace(session_key=session_key)

    def latest_session_key(self): return self.race.session_key
    def drivers(self, sk): return self.race.drivers_json()
    def stints(self, sk): return self.race.stints_json()
    def laps(self, sk, driver, lo, hi): return self.race.laps_json(driver, lo, hi)
    def pit(self, sk, lo, hi): return self.race.pit_json(lo, hi)
    def positions(self, sk, date_from, date_to): return self.race.positions_json(date_from, date_to)
    def results(self, season, rnd): return self.race.results_json(season, rnd)
