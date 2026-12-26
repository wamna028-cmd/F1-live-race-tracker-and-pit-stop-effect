# Khadija Imran (2025-AI-193) — Task File
**Proposal responsibility:** Ingestor (cron), staging area, RabbitMQ queue, transformation workers, dead-letter handling.

## What you deliver and what you receive
| You deliver to Amna | You receive from Amna |
|---|---|
| Raw files in `data/staging/`, a `batches` row (pending) and ONE queue message per batch: `{batch_id, source, kind, file_path, metadata}` with kind = laps / positions / pit / stints / drivers / results | The database schema (`db/init.sql`) and the functions `derive_session`, `pit_effect`, `compute_pit_effects`, `recompute_session` that your worker calls after writing |
| Clean rows in PostgreSQL + a Redis event after every batch | The API/dashboard/Grafana that read your data and metrics |

## Your pipeline from data source to the end of your part
`OpenF1 / Jolpica / CSV` → **Ingestor** (STEP 2-4) → **staging files + batches row + RabbitMQ message** (STEP 3) → **Worker** (STEP 5) → **clean / convert / de-duplicate** (STEP 6) → **PostgreSQL + Redis event + ack** → **retry → dead-letter** (STEP 7) → **kill-worker proof** (STEP 8).

Do the steps in order; each step lists its files with full code, the commands to run and what you should see. Take a screenshot at every "You should see".

---
## STEP 1 — Environment and infrastructure
**Goal:** Have PostgreSQL, RabbitMQ, Redis and Pushgateway running so your ingestor and workers have something to talk to. (Amna's `db/init.sql` creates the tables automatically on first start.)

**Files for this step:**
- `ingestor/app/config.py` — every ingestor setting comes from environment variables
- `ingestor/app/mq.py` — queue batches.raw, dead-letter exchange batches.dlx, queue batches.dead
- `ingestor/requirements.txt`
- `ingestor/Dockerfile`
- `monitoring/rabbitmq/Dockerfile` — RabbitMQ + management UI + prometheus plugin

**Run / check:**
````bash
cp .env.example .env
docker compose up -d --build postgres rabbitmq redis pushgateway
docker compose ps          # all should become (healthy)
````

**You should see:** RabbitMQ UI at http://localhost:15672 (login from .env); queues appear after the first ingestor/worker start.

### Code
#### `ingestor/app/config.py`  
*every ingestor setting comes from environment variables*
````python
import os


def _b(name, default):
    return os.getenv(name, default).strip().lower() in {"1", "true", "yes", "on"}


PG_DSN = os.getenv("PG_DSN") or "postgresql://{u}:{p}@{h}:{port}/{db}".format(
    u=os.getenv("POSTGRES_USER", "pitwall"), p=os.getenv("POSTGRES_PASSWORD", "pitwall"),
    h=os.getenv("POSTGRES_HOST", "postgres"), port=os.getenv("POSTGRES_PORT", "5432"),
    db=os.getenv("POSTGRES_DB", "pitwall"))
RABBIT_HOST = os.getenv("RABBITMQ_HOST", "rabbitmq")
RABBIT_PORT = int(os.getenv("RABBITMQ_PORT", "5672"))
RABBIT_USER = os.getenv("RABBITMQ_DEFAULT_USER", "guest")
RABBIT_PASS = os.getenv("RABBITMQ_DEFAULT_PASS", "guest")
PUSHGATEWAY = os.getenv("PUSHGATEWAY_URL", "pushgateway:9091")

OPENF1_BASE = os.getenv("OPENF1_BASE", "https://api.openf1.org/v1")
JOLPICA_BASE = os.getenv("JOLPICA_BASE", "https://api.jolpi.ca/ergast/f1")
OPENF1_MIN_INTERVAL_S = float(os.getenv("OPENF1_MIN_INTERVAL_S", "2.1"))
JOLPICA_MIN_INTERVAL_S = float(os.getenv("JOLPICA_MIN_INTERVAL_S", "1.0"))
HTTP_CONNECT_TIMEOUT = float(os.getenv("HTTP_CONNECT_TIMEOUT", "5"))
HTTP_READ_TIMEOUT = float(os.getenv("HTTP_READ_TIMEOUT", "20"))
HTTP_MAX_ATTEMPTS = int(os.getenv("HTTP_MAX_ATTEMPTS", "5"))

REPLAY_MODE = _b("REPLAY_MODE", "true")
REPLAY_SESSION_KEY = int(os.getenv("REPLAY_SESSION_KEY", "9161"))
REPLAY_LAPS_PER_TICK = int(os.getenv("REPLAY_LAPS_PER_TICK", "3"))
JOLPICA_SEASON = int(os.getenv("JOLPICA_SEASON", "2023"))
JOLPICA_ROUND = int(os.getenv("JOLPICA_ROUND", "15"))
OFFLINE_FALLBACK = _b("OFFLINE_FALLBACK", "true")
FORCE_OFFLINE = _b("FORCE_OFFLINE", "false")

STAGING_DIR = os.getenv("STAGING_DIR", "/data/staging")
INBOX_DIR = os.getenv("INBOX_DIR", "/data/inbox")

````

#### `ingestor/app/mq.py`  
*queue batches.raw, dead-letter exchange batches.dlx, queue batches.dead*
````python
"""RabbitMQ topology shared by ingestor, worker and scripts (keep identical in both images)."""
QUEUE = "batches.raw"
DEAD_QUEUE = "batches.dead"
DLX = "batches.dlx"
DEAD_KEY = "dead"


def declare_topology(channel) -> None:
    channel.exchange_declare(exchange=DLX, exchange_type="direct", durable=True)
    channel.queue_declare(queue=DEAD_QUEUE, durable=True)
    channel.queue_bind(queue=DEAD_QUEUE, exchange=DLX, routing_key=DEAD_KEY)
    channel.queue_declare(
        queue=QUEUE, durable=True,
        arguments={"x-dead-letter-exchange": DLX, "x-dead-letter-routing-key": DEAD_KEY},
    )

````

#### `ingestor/requirements.txt`
````text
pika==1.3.2
psycopg[binary]==3.2.1
requests==2.32.3
prometheus-client==0.20.0
croniter==3.0.3

````

#### `ingestor/Dockerfile`
````dockerfile
FROM python:3.12-slim-bookworm
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1 PYTHONPATH=/app
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY app ./app
CMD ["python", "-m", "app.scheduler"]

````

#### `monitoring/rabbitmq/Dockerfile`  
*RabbitMQ + management UI + prometheus plugin*
````dockerfile
FROM rabbitmq:3.13.7-management
# exposes Prometheus metrics on :15692
RUN rabbitmq-plugins enable --offline rabbitmq_prometheus

````


---
## STEP 2 — GET the data: API client and sources
**Goal:** Fetch OpenF1 (laps, positions, pit, stints, drivers) and Jolpica (results) politely: timeouts, retries with backoff, Retry-After on 429, throttling. Add the synthetic offline race as fallback so the demo works without internet.

**Files for this step:**
- `ingestor/app/http.py` — timeouts + retry + backoff + throttle
- `ingestor/app/sources.py` — LiveSource (OpenF1+Jolpica) and OfflineSource share one interface
- `ingestor/app/offline.py` — deterministic 20-driver, 57-lap race in OpenF1 JSON shape

**Run / check:**
````bash
pip install requests
python scripts/try_api.py 9161     # quick look at the real API data + transformations without Docker
````

**You should see:** raw lap rows such as {"session_key":9161,"driver_number":16,"lap_number":22,"lap_duration":93.4,...} and a list of valid/rejected counts.

### Code
#### `ingestor/app/http.py`  
*timeouts + retry + backoff + throttle*
````python
"""Polite HTTP client: timeouts, retries with exponential backoff + jitter, Retry-After, global throttle."""
from __future__ import annotations

import logging
import random
import time

import requests

from . import config

log = logging.getLogger("pitwall.http")


class FetchError(RuntimeError):
    pass


class Client:
    def __init__(self, min_interval_s: float, max_attempts: int | None = None):
        self.session = requests.Session()
        self.session.headers["User-Agent"] = "pitwall/1.0 (educational pipeline)"
        self.min_interval_s = min_interval_s
        self.max_attempts = max_attempts or config.HTTP_MAX_ATTEMPTS
        self._last = 0.0

    def _throttle(self):
        wait = self._last + self.min_interval_s - time.monotonic()
        if wait > 0:
            time.sleep(wait)
        self._last = time.monotonic()

    def get_bytes(self, url: str) -> bytes:
        """Return the response body exactly as received. Retries 429/5xx/timeouts; 4xx fails fast."""
        last_err = "unknown"
        for attempt in range(1, self.max_attempts + 1):
            self._throttle()
            try:
                r = self.session.get(url, timeout=(config.HTTP_CONNECT_TIMEOUT, config.HTTP_READ_TIMEOUT))
                if r.status_code == 200:
                    return r.content
                last_err = f"HTTP {r.status_code}"
                if r.status_code == 404:        # OpenF1 answers 404 for "no data" on some filters
                    return b"[]" if "openf1" in url else r.content
                if r.status_code not in (408, 425, 429, 500, 502, 503, 504):
                    raise FetchError(f"{url}: {last_err}")
                retry_after = r.headers.get("Retry-After")
                delay = float(retry_after) if retry_after and retry_after.replace(".", "").isdigit() else None
            except (requests.Timeout, requests.ConnectionError) as exc:
                last_err, delay = f"{type(exc).__name__}", None
            if attempt == self.max_attempts:
                break
            delay = delay if delay is not None else min(30.0, 2 ** attempt) * (0.75 + random.random() / 2)
            log.warning("GET %s failed (%s), retry %d/%d in %.1fs", url, last_err, attempt, self.max_attempts - 1, delay)
            time.sleep(delay)
        raise FetchError(f"{url}: gave up after {self.max_attempts} attempts ({last_err})")

````

#### `ingestor/app/sources.py`  
*LiveSource (OpenF1+Jolpica) and OfflineSource share one interface*
````python
"""Data sources behind one interface. Every method returns the raw response body (bytes), untouched."""
from __future__ import annotations

import json
from datetime import datetime, timezone

from . import config
from .http import Client, FetchError
from .offline import OfflineRace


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

````

#### `ingestor/app/offline.py`  
*deterministic 20-driver, 57-lap race in OpenF1 JSON shape*
````python
"""Deterministic synthetic Grand Prix in OpenF1/Jolpica JSON shape.

Used (a) as automatic fallback when the public APIs are unreachable and (b) by scripts/burst.py.
Standalone module (stdlib only) so tests can import it by path.
"""
from __future__ import annotations

import json
import random
from datetime import datetime, timedelta, timezone

GRID = [  # number, acronym, full name, team
    (1, "VER", "Max Verstappen", "Red Bull Racing"), (11, "PER", "Sergio Perez", "Red Bull Racing"),
    (44, "HAM", "Lewis Hamilton", "Mercedes"), (63, "RUS", "George Russell", "Mercedes"),
    (16, "LEC", "Charles Leclerc", "Ferrari"), (55, "SAI", "Carlos Sainz", "Ferrari"),
    (4, "NOR", "Lando Norris", "McLaren"), (81, "PIA", "Oscar Piastri", "McLaren"),
    (14, "ALO", "Fernando Alonso", "Aston Martin"), (18, "STR", "Lance Stroll", "Aston Martin"),
    (10, "GAS", "Pierre Gasly", "Alpine"), (31, "OCO", "Esteban Ocon", "Alpine"),
    (23, "ALB", "Alexander Albon", "Williams"), (2, "SAR", "Logan Sargeant", "Williams"),
    (77, "BOT", "Valtteri Bottas", "Alfa Romeo"), (24, "ZHO", "Zhou Guanyu", "Alfa Romeo"),
    (22, "TSU", "Yuki Tsunoda", "AlphaTauri"), (21, "DEV", "Nyck de Vries", "AlphaTauri"),
    (20, "MAG", "Kevin Magnussen", "Haas F1 Team"), (27, "HUL", "Nico Hulkenberg", "Haas F1 Team"),
]
COMPOUND_DELTA = {"SOFT": -0.7, "MEDIUM": 0.0, "HARD": 0.5}
DEG_PER_LAP = {"SOFT": 0.075, "MEDIUM": 0.045, "HARD": 0.03}


class OfflineRace:
    def __init__(self, session_key: int = 9161, total_laps: int = 57, seed: int = 2024, safety_car=(31, 34)):
        self.session_key, self.total_laps, self.safety_car = session_key, total_laps, safety_car
        rng = random.Random(seed)
        start = datetime(2023, 9, 17, 12, 0, tzinfo=timezone.utc)
        self._laps: dict[int, list[dict]] = {}
        self._pits: list[dict] = []
        self._stints: list[dict] = []
        self._ends: dict[int, list] = {}
        for idx, (num, *_rest) in enumerate(GRID):
            base = 91.0 + idx * 0.11 + rng.uniform(-0.15, 0.15)
            n_stops = rng.choice([1, 2, 2])
            stop_laps = sorted(rng.sample(range(11, total_laps - 10), n_stops))
            while any(b - a < 12 for a, b in zip(stop_laps, stop_laps[1:])):
                stop_laps = sorted(rng.sample(range(11, total_laps - 10), n_stops))
            plan = ["MEDIUM", "HARD", "SOFT"] if rng.random() < 0.5 else ["SOFT", "MEDIUM", "HARD"]
            bounds = [1] + [s + 1 for s in stop_laps]
            for i, lap_start in enumerate(bounds):
                lap_end = stop_laps[i] if i < len(stop_laps) else total_laps
                self._stints.append({"session_key": session_key, "driver_number": num, "stint_number": i + 1,
                                     "compound": plan[i], "lap_start": lap_start, "lap_end": lap_end,
                                     "tyre_age_at_start": 0})
            pit_loss = {s: round(rng.uniform(21.0, 24.5), 1) for s in stop_laps}
            for s, dur in pit_loss.items():
                self._pits.append({"session_key": session_key, "driver_number": num, "lap_number": s, "pit_duration": dur})
            clock, rows, cum = start + timedelta(seconds=idx * 0.2), [], 0.0
            self._ends[num] = []
            stint_i = 0
            for lap in range(1, total_laps + 1):
                if stint_i < len(stop_laps) and lap > stop_laps[stint_i]:
                    stint_i += 1
                comp = plan[stint_i]
                age = lap - bounds[stint_i]
                t = base + COMPOUND_DELTA[comp] + DEG_PER_LAP[comp] * age - 0.03 * lap + rng.gauss(0, 0.25)
                if lap == 1:
                    t += 6.0
                if self.safety_car[0] <= lap <= self.safety_car[1]:
                    t *= 1.38
                if lap in pit_loss:
                    t += pit_loss[lap] * 0.45
                if lap - 1 in pit_loss:
                    t += pit_loss[lap - 1] * 0.55
                t = round(t, 3)
                s1, s2 = round(t * 0.29, 3), round(t * 0.41, 3)
                s3 = round(t - s1 - s2, 3)
                row = {"session_key": session_key, "driver_number": num, "lap_number": lap, "lap_duration": t,
                       "duration_sector_1": s1 if rng.random() > 0.02 else None, "duration_sector_2": s2,
                       "duration_sector_3": s3, "date_start": clock.isoformat(),
                       "is_pit_out_lap": (lap - 1) in pit_loss, "st_speed": rng.randint(290, 325)}
                rows.append(row)
                clock += timedelta(seconds=t)
                cum += t
                self._ends[num].append((lap, clock, cum))
            self._laps[num] = rows
        by_lap: dict[int, list] = {}
        for num, ends in self._ends.items():
            for lap, when, cum in ends:
                by_lap.setdefault(lap, []).append((cum, num, when))
        self._positions = [
            {"session_key": session_key, "driver_number": num, "date": when.isoformat(), "position": rank}
            for lst in by_lap.values() for rank, (_c, num, when) in enumerate(sorted(lst), 1)]
        self._positions.sort(key=lambda r: r["date"])

    # --- API-shaped accessors (all return JSON bytes, like an HTTP response body)
    def drivers_json(self) -> bytes:
        return json.dumps([{"session_key": self.session_key, "driver_number": n, "name_acronym": a,
                            "full_name": f, "team_name": t} for n, a, f, t in GRID]).encode()

    def stints_json(self) -> bytes:
        return json.dumps(self._stints).encode()

    def laps_json(self, driver: int, lo: int, hi: int | None) -> bytes:
        hi = hi or self.total_laps
        return json.dumps([r for r in self._laps[driver] if lo <= r["lap_number"] <= hi]).encode()

    def positions_json(self, date_from: datetime | None, date_to: datetime | None, drivers=None) -> bytes:
        """/position rows with date_from <= date <= date_to (None = open ended)."""
        out = []
        for r in self._positions:
            when = datetime.fromisoformat(r["date"])
            if (date_from is None or when >= date_from) and (date_to is None or when <= date_to) \
                    and (drivers is None or r["driver_number"] in drivers):
                out.append(r)
        return json.dumps(out).encode()

    def pit_json(self, lo: int, hi: int | None) -> bytes:
        hi = hi or self.total_laps
        return json.dumps([p for p in self._pits if lo <= p["lap_number"] <= hi]).encode()

    def results_json(self, season: int = 2023, rnd: int = 15) -> bytes:
        order = sorted(self._laps, key=lambda n: sum(r["lap_duration"] for r in self._laps[n]))
        results = []
        for pos, n in enumerate(order, 1):
            code = next(a for num, a, *_ in GRID if num == n)
            results.append({"position": str(pos), "points": str(max(0, 26 - pos * 1.3) // 1), "status": "Finished",
                            "laps": str(self.total_laps), "Driver": {"code": code, "permanentNumber": str(n)}})
        return json.dumps({"MRData": {"RaceTable": {"season": str(season), "round": str(rnd),
                                                    "Races": [{"season": str(season), "round": str(rnd), "Results": results}]}}}).encode()

    def driver_numbers(self) -> list[int]:
        return [g[0] for g in GRID]

````


---
## STEP 3 — Staging area and queue message
**Goal:** For EVERY response: save the raw bytes unchanged to /data/staging/<source>/<timestamp>_<id>.json, insert a `batches` row (pending), publish ONE persistent message to the durable queue.

**Files for this step:**
- `ingestor/app/store.py` — save_raw + create_and_publish + kv state

**Run / check:**
````bash
docker compose run --rm --no-deps ingestor python -m app.run
ls data/staging/*
docker compose exec postgres psql -U pitwall -c "select batch_id,source,kind,status from batches order by created_at desc limit 5;"
````

**You should see:** files in data/staging/openf1 (or offline), rows with status pending, messages waiting in queue batches.raw (RabbitMQ UI -> Queues).

### Code
#### `ingestor/app/store.py`  
*save_raw + create_and_publish + kv state*
````python
"""Staging files, `batches` rows, RabbitMQ publishing and small kv state."""
from __future__ import annotations

import json
import logging
import os
import uuid
from datetime import datetime, timezone

import pika
import psycopg
from psycopg.rows import dict_row
from psycopg.types.json import Json

from . import config, mq

log = logging.getLogger("pitwall.store")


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

````


---
## STEP 4 — Ingestor run: replay mode, CSV inbox, metrics, schedule
**Goal:** One run = static data (drivers, stints, Jolpica results) on first tick, then the next 3 laps of every driver + positions + pit stops; remember progress; pick up CSV files from /data/inbox; push metrics to the Pushgateway; exit. The scheduler repeats it every 5 minutes (INGEST_CRON).

**Files for this step:**
- `ingestor/app/run.py` — replay_tick / live_tick / ingest_inbox / push_metrics
- `ingestor/app/scheduler.py` — cron-style loop (INGEST_CRON)
- `data/inbox/sample_laps.csv` — dirty rows on purpose: duplicates, negative, zero, '99:99.9', missing time, absurd time, missing sectors

**Run / check:**
````bash
docker compose up -d ingestor
docker compose logs -f ingestor            # 'replay advanced to lap 3 / 57', then 6, 9 ...
# open http://localhost:9091 -> metrics batches_published_total, run_duration_seconds, last_success_timestamp, errors_total
# the CSV in data/inbox is moved to data/inbox/processed after the first run
````

**You should see:** progress increases by 3 laps per tick; Pushgateway shows the 4 ingestor metrics; sample_laps.csv moves to data/inbox/processed/.

### Code
#### `ingestor/app/run.py`  
*replay_tick / live_tick / ingest_inbox / push_metrics*
````python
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
from .sources import LiveSource, OfflineSource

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
        src = self.source = self.pick_source(state)
        sk = config.REPLAY_SESSION_KEY
        state.update(mode="replay", session_key=sk)
        if not state.get("static_done"):
            self.ingest_static(src, sk, state)
            store.kv_set(self.conn, "ingest_state", state)
        if not state.get("static_done"):
            log.error("static data incomplete; will retry next tick")
            return
        if not state.get("results_done"):
            self.ingest_results(src, state)      # Jolpica may have been down on the first tick
        lo, total = state["next_lap"], state["total_laps"]
        if lo > total:
            log.info("replay finished (%d laps); nothing more to feed", total)
            return
        hi = min(total, lo + config.REPLAY_LAPS_PER_TICK - 1)
        ok = True
        window_rows: list[dict] = []
        for d in state["drivers"]:
            raw = self._safe(lambda d=d: src.laps(sk, d, lo, hi), f"laps driver={d}")
            if raw is None:
                ok = False
                continue
            window_rows += json.loads(raw)
            self.publish("laps", src.name, raw, {"session_key": sk, "driver_number": d, "lap_from": lo, "lap_to": hi})
        d_from, d_to = self.lap_window(window_rows)
        if d_from:      # OpenF1 /position for exactly the time span of these laps
            raw = self._safe(lambda: src.positions(sk, d_from, d_to), "positions")
            if raw is None:
                ok = False
            else:
                self.publish("positions", src.name, raw, {"session_key": sk, "lap_from": lo, "lap_to": hi})
        raw = self._safe(lambda: src.pit(sk, lo, hi), "pit")
        if raw is None:
            ok = False
        else:
            self.publish("pit", src.name, raw, {"session_key": sk, "lap_from": lo, "lap_to": hi})
        if ok:     # only advance when the whole window was fetched; re-publishing is idempotent
            state["next_lap"] = hi + 1
            log.info("replay advanced to lap %d / %d", hi, total)
        store.kv_set(self.conn, "ingest_state", state)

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
        state.update(drivers=drivers, total_laps=max(laps), next_lap=1, static_done=True)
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


def push_metrics(published_total, errors_total, duration, success):
    reg = CollectorRegistry()
    Counter("batches_published", "Batches published to RabbitMQ (cumulative)", registry=reg).inc(published_total)
    Counter("errors", "Ingestor errors (cumulative)", registry=reg).inc(errors_total)
    Gauge("run_duration_seconds", "Duration of the last ingestor run", registry=reg).set(duration)
    if success:
        Gauge("last_success_timestamp", "Unix time of the last successful run", registry=reg).set(time.time())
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
                push_metrics(tot["published"], tot["errors"], time.time() - t0, success)
            except Exception:  # noqa: BLE001
                log.exception("could not update totals / push metrics")
            conn.close()
        if mqc and mqc.is_open:
            mqc.close()
    log.info("run finished success=%s published=%d errors=%d in %.1fs", success, published, errors, time.time() - t0)
    return 0 if success else 1


if __name__ == "__main__":
    sys.exit(main())

````

#### `ingestor/app/scheduler.py`  
*cron-style loop (INGEST_CRON)*
````python
"""Tiny cron-style scheduler: runs `python -m app.run` (a run-once job) on INGEST_CRON; writes a heartbeat for the healthcheck."""
import logging
import os
import signal
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

from croniter import croniter

HEARTBEAT = Path("/tmp/scheduler.heartbeat")
stop = False


def _sig(*_):
    global stop
    stop = True


def run_job():
    logging.info("starting ingestor run")
    rc = subprocess.run([sys.executable, "-m", "app.run"]).returncode
    logging.info("ingestor run exited rc=%s", rc)


def main():
    logging.basicConfig(level=logging.INFO, stream=sys.stdout, format="%(asctime)s %(levelname)s scheduler %(message)s")
    signal.signal(signal.SIGTERM, _sig)
    signal.signal(signal.SIGINT, _sig)
    expr = os.getenv("INGEST_CRON", "*/5 * * * *")
    if not croniter.is_valid(expr):
        raise SystemExit(f"invalid INGEST_CRON: {expr!r}")
    logging.info("schedule: %s (UTC)", expr)
    if os.getenv("INGEST_RUN_ON_START", "true").lower() == "true":
        run_job()
    nxt = croniter(expr, datetime.now(timezone.utc)).get_next(datetime)
    while not stop:
        HEARTBEAT.touch()
        if datetime.now(timezone.utc) >= nxt:
            run_job()
            nxt = croniter(expr, datetime.now(timezone.utc)).get_next(datetime)   # skip missed ticks
            logging.info("next run at %s", nxt.isoformat())
        time.sleep(1)


if __name__ == "__main__":
    main()

````

#### `data/inbox/sample_laps.csv`  
*dirty rows on purpose: duplicates, negative, zero, '99:99.9', missing time, absurd time, missing sectors*
````csv
session_key,driver_number,lap_number,lap_time,sector1,sector2,sector3,compound,speed_trap_mph
9001,1,1,1:32.4,26.796,37.884,27.720,SOFT,184
9001,1,2,1:32.358,26.784,37.867,27.707,SOFT,181
9001,1,3,1:32.229,26.746,37.814,27.669,SOFT,197
9001,1,4,1:32.238,26.749,37.817,27.671,SOFT,198
9001,1,5,1:32.223,26.745,37.812,27.667,SOFT,196
9001,1,6,1:32.286,26.763,37.837,27.686,SOFT,182
9001,1,7,1:32.373,26.788,37.873,27.712,SOFT,182
9001,1,8,1:32.296,26.766,37.841,27.689,SOFT,197
9001,16,1,1:37.870,28.382,40.127,29.361,SOFT,198
9001,16,2,1:32.750,26.897,38.027,27.825,SOFT,187
9001,16,3,1:32.952,26.956,38.110,27.886,SOFT,198
9001,16,4,1:33.079,26.993,38.162,27.924,SOFT,198
9001,16,5,1:32.934,26.951,38.103,27.880,SOFT,181
9001,16,6,1:33.091,26.996,38.167,27.927,SOFT,181
9001,16,7,1:32.923,26.948,38.098,27.877,SOFT,184
9001,16,8,1:32.816,26.917,38.054,27.845,SOFT,184
9001,44,1,1:38.216,28.483,40.269,29.465,MEDIUM,198
9001,44,2,1:33.123,27.006,38.181,27.937,MEDIUM,185
9001,44,3,1:33.041,26.982,38.147,27.912,MEDIUM,198
9001,44,4,1:33.256,27.044,38.235,27.977,MEDIUM,191
9001,44,5,1:33.039,26.981,38.146,27.912,MEDIUM,182
9001,44,6,1:33.226,27.035,38.223,27.968,MEDIUM,199
9001,44,7,1:33.082,26.994,38.164,27.925,MEDIUM,197
9001,44,8,1:33.171,27.020,38.200,27.951,MEDIUM,190
9001,16,3,1:32.952,26.956,38.110,27.886,SOFT,198
9001,1,2,1:33.000,28.1,38.2,26.7,SOFT,190
9001,44,9,-92.1,28.0,38.0,26.1,MEDIUM,190
9001,1,9,0:00.000,28.0,38.0,26.1,SOFT,190
9001,16,9,99:99.9,28.0,38.0,26.1,SOFT,190
9001,44,10,,28.0,38.0,26.1,MEDIUM,190
9001,1,10,12:34.500,28.0,38.0,26.1,SOFT,190
9001,16,10,1:33.100,,,,SOFT,

````


---
## STEP 5 — Worker: consume, process, publish, ack
**Goal:** 4 identical workers read from batches.raw with prefetch 1, process a batch inside one DB transaction, publish a Redis event and ONLY THEN ack. Expose /metrics on :8000, healthcheck, graceful SIGTERM, JSON logs with batch_id.

**Files for this step:**
- `worker/app/config.py`
- `worker/app/mq.py` — same topology as ingestor
- `worker/app/metrics.py` — batches_processed_total, batches_failed_total, rows_written_total, rows_rejected_total, processing_seconds, dead_letter_total
- `worker/app/consumer.py` — consume loop, retry counter, dead-letter, SIGTERM
- `worker/requirements.txt`
- `worker/Dockerfile`

**Run / check:**
````bash
docker compose up -d --build worker
docker compose ps worker                 # 4 replicas (WORKER_REPLICAS in .env)
docker compose logs worker | tail         # JSON lines with batch_id
curl -s http://localhost:9090/api/v1/query?query=up%7Bjob%3D%22workers%22%7D   # needs Prometheus (Amna)
````

**You should see:** queue batches.raw drains, batches.status becomes done, laps table fills.

### Code
#### `worker/app/config.py`
````python
import os


def _i(name, default):
    return int(os.getenv(name, default))


PG_DSN = os.getenv("PG_DSN") or "postgresql://{u}:{p}@{h}:{port}/{db}".format(
    u=os.getenv("POSTGRES_USER", "pitwall"), p=os.getenv("POSTGRES_PASSWORD", "pitwall"),
    h=os.getenv("POSTGRES_HOST", "postgres"), port=os.getenv("POSTGRES_PORT", "5432"),
    db=os.getenv("POSTGRES_DB", "pitwall"))
RABBIT_HOST = os.getenv("RABBITMQ_HOST", "rabbitmq")
RABBIT_PORT = _i("RABBITMQ_PORT", 5672)
RABBIT_USER = os.getenv("RABBITMQ_DEFAULT_USER", "guest")
RABBIT_PASS = os.getenv("RABBITMQ_DEFAULT_PASS", "guest")
REDIS_URL = os.getenv("REDIS_URL", "redis://redis:6379/0")
EVENT_CHANNEL = "pitwall:events"
ALERT_LIST = "pitwall:alerts"
METRICS_PORT = _i("METRICS_PORT", 8000)
MAX_RETRIES = _i("WORKER_MAX_RETRIES", 3)
RETRY_DELAY_S = float(os.getenv("WORKER_RETRY_DELAY_S", "1"))
ARTIFICIAL_DELAY_MS = _i("WORKER_ARTIFICIAL_DELAY_MS", 0)

````

#### `worker/app/mq.py`  
*same topology as ingestor*
````python
"""RabbitMQ topology shared by ingestor, worker and scripts (keep identical in both images)."""
QUEUE = "batches.raw"
DEAD_QUEUE = "batches.dead"
DLX = "batches.dlx"
DEAD_KEY = "dead"


def declare_topology(channel) -> None:
    channel.exchange_declare(exchange=DLX, exchange_type="direct", durable=True)
    channel.queue_declare(queue=DEAD_QUEUE, durable=True)
    channel.queue_bind(queue=DEAD_QUEUE, exchange=DLX, routing_key=DEAD_KEY)
    channel.queue_declare(
        queue=QUEUE, durable=True,
        arguments={"x-dead-letter-exchange": DLX, "x-dead-letter-routing-key": DEAD_KEY},
    )

````

#### `worker/app/metrics.py`  
*batches_processed_total, batches_failed_total, rows_written_total, rows_rejected_total, processing_seconds, dead_letter_total*
````python
from prometheus_client import Counter, Histogram

batches_processed = Counter("batches_processed", "Batches processed successfully")
batches_failed = Counter("batches_failed", "Batch processing attempts that failed")
rows_written = Counter("rows_written", "Rows written to PostgreSQL", ["table"])
rows_rejected = Counter("rows_rejected", "Rows rejected during cleaning", ["reason"])
dead_letter = Counter("dead_letter", "Batches sent to the dead-letter queue")
processing_seconds = Histogram(
    "processing_seconds", "Wall time to process one batch",
    buckets=(0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30))

````

#### `worker/app/consumer.py`  
*consume loop, retry counter, dead-letter, SIGTERM*
````python
"""RabbitMQ consumer: prefetch 1, explicit retry counter header, dead-letter after N failures, graceful SIGTERM."""
from __future__ import annotations

import json
import logging
import signal
import socket
import sys
import time
import uuid

import pika
import psycopg
import redis
from prometheus_client import start_http_server
from psycopg.rows import dict_row

from . import config, metrics, mq, policy, processor

RETRY_HEADER = "x-retry-count"


class JsonFormatter(logging.Formatter):
    def format(self, record):
        return json.dumps({
            "ts": self.formatTime(record, "%Y-%m-%dT%H:%M:%S%z"), "level": record.levelname,
            "worker": socket.gethostname(), "batch_id": getattr(record, "batch_id", "-"),
            "msg": record.getMessage(), "logger": record.name,
        })


def setup_logging():
    h = logging.StreamHandler(sys.stdout)
    h.setFormatter(JsonFormatter())
    logging.basicConfig(level=logging.INFO, handlers=[h], force=True)


def blog(batch_id: str) -> logging.LoggerAdapter:
    return logging.LoggerAdapter(logging.getLogger("pitwall.worker"), {"batch_id": batch_id})


class Worker:
    def __init__(self, *, max_retries=config.MAX_RETRIES, retry_delay_s=config.RETRY_DELAY_S,
                 artificial_delay_ms=config.ARTIFICIAL_DELAY_MS):
        self.max_retries, self.retry_delay_s, self.delay_ms = max_retries, retry_delay_s, artificial_delay_ms
        self._stop = False
        self.db: psycopg.Connection | None = None
        self.redis: redis.Redis | None = None
        self.conn = None
        self.ch = None

    def request_stop(self, *_):
        self._stop = True

    # ------------------------------------------------------------ connections
    def _wait(self, what, fn, attempts=60, delay=2.0):
        for i in range(1, attempts + 1):
            if self._stop:
                raise SystemExit(0)
            try:
                return fn()
            except Exception as exc:  # noqa: BLE001
                blog("-").warning("waiting for %s (%d/%d): %s", what, i, attempts, exc)
                time.sleep(delay)
        raise RuntimeError(f"{what} not available")

    def _get_db(self):
        if self.db is None or self.db.closed or self.db.broken:
            self.db = self._wait("postgres", lambda: psycopg.connect(config.PG_DSN, autocommit=True, row_factory=dict_row))
        return self.db

    def _get_redis(self):
        if self.redis is None:
            self.redis = redis.Redis.from_url(config.REDIS_URL, socket_timeout=5)
        return self.redis

    def _connect_mq(self):
        creds = pika.PlainCredentials(config.RABBIT_USER, config.RABBIT_PASS)
        params = pika.ConnectionParameters(config.RABBIT_HOST, config.RABBIT_PORT, credentials=creds, heartbeat=60,
                                           blocked_connection_timeout=60)
        self.conn = self._wait("rabbitmq", lambda: pika.BlockingConnection(params))
        self.ch = self.conn.channel()
        self.ch.confirm_delivery()
        mq.declare_topology(self.ch)
        self.ch.basic_qos(prefetch_count=1)

    # ------------------------------------------------------------ db helpers
    def _set_status(self, batch_id, status):
        self._get_db().execute("UPDATE batches SET status = %s, updated_at = now() WHERE batch_id = %s", (status, batch_id))

    def _record_dead_letter(self, batch_id, error, retries):
        db = self._get_db()
        with db.transaction():
            db.execute("INSERT INTO dead_letter_batches (batch_id, error_message, retry_count) VALUES (%s, %s, %s)",
                       (batch_id, error[:2000], retries))
            db.execute("UPDATE batches SET status = 'failed', updated_at = now() WHERE batch_id = %s", (batch_id,))

    def _publish_events(self, events, batch_id):
        r = self._get_redis()
        now = time.time()
        pipe = r.pipeline()
        for ev in events:
            ev = {**ev, "batch_id": batch_id, "ts": now}
            payload = json.dumps(ev)
            pipe.publish(config.EVENT_CHANNEL, payload)
            if ev["type"] == "alert":
                pipe.lpush(config.ALERT_LIST, payload)
                pipe.ltrim(config.ALERT_LIST, 0, 49)
        pipe.execute()

    # ------------------------------------------------------------ message handling
    def handle(self, method, props, body: bytes):
        headers = props.headers or {}
        retries = int(headers.get(RETRY_HEADER, 0))
        batch_id = "-"
        t0 = time.perf_counter()
        try:
            try:
                msg = json.loads(body)
                batch_id = msg["batch_id"]
            except (ValueError, KeyError, TypeError) as exc:
                batch_id = f"unparseable-{uuid.uuid4().hex[:12]}"
                raise ValueError(f"unparseable message: {exc}") from exc
            log = blog(batch_id)
            log.info("received kind=%s attempt=%d", msg.get("kind"), retries + 1)
            if self.delay_ms:
                self.conn.sleep(self.delay_ms / 1000.0)     # keeps heartbeats alive; visible in demos
            self._set_status(batch_id, "processing")
            result = processor.process_batch(self._get_db(), msg)
            self._publish_events(result.events, batch_id)    # Redis event BEFORE the ack
            self.ch.basic_ack(method.delivery_tag)
            for table, n in result.rows_written.items():
                metrics.rows_written.labels(table).inc(n)
            for reason, n in result.rejected.items():
                metrics.rows_rejected.labels(reason).inc(n)
            metrics.batches_processed.inc()
            metrics.processing_seconds.observe(time.perf_counter() - t0)
            log.info("done rows=%s rejected=%s in %.3fs", result.rows_written, result.rejected, time.perf_counter() - t0)
        except Exception as exc:  # noqa: BLE001
            self._on_failure(method, body, batch_id, retries, exc)

    def _on_failure(self, method, body, batch_id, retries, exc):
        log = blog(batch_id)
        failures = retries + 1
        metrics.batches_failed.inc()
        err = f"{type(exc).__name__}: {exc}"
        if isinstance(exc, (psycopg.OperationalError, redis.RedisError)):
            self.db = self.db if (self.db and not self.db.broken) else None
        action = policy.next_action(failures, self.max_retries)
        log.error("failed (%d/%d) -> %s: %s", failures, self.max_retries, action, err)
        try:
            if action == policy.DEAD_LETTER:
                self._record_dead_letter(batch_id, err, failures)
                self.ch.basic_publish(mq.DLX, mq.DEAD_KEY, body, pika.BasicProperties(
                    delivery_mode=2, headers={RETRY_HEADER: failures, "x-error": err[:500]}), mandatory=False)
                metrics.dead_letter.inc()
                log.error("dead-lettered after %d failures", failures)
            else:
                try:
                    self._set_status(batch_id, "pending")
                except Exception:  # noqa: BLE001
                    pass
                time.sleep(self.retry_delay_s * (2 ** retries))
                self.ch.basic_publish("", mq.QUEUE, body, pika.BasicProperties(
                    delivery_mode=2, headers={RETRY_HEADER: failures}), mandatory=True)
            self.ch.basic_ack(method.delivery_tag)
        except Exception:  # noqa: BLE001
            # Could not hand the message over: leave it unacked; the broker redelivers it (at-least-once).
            log.exception("could not hand over failed message; leaving it unacked for redelivery")
            raise

    # ------------------------------------------------------------ main loop
    def run(self):
        log = blog("-")
        while not self._stop:
            try:
                self._get_db()
                self._connect_mq()
                log.info("consuming %s (prefetch=1, max_retries=%d)", mq.QUEUE, self.max_retries)
                for method, props, body in self.ch.consume(mq.QUEUE, inactivity_timeout=1):
                    if self._stop:
                        break
                    if method is None:
                        continue
                    self.handle(method, props, body)
                try:
                    self.ch.cancel()          # requeues anything prefetched but not started
                except Exception:             # noqa: BLE001
                    pass
            except SystemExit:
                break
            except (pika.exceptions.AMQPError, OSError) as exc:
                log.warning("rabbitmq connection lost: %s; reconnecting", exc)
                time.sleep(3)
            except Exception:  # noqa: BLE001
                log.exception("unexpected error; reconnecting")
                time.sleep(3)
        try:
            if self.conn and self.conn.is_open:
                self.conn.close()
        except Exception:  # noqa: BLE001
            pass
        log.info("worker stopped cleanly")


def main():
    setup_logging()
    w = Worker()
    signal.signal(signal.SIGTERM, w.request_stop)
    signal.signal(signal.SIGINT, w.request_stop)
    start_http_server(config.METRICS_PORT)
    blog("-").info("metrics on :%d", config.METRICS_PORT)
    w.run()


if __name__ == "__main__":
    main()

````

#### `worker/requirements.txt`
````text
pika==1.3.2
psycopg[binary]==3.2.1
redis==5.0.8
prometheus-client==0.20.0

````

#### `worker/Dockerfile`
````dockerfile
FROM python:3.12-slim-bookworm
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
WORKDIR /srv
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY app ./app
EXPOSE 8000
CMD ["python", "-m", "app.consumer"]

````


---
## STEP 6 — TRANSFORM: validate, clean, convert units, remove duplicates
**Goal:** Turn raw rows into clean rows: required fields, drop laps without lap time, reject negative/zero/absurd values, fix types, sector NULLs, UTC timestamps, '1:32.4' -> 92.4 s, mph -> km/h, one row per (session, driver, lap). Count rejected rows by reason in metrics. (The derive + pit-effect functions in the same file are Amna's.)

**Files for this step:**
- `worker/app/transforms.py` — YOUR functions: parse_time, parse_utc, to_kmh, normalize_compound, clean_lap_rows, dedupe_laps, clean_pit_rows, clean_stint_rows, clean_driver_rows, clean_position_rows, parse_jolpica_results
- `worker/app/processor.py` — YOUR part: handle_* functions and process_batch (read file -> clean -> upsert -> mark done in the same transaction). Amna owns recompute_session
- `worker/app/policy.py` — after how many failures a batch is dead-lettered

**Run / check:**
````bash
pip install pytest
pytest tests/test_transforms.py -v
# dirty CSV demo: drop a copy of data/inbox/processed/*.csv back into data/inbox and wait for the next tick, then:
docker compose exec postgres psql -U pitwall -c "select driver_number,lap_number,lap_time_s from laps where session_key=9001 order by 1,2 limit 5;"
````

**You should see:** driver 1 lap 1 = 92.4 (from '1:32.4'); 25 valid rows and 7 rejected (2 non-positive, 1 unparseable, 1 missing, 1 absurd, 2 duplicates) for the sample CSV.

### Code
#### `worker/app/transforms.py`  
*YOUR functions: parse_time, parse_utc, to_kmh, normalize_compound, clean_lap_rows, dedupe_laps, clean_pit_rows, clean_stint_rows, clean_driver_rows, clean_position_rows, parse_jolpica_results*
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

#### `worker/app/processor.py`  
*YOUR part: handle_* functions and process_batch (read file -> clean -> upsert -> mark done in the same transaction). Amna owns recompute_session*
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

#### `worker/app/policy.py`  
*after how many failures a batch is dead-lettered*
````python
"""Retry / dead-letter decision, kept pure so it can be unit tested."""
RETRY = "retry"
DEAD_LETTER = "dead_letter"


def next_action(failures_so_far: int, max_retries: int = 3) -> str:
    """`failures_so_far` counts the failure that just happened. A batch that fails `max_retries` times is dead-lettered."""
    return DEAD_LETTER if failures_so_far >= max_retries else RETRY

````


---
## STEP 7 — Retries and dead-letter queue
**Goal:** A failing batch is re-published with an explicit x-retry-count header; the 3rd failure writes dead_letter_batches (error_message, retry_count, failed_at), sets batches.status='failed' and publishes to batches.dlx -> batches.dead.

**Files for this step:**
- `scripts/burst.py` — --poison publishes a corrupt batch

**Run / check:**
````bash
docker compose run --rm --no-deps ingestor python /scripts/burst.py --count 10 --session-key 9950 --poison
docker compose logs worker | grep -i dead
docker compose exec postgres psql -U pitwall -c "select batch_id,retry_count,left(error_message,60) from dead_letter_batches;"
# RabbitMQ UI -> Queues -> batches.dead has 1 message
````

**You should see:** log lines 'failed (1/3) -> retry', '(2/3) -> retry', '(3/3) -> dead_letter'; one dead_letter_batches row; batches.status = failed.

### Code
#### `scripts/burst.py`  
*--poison publishes a corrupt batch*
````python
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

````


---
## STEP 8 — Fault tolerance demo (kill a worker)
**Goal:** Prove that killing a worker mid-batch loses nothing: RabbitMQ re-queues the unacked batch, another worker finishes it, Docker restarts the container, and the final data equals a clean run.

**Files for this step:**
- `scripts/_lib.sh` — helpers
- `scripts/demo_kill_worker.sh`

**Run / check:**
````bash
chmod +x scripts/*.sh
./scripts/demo_kill_worker.sh
````

**You should see:** 'PASS: identical data after a killed worker' (same md5 FINGERPRINT for the clean run and the killed-worker run). Take screenshots of the output and the RabbitMQ queue graph.

### Code
#### `scripts/_lib.sh`  
*helpers*
````bash
# shared helpers for the demo scripts (source me)
depth()  { docker compose exec -T rabbitmq rabbitmqctl -q list_queues name messages_ready messages_unacknowledged 2>/dev/null \
           | awk '$1=="batches.raw"{printf "ready=%s unacked=%s", $2, $3}'; }
total()  { docker compose exec -T rabbitmq rabbitmqctl -q list_queues name messages 2>/dev/null | awk '$1=="batches.raw"{print $2}'; }
tool()   { docker compose run --rm --no-deps -T ingestor python /scripts/"$@"; }
wait_idle() { while [ "$(total)" != "0" ]; do sleep 1; done; }

````

#### `scripts/demo_kill_worker.sh`
````bash
#!/usr/bin/env bash
# Fault-tolerance demo: kill a worker mid-processing; nothing is lost or duplicated.
# Run A (clean) and run B (a worker is killed) process identical data under different session keys; fingerprints must match.
set -euo pipefail
cd "$(dirname "$0")/.."
source scripts/_lib.sh
N="${1:-120}"; export WORKER_ARTIFICIAL_DELAY_MS="${DEMO_DELAY_MS:-400}"; A=9901; B=9902

docker compose up -d --wait --scale worker=4
wait_idle
echo "== RUN A: clean run (session $A)"
tool burst.py --count "$N" --session-key "$A" | tail -2
OUT_A=$(tool verify.py --session-key "$A" --expect-laps "$N" --wait); echo "$OUT_A"

echo; echo "== RUN B: kill a worker mid-batch (session $B)"
tool burst.py --count "$N" --session-key "$B" | tail -2
sleep 3
echo "-- before kill: $(depth)   (each busy worker holds 1 unacked batch)"
VICTIM=$(docker compose ps -q worker | head -1)
echo "-- killing worker container ${VICTIM:0:12} with SIGKILL"
docker kill "$VICTIM" >/dev/null
sleep 1
echo "-- right after kill: $(depth)   (its unacked batch went back to 'ready' and will be taken by another worker)"
OUT_B=$(tool verify.py --session-key "$B" --expect-laps "$N" --wait); echo "$OUT_B"
docker compose up -d --wait --scale worker=4 >/dev/null     # restart policy normally already did this

FA=$(echo "$OUT_A" | sed -n 's/^FINGERPRINT=//p'); FB=$(echo "$OUT_B" | sed -n 's/^FINGERPRINT=//p')
echo; echo "fingerprint A=$FA"; echo "fingerprint B=$FB"
if [ "$FA" = "$FB" ] && [ -n "$FA" ]; then echo "PASS: identical data after a killed worker (no loss, no duplicates)"; else echo "FAIL: runs differ"; exit 1; fi

````

---
## Viva questions you must be able to answer
1. Why do we save the raw response unchanged before processing? (replay / audit / decoupling: if workers stop, ingestion continues)
2. What does `prefetch_count=1` do? (fair sharing: a worker gets a new batch only after acking the previous one)
3. Why ack only after the DB write? (if the worker crashes before ack, RabbitMQ gives the batch to another worker — no data lost)
4. How is the retry count tracked and what happens on the 3rd failure? (x-retry-count header → dead_letter_batches + batches.dead + status failed)
5. Why can the same batch be processed twice without duplicates? (UNIQUE key + INSERT … ON CONFLICT DO UPDATE + deterministic recomputation)
6. How does replay mode work? (state in kv_state, N laps per tick, continues where it stopped)
7. How do you handle API rate limits? (throttle, timeout, retry with exponential backoff, Retry-After)
8. How are rejected rows counted? (`rows_rejected_total{reason}`)

## Evidence checklist (screenshots)
- [ ] `docker compose ps` all healthy · [ ] files in `data/staging/` · [ ] RabbitMQ queue with messages · [ ] Pushgateway metrics
- [ ] sample CSV cleaned (92.4, 25 valid / 7 rejected) · [ ] dead-letter row + `batches.dead` message · [ ] kill-worker PASS output
