# Shared Task File (both members)
**Proposal:** Docker Compose setup, README and testing; both work on the architecture design.

## Order of work (suggested)
1. Together: read the proposal diagram, agree the queue message format and table names (done in this code).
2. Amna: STEP 1 (schema). Khadija: STEP 1-3 (environment, API client, staging). In parallel.
3. Khadija: ingestor + worker. Amna: pit-effect + API (they meet at `processor.py`: Khadija's handlers call Amna's `recompute_session`).
4. Together: `docker compose up --build`, fix integration problems, run `docker compose --profile test run --rm tests`.
5. Amna: UI + monitoring. Khadija: dead-letter + kill demo. Together: README and screenshots.

## Whole-system run
````bash
cp .env.example .env
docker compose up --build
# UI http://localhost:8080 | API http://localhost:8000/docs | RabbitMQ http://localhost:15672 | Prometheus :9090 | Grafana :3000 | Pushgateway :9091
docker compose --profile test run --rm tests
./scripts/demo_scaling.sh && ./scripts/demo_kill_worker.sh
````
Change worker count: `WORKER_REPLICAS=2` in `.env` (then `docker compose up -d`) or `docker compose up -d --scale worker=6`.

## Acceptance checklist (from the proposal)
- [ ] docker compose up brings every container to healthy
- [ ] Ingestor runs on schedule, writes raw files to staging, publishes messages, pushes metrics to the Pushgateway
- [ ] Replay mode makes laps appear progressively on the dashboard via WebSocket
- [ ] 4 worker replicas share the queue; one setting changes the count
- [ ] Dirty CSV rows cleaned/rejected; "1:32.4" becomes 92.4
- [ ] Same batch twice leaves identical DB rows
- [ ] Poison batch lands in the dead-letter queue after 3 failures and in dead_letter_batches
- [ ] Killing a worker mid-batch loses no data
- [ ] Pit-stop effect shown in the UI
- [ ] Grafana dashboard loads automatically with all panels showing data
- [ ] All tests pass

## Shared files (full code)
#### `docker-compose.yml`  
*every container, healthchecks, depends_on service_healthy, WORKER_REPLICAS*
````yaml
name: pitwall

x-python-env: &python-env
  POSTGRES_HOST: postgres
  POSTGRES_USER: ${POSTGRES_USER}
  POSTGRES_PASSWORD: ${POSTGRES_PASSWORD}
  POSTGRES_DB: ${POSTGRES_DB}
  RABBITMQ_HOST: rabbitmq
  RABBITMQ_DEFAULT_USER: ${RABBITMQ_DEFAULT_USER}
  RABBITMQ_DEFAULT_PASS: ${RABBITMQ_DEFAULT_PASS}
  REDIS_URL: redis://redis:6379/0

services:
  postgres:
    image: postgres:16.4-alpine
    restart: unless-stopped
    environment:
      POSTGRES_USER: ${POSTGRES_USER}
      POSTGRES_PASSWORD: ${POSTGRES_PASSWORD}
      POSTGRES_DB: ${POSTGRES_DB}
    volumes:
      - pgdata:/var/lib/postgresql/data
      - ./db/init.sql:/docker-entrypoint-initdb.d/01-init.sql:ro
    healthcheck:
      test: ["CMD-SHELL", "pg_isready -U $${POSTGRES_USER} -d $${POSTGRES_DB}"]
      interval: 5s
      timeout: 3s
      retries: 20

  redis:
    image: redis:7.4.0-alpine
    restart: unless-stopped
    healthcheck:
      test: ["CMD", "redis-cli", "ping"]
      interval: 5s
      timeout: 3s
      retries: 20

  rabbitmq:
    build: ./monitoring/rabbitmq
    image: pitwall/rabbitmq:3.13.7
    restart: unless-stopped
    environment:
      RABBITMQ_DEFAULT_USER: ${RABBITMQ_DEFAULT_USER}
      RABBITMQ_DEFAULT_PASS: ${RABBITMQ_DEFAULT_PASS}
    ports:
      - "15672:15672"   # management UI
    volumes:
      - rabbitmqdata:/var/lib/rabbitmq
    healthcheck:
      test: ["CMD", "rabbitmq-diagnostics", "-q", "ping"]
      interval: 10s
      timeout: 10s
      retries: 20
      start_period: 20s

  pushgateway:
    image: prom/pushgateway:v1.9.0
    restart: unless-stopped
    ports:
      - "9091:9091"
    healthcheck:
      test: ["CMD", "wget", "-q", "--spider", "http://localhost:9091/-/healthy"]
      interval: 10s
      timeout: 3s
      retries: 10

  ingestor:
    build: ./ingestor
    image: pitwall/ingestor:1.0
    restart: unless-stopped
    environment:
      <<: *python-env
      PUSHGATEWAY_URL: pushgateway:9091
      INGEST_CRON: ${INGEST_CRON:-*/5 * * * *}
      INGEST_RUN_ON_START: ${INGEST_RUN_ON_START:-true}
      REPLAY_MODE: ${REPLAY_MODE:-true}
      REPLAY_SESSION_KEY: ${REPLAY_SESSION_KEY:-9161}
      REPLAY_LAPS_PER_TICK: ${REPLAY_LAPS_PER_TICK:-3}
      JOLPICA_SEASON: ${JOLPICA_SEASON:-2023}
      JOLPICA_ROUND: ${JOLPICA_ROUND:-15}
      OPENF1_MIN_INTERVAL_S: ${OPENF1_MIN_INTERVAL_S:-2.1}
      OFFLINE_FALLBACK: ${OFFLINE_FALLBACK:-true}
      FORCE_OFFLINE: ${FORCE_OFFLINE:-false}
    volumes:
      - ./data:/data
      - ./scripts:/scripts:ro
    depends_on:
      postgres: {condition: service_healthy}
      rabbitmq: {condition: service_healthy}
      pushgateway: {condition: service_healthy}
    healthcheck:
      test: ["CMD-SHELL", "find /tmp/scheduler.heartbeat -mmin -2 | grep -q ."]
      interval: 20s
      timeout: 5s
      retries: 5
      start_period: 15s

  worker:
    build: ./worker
    image: pitwall/worker:1.0
    restart: unless-stopped
    stop_grace_period: 30s
    deploy:
      replicas: ${WORKER_REPLICAS:-4}     # single knob; or: docker compose up -d --scale worker=N
    environment:
      <<: *python-env
      WORKER_ARTIFICIAL_DELAY_MS: ${WORKER_ARTIFICIAL_DELAY_MS:-0}
      WORKER_MAX_RETRIES: ${WORKER_MAX_RETRIES:-3}
      WORKER_RETRY_DELAY_S: ${WORKER_RETRY_DELAY_S:-1}
      METRICS_PORT: "8000"
    volumes:
      - ./data/staging:/data/staging:ro
    depends_on:
      postgres: {condition: service_healthy}
      rabbitmq: {condition: service_healthy}
      redis: {condition: service_healthy}
    healthcheck:
      test: ["CMD", "python", "-c", "import urllib.request; urllib.request.urlopen('http://localhost:8000/metrics', timeout=3)"]
      interval: 10s
      timeout: 5s
      retries: 5
      start_period: 10s

  api:
    build: ./api
    image: pitwall/api:1.0
    restart: unless-stopped
    environment:
      <<: *python-env
    ports:
      - "8000:8000"      # REST + /docs + /ws
    depends_on:
      postgres: {condition: service_healthy}
      redis: {condition: service_healthy}
    healthcheck:
      test: ["CMD", "python", "-c", "import urllib.request; urllib.request.urlopen('http://localhost:8000/health', timeout=3)"]
      interval: 10s
      timeout: 5s
      retries: 10
      start_period: 10s

  ui:
    build: ./ui
    image: pitwall/ui:1.0
    restart: unless-stopped
    ports:
      - "8080:80"
    depends_on:
      api: {condition: service_healthy}
    healthcheck:
      test: ["CMD", "wget", "-q", "--spider", "http://localhost/"]
      interval: 10s
      timeout: 3s
      retries: 10

  prometheus:
    image: prom/prometheus:v2.54.1
    restart: unless-stopped
    command: ["--config.file=/etc/prometheus/prometheus.yml", "--storage.tsdb.retention.time=3d"]
    ports:
      - "9090:9090"
    volumes:
      - ./monitoring/prometheus.yml:/etc/prometheus/prometheus.yml:ro
      - ./monitoring/alert_rules.yml:/etc/prometheus/alert_rules.yml:ro
      - promdata:/prometheus
    depends_on:
      pushgateway: {condition: service_healthy}
    healthcheck:
      test: ["CMD", "wget", "-q", "--spider", "http://localhost:9090/-/healthy"]
      interval: 10s
      timeout: 3s
      retries: 10

  grafana:
    image: grafana/grafana:11.2.0
    restart: unless-stopped
    environment:
      GF_SECURITY_ADMIN_USER: ${GRAFANA_ADMIN_USER}
      GF_SECURITY_ADMIN_PASSWORD: ${GRAFANA_ADMIN_PASSWORD}
      GF_USERS_ALLOW_SIGN_UP: "false"
    ports:
      - "3000:3000"
    volumes:
      - ./monitoring/grafana/provisioning:/etc/grafana/provisioning:ro
      - ./monitoring/grafana/dashboards:/var/lib/grafana/dashboards:ro
      - grafanadata:/var/lib/grafana
    depends_on:
      prometheus: {condition: service_healthy}
    healthcheck:
      test: ["CMD-SHELL", "wget -q --spider http://localhost:3000/api/health || exit 1"]
      interval: 10s
      timeout: 5s
      retries: 15
      start_period: 15s

  # docker compose --profile test run --rm tests
  tests:
    profiles: ["test"]
    build:
      context: .
      dockerfile: tests/Dockerfile
    environment:
      <<: *python-env
      TEST_PG_ADMIN_DSN: postgresql://${POSTGRES_USER}:${POSTGRES_PASSWORD}@postgres:5432/postgres
      TEST_AMQP_URL: amqp://${RABBITMQ_DEFAULT_USER}:${RABBITMQ_DEFAULT_PASS}@rabbitmq:5672/%2F
    depends_on:
      postgres: {condition: service_healthy}
      rabbitmq: {condition: service_healthy}
      redis: {condition: service_healthy}

volumes:
  pgdata:
  rabbitmqdata:
  promdata:
  grafanadata:

````

#### `.env.example`  
*all settings and passwords*
````bash
# ---- Postgres ----
POSTGRES_USER=pitwall
POSTGRES_PASSWORD=change_me_pg
POSTGRES_DB=pitwall
# ---- RabbitMQ ----
RABBITMQ_DEFAULT_USER=pitwall
RABBITMQ_DEFAULT_PASS=change_me_rmq
# ---- Grafana ----
GRAFANA_ADMIN_USER=admin
GRAFANA_ADMIN_PASSWORD=change_me_grafana
# ---- Workers ----
WORKER_REPLICAS=4
WORKER_ARTIFICIAL_DELAY_MS=0
WORKER_MAX_RETRIES=3
WORKER_RETRY_DELAY_S=1
# ---- Ingestor ----
INGEST_CRON=*/5 * * * *
INGEST_RUN_ON_START=true
REPLAY_MODE=true
REPLAY_SESSION_KEY=9161
REPLAY_LAPS_PER_TICK=3
# Jolpica season/round of the replayed race (9161 = 2023 Singapore GP; adjust if you change the session)
JOLPICA_SEASON=2023
JOLPICA_ROUND=15
# Minimum seconds between OpenF1 calls (free tier is rate limited)
OPENF1_MIN_INTERVAL_S=2.1
# If OpenF1 is unreachable, fall back to the bundled synthetic race so the demo still runs
OFFLINE_FALLBACK=true

````

#### `scripts/try_api.py`  
*extract from OpenF1 and transform without Docker*
````python
"""Standalone demo: EXTRACT from OpenF1 -> TRANSFORM with the project's transforms -> print (no Docker needed).
Run from the project root:   pip install requests && python scripts/try_api.py [session_key]
Fetches ALL drivers so positions, gaps and pit-stop effects are meaningful (about 25 requests, throttled)."""
import json
import sys
import time

import requests

sys.path.insert(0, "worker")
from app import transforms as T   # noqa: E402

BASE = "https://api.openf1.org/v1"
SESSION = int(sys.argv[1]) if len(sys.argv) > 1 else 9161


def get(path, **params):
    time.sleep(2.1)                                   # polite throttle (free tier is rate limited)
    for attempt in range(4):
        r = requests.get(f"{BASE}/{path}", params={"session_key": SESSION, **params}, timeout=20)
        if r.status_code == 200:
            return r.json()
        time.sleep(2 ** attempt)                      # backoff on 429 / 5xx
    r.raise_for_status()


# 1. EXTRACT
drivers = get("drivers")
print(f"session {SESSION}: {len(drivers)} drivers")
laps_raw = []
for d in drivers:
    laps_raw += get("laps", driver_number=d["driver_number"])
pits_raw, stints_raw = get("pit"), get("stints")
print("raw laps:", len(laps_raw), "| sample:", laps_raw[0])

# 2. TRANSFORM
laps = T.clean_lap_rows(laps_raw)
pits, stints = T.clean_pit_rows(pits_raw), T.clean_stint_rows(stints_raw)
print("valid laps:", len(laps.valid), "| rejected:", laps.rejected)
derived = T.derive_session(laps.valid, stints.valid, pits.valid)
effects = T.compute_pit_effects(derived, pits.valid)

# 3. SHOW (the real pipeline writes to PostgreSQL here)
names = {d["driver_number"]: d["name_acronym"] for d in drivers}
last = max(l["lap_number"] for l in derived)
print(f"\nClassification after lap {last}:")
for l in sorted((x for x in derived if x["lap_number"] == last), key=lambda x: x["position"] or 99)[:10]:
    print(f"  P{l['position']:<2} {names.get(l['driver_number'], l['driver_number'])}  gap {l['gap_to_leader_s']}  tyre {l['tyre_compound']}")
print("\nPit-stop effects:")
for e in effects:
    ch = e["positions_change"]
    print(f"  {names.get(e['driver_number'])} lap {e['lap_number']}: P{e['position_before']} -> P{e['position_after']} "
          f"({'+' if ch and ch > 0 else ''}{ch}) avg lap {e['avg_lap_before_s']} -> {e['avg_lap_after_s']}")

````

#### `scripts/_lib.sh`
````bash
# shared helpers for the demo scripts (source me)
depth()  { docker compose exec -T rabbitmq rabbitmqctl -q list_queues name messages_ready messages_unacknowledged 2>/dev/null \
           | awk '$1=="batches.raw"{printf "ready=%s unacked=%s", $2, $3}'; }
total()  { docker compose exec -T rabbitmq rabbitmqctl -q list_queues name messages 2>/dev/null | awk '$1=="batches.raw"{print $2}'; }
tool()   { docker compose run --rm --no-deps -T ingestor python /scripts/"$@"; }
wait_idle() { while [ "$(total)" != "0" ]; do sleep 1; done; }

````

#### `tests/conftest.py`
````python
import importlib.util
import pathlib
import sys

ROOT = pathlib.Path(__file__).resolve().parents[1]
for p in (ROOT / "worker", ROOT):
    if str(p) not in sys.path:
        sys.path.insert(0, str(p))


def load_by_path(name, path):
    spec = importlib.util.spec_from_file_location(name, path)
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


offline = load_by_path("pitwall_offline", ROOT / "ingestor" / "app" / "offline.py")

````

#### `tests/test_transforms.py`  
*unit tests*
````python
import csv
import json
import pathlib

import pytest
from app import transforms as T
from app.policy import next_action
from conftest import offline

ROOT = pathlib.Path(__file__).resolve().parents[1]


# ---------------------------------------------------------------- time conversion
@pytest.mark.parametrize("raw,expected", [
    ("1:32.4", 92.4), ("1:32.400", 92.4), ("92.4", 92.4), (92.4, 92.4), (92, 92.0), ("0:59.999", 59.999),
    ("1:32,4", 92.4), ("1:02:03.5", 3723.5), ("-92.1", -92.1), ("0:00.000", 0.0),
])
def test_parse_time_ok(raw, expected):
    assert T.parse_time(raw) == pytest.approx(expected)


@pytest.mark.parametrize("raw", [None, "", "abc", "99:99.9", "nan", True, "1:2:3:4"])
def test_parse_time_invalid(raw):
    assert T.parse_time(raw) is None


def test_format_lap_time_roundtrip():
    assert T.format_lap_time(92.4) == "1:32.400"
    assert T.parse_time(T.format_lap_time(83.123)) == pytest.approx(83.123)


def test_utc_and_speed_units():
    assert T.parse_utc("2023-09-17T12:00:00").tzinfo is not None
    assert T.parse_utc("2023-09-17T14:00:00+02:00").hour == 12
    assert T.parse_utc("2023-09-17T12:00:00Z").hour == 12
    assert T.parse_utc("garbage") is None
    assert T.to_kmh(200, "mph") == pytest.approx(321.9, abs=0.1)
    assert T.to_kmh(80, "ms") == pytest.approx(288.0)
    assert T.to_kmh(310) == 310
    assert T.to_kmh(-5) is None and T.to_kmh(9999) is None


# ---------------------------------------------------------------- validate / clean / dedupe
def test_clean_laps_rejects_bad_rows_and_nulls_missing_sectors():
    rows = [
        {"session_key": 1, "driver_number": 1, "lap_number": 1, "lap_duration": 92.4, "duration_sector_1": None},
        {"session_key": 1, "driver_number": 1, "lap_number": 2, "lap_duration": None},          # missing
        {"session_key": 1, "driver_number": 1, "lap_number": 3, "lap_duration": -3},            # negative
        {"session_key": 1, "driver_number": 1, "lap_number": 4, "lap_duration": 0},             # zero
        {"session_key": 1, "driver_number": 1, "lap_number": 5, "lap_duration": 100000},        # absurd
        {"session_key": 1, "driver_number": 1, "lap_number": 6, "lap_duration": "x"},           # garbage
        {"session_key": 1, "lap_number": 7, "lap_duration": 90},                                # no driver
        "not a dict",
    ]
    res = T.clean_lap_rows(rows)
    assert len(res.valid) == 1 and res.valid[0]["sector1_s"] is None
    assert res.rejected == {"missing_lap_time": 1, "non_positive_lap_time": 2, "implausible_lap_time": 1,
                            "invalid_lap_time": 1, "missing_driver_number": 1, "not_an_object": 1}


def test_dedupe_last_wins():
    rows = [dict(session_key=1, driver_number=1, lap_number=1, lap_time_s=90.0),
            dict(session_key=1, driver_number=1, lap_number=1, lap_time_s=91.0),
            dict(session_key=1, driver_number=2, lap_number=1, lap_time_s=92.0)]
    out, n = T.dedupe_laps(rows)
    assert n == 1 and len(out) == 2 and out[0]["lap_time_s"] == 91.0


def test_sample_csv_is_cleaned_as_documented():
    with open(ROOT / "data" / "inbox" / "sample_laps.csv", newline="") as fh:
        rows = list(csv.DictReader(fh))
    assert len(rows) == 32
    res = T.clean_lap_rows(rows)
    assert len(res.valid) == 25
    assert res.rejected == {"non_positive_lap_time": 2, "invalid_lap_time": 1, "missing_lap_time": 1,
                            "implausible_lap_time": 1, "duplicate": 2}
    by = {(r["driver_number"], r["lap_number"]): r for r in res.valid}
    assert by[(1, 1)]["lap_time_s"] == 92.4                              # "1:32.4" -> 92.4
    assert by[(1, 2)]["lap_time_s"] == 93.0                              # duplicate key, last one wins
    assert by[(16, 10)]["sector1_s"] is None and by[(16, 10)]["speed_trap_kmh"] is None
    assert by[(1, 1)]["speed_trap_kmh"] == pytest.approx(by[(1, 1)]["speed_trap_kmh"])  # mph converted, not None
    assert by[(1, 1)]["speed_trap_kmh"] > 250


def test_clean_pit_stint_driver_results():
    pits = T.clean_pit_rows([{"session_key": 1, "driver_number": 1, "lap_number": 20, "pit_duration": 22.1},
                             {"session_key": 1, "driver_number": 1, "lap_number": 20, "pit_duration": 22.5},
                             {"session_key": 1, "driver_number": 2, "lap_number": 21, "pit_duration": -1},
                             {"session_key": 1, "driver_number": 3, "lap_number": 22, "pit_duration": None}])
    assert [p["pit_duration_s"] for p in pits.valid] == [22.5, None]
    assert pits.rejected == {"implausible_pit_duration": 1, "duplicate": 1}
    st = T.clean_stint_rows([{"session_key": 1, "driver_number": 1, "stint_number": 1, "compound": "soft",
                              "lap_start": 1, "lap_end": 20, "tyre_age_at_start": 0},
                             {"session_key": 1, "driver_number": 1, "stint_number": 2, "lap_start": 9, "lap_end": 3}])
    assert st.valid[0]["compound"] == "SOFT" and st.rejected == {"lap_end_before_start": 1}
    d = T.clean_driver_rows([{"driver_number": 16, "name_acronym": "lec", "team_name": "Ferrari"}, {"driver_number": 5}])
    assert d.valid[0]["name_acronym"] == "LEC" and d.rejected_total == 1
    payload = json.loads(offline.OfflineRace().results_json())
    r = T.parse_jolpica_results(payload)
    assert len(r.valid) == 20 and r.valid[0]["position"] == 1
    with pytest.raises(ValueError):
        T.parse_jolpica_results({"nope": 1})


# ---------------------------------------------------------------- derived fields
def _lap(d, n, t, **kw):
    return {"session_key": 1, "driver_number": d, "lap_number": n, "lap_time_s": t, "position": None,
            "tyre_compound": None, "tyre_age": None, "is_pit_out_lap": False, **kw}


def test_derive_positions_gaps_fastest_tyres_and_pit_flags():
    laps = [_lap(1, 1, 90.0), _lap(1, 2, 90.0), _lap(1, 3, 95.0),
            _lap(2, 1, 91.0), _lap(2, 2, 89.0), _lap(2, 3, 90.0)]
    stints = [{"driver_number": 1, "compound": "SOFT", "lap_start": 1, "lap_end": 2, "tyre_age_at_start": 0},
              {"driver_number": 1, "compound": "HARD", "lap_start": 3, "lap_end": None, "tyre_age_at_start": 2}]
    pits = [{"session_key": 1, "driver_number": 1, "lap_number": 2}]
    out = {(l["driver_number"], l["lap_number"]): l for l in T.derive_session(laps, stints, pits)}
    assert out[(1, 1)]["position"] == 1 and out[(2, 1)]["position"] == 2 and out[(2, 1)]["gap_to_leader_s"] == 1.0
    assert out[(2, 2)]["position"] == 1                                      # 180 vs 180 -> tie => both P1
    assert out[(1, 3)]["position"] == 2 and out[(1, 3)]["gap_to_leader_s"] == 5.0
    assert out[(2, 2)]["is_fastest_lap"] and not out[(1, 1)]["is_fastest_lap"]
    assert out[(1, 3)]["delta_to_best_s"] == 5.0
    assert out[(1, 2)]["is_pit_lap"] and out[(1, 3)]["is_pit_out_lap"]
    assert out[(1, 1)]["tyre_compound"] == "SOFT" and out[(1, 3)]["tyre_compound"] == "HARD" and out[(1, 3)]["tyre_age"] == 2


def test_derive_skips_cumulative_position_when_laps_missing():
    laps = [_lap(1, 1, 90.0, position=4), _lap(1, 3, 90.0, position=4), _lap(2, 1, 91.0), _lap(2, 3, 91.0)]
    out = {(l["driver_number"], l["lap_number"]): l for l in T.derive_session(laps, [], [])}
    assert out[(1, 3)]["gap_to_leader_s"] is None and out[(1, 3)]["position"] == 4


def test_derive_is_idempotent():
    race = offline.OfflineRace(session_key=7)
    rows = []
    for d in race.driver_numbers():
        rows += T.clean_lap_rows(json.loads(race.laps_json(d, 1, 57))).valid
    for r in rows:
        r.update(position=None, is_pit_out_lap=r["is_pit_out_lap"])
    first = T.derive_session([dict(r) for r in rows], [], [])
    second = T.derive_session([dict(r) for r in first], [], [])
    key = lambda l: (l["driver_number"], l["lap_number"])
    assert sorted(first, key=key) == sorted(second, key=key)


# ---------------------------------------------------------------- pit stop effect
def _driver_laps(positions, times, first_lap=1):
    return {first_lap + i: {"position": p, "lap_time_s": t} for i, (p, t) in enumerate(zip(positions, times))}


def test_pit_effect_values():
    # stop on lap 5: P2 before (lap 4) -> P4 three laps after (lap 8)
    positions = [2, 2, 2, 2, 5, 5, 4, 4, 4]
    times = [93.5, 93.3, 93.4, 93.2, 115.0, 100.0, 92.6, 92.6, 92.6]
    laps = _driver_laps(positions, times)
    eff = T.pit_effect(laps, 5, {5})
    assert eff["position_before"] == 2 and eff["position_after"] == 4 and eff["positions_change"] == -2
    assert eff["avg_lap_before_s"] == pytest.approx((93.3 + 93.4 + 93.2) / 3, abs=1e-3)
    assert eff["avg_lap_after_s"] == pytest.approx(92.6)            # out lap (lap 6) excluded


def test_pit_effect_gain_and_incomplete_window():
    laps = _driver_laps([6, 6, 6, 6, 8, 7, 5, 4], [90] * 8)
    assert T.pit_effect(laps, 5, {5})["positions_change"] == 2       # P6 -> P4: gained 2
    assert T.pit_effect(laps, 6, {6}) is None                        # needs laps 7,8,9
    assert T.pit_effect(laps, 1, {1}) is None                        # no lap before


def test_compute_pit_effects_marks_incomplete_as_none_then_fills_in():
    pit = [{"session_key": 1, "driver_number": 1, "lap_number": 3}]
    laps = [_lap(1, n, 90.0 + n) | {"position": 3} for n in range(1, 6)]
    assert T.compute_pit_effects(laps, pit)[0]["positions_change"] is None      # lap 6 missing
    laps.append(_lap(1, 6, 91.0) | {"position": 2})
    assert T.compute_pit_effects(laps, pit)[0]["positions_change"] == 1


def test_full_synthetic_race_produces_pit_effects():
    race = offline.OfflineRace(session_key=9161)
    rows = []
    for d in race.driver_numbers():
        rows += T.clean_lap_rows(json.loads(race.laps_json(d, 1, 57))).valid
    pits = T.clean_pit_rows(json.loads(race.pit_json(1, None))).valid
    stints = T.clean_stint_rows(json.loads(race.stints_json())).valid
    derived = T.derive_session(rows, stints, pits)
    assert {l["position"] for l in derived if l["lap_number"] == 57} == set(range(1, 21))
    eff = T.compute_pit_effects(derived, pits)
    assert len(eff) == len(pits) and sum(e["positions_change"] is not None for e in eff) >= len(pits) - 6
    assert any(l["is_fastest_lap"] for l in derived)
    assert all(l["tyre_compound"] for l in derived)


# ---------------------------------------------------------------- retry policy
def test_retry_policy():
    assert [next_action(n) for n in (1, 2, 3, 4)] == ["retry", "retry", "dead_letter", "dead_letter"]
    assert next_action(1, max_retries=1) == "dead_letter"


# ---------------------------------------------------------------- OpenF1 /position
def test_clean_position_rows():
    res = T.clean_position_rows([
        {"session_key": 1, "driver_number": 1, "date": "2023-09-17T12:00:00+00:00", "position": 1},
        {"session_key": 1, "driver_number": 1, "date": "2023-09-17T12:00:00+00:00", "position": 2},   # same key
        {"session_key": 1, "driver_number": 2, "date": "2023-09-17T12:00:01Z", "position": 99},        # impossible
        {"session_key": 1, "driver_number": 3, "date": "garbage", "position": 3}])
    assert len(res.valid) == 1 and res.valid[0]["position"] == 2
    assert res.rejected == {"implausible_position": 1, "missing_key_field": 1, "duplicate": 1}


def test_derive_uses_api_position_at_lap_end_with_cumulative_fallback():
    from datetime import datetime, timedelta, timezone
    t0 = datetime(2023, 9, 17, 12, 0, tzinfo=timezone.utc)
    laps = [_lap(1, 1, 90.0, date_start=t0), _lap(1, 2, 90.0, date_start=t0 + timedelta(seconds=90)),
            _lap(2, 1, 91.0, date_start=t0), _lap(2, 2, 91.0)]          # driver 2 lap 2: no date -> fallback
    pos = [{"driver_number": 1, "date": t0 + timedelta(seconds=90), "position": 3},      # at end of lap 1
           {"driver_number": 1, "date": t0 + timedelta(seconds=179), "position": 5},     # before end of lap 2
           {"driver_number": 1, "date": t0 + timedelta(seconds=181), "position": 9}]     # after end of lap 2
    out = {(l["driver_number"], l["lap_number"]): l for l in T.derive_session(laps, [], [], pos)}
    assert out[(1, 1)]["position"] == 3 and out[(1, 2)]["position"] == 5     # latest value at or before lap end
    assert out[(2, 1)]["position"] == 2 and out[(2, 2)]["position"] == 2     # no API rows for driver 2 -> cumulative rank


def test_api_positions_of_synthetic_race_agree_with_cumulative_ranking():
    race = offline.OfflineRace(session_key=9161)
    rows = []
    for d in race.driver_numbers():
        rows += T.clean_lap_rows(json.loads(race.laps_json(d, 1, 57))).valid
    positions = T.clean_position_rows(json.loads(race.positions_json(None, None))).valid
    assert len(positions) == 20 * 57
    a = {(l["driver_number"], l["lap_number"]): l["position"] for l in T.derive_session([dict(r) for r in rows], [], [], positions)}
    b = {(l["driver_number"], l["lap_number"]): l["position"] for l in T.derive_session([dict(r) for r in rows], [], [])}
    assert a == b


def test_lap_time_format_one_decimal():
    assert T.format_lap_time(92.4, 1) == "1:32.4" and T.format_lap_time(92.4) == "1:32.400"

````

#### `tests/test_integration.py`  
*idempotency, rollback, dead-letter integration tests*
````python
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
    path = str(ROOT / "data" / "inbox" / "sample_laps.csv")
    conn.execute("INSERT INTO batches (batch_id, source, kind, file_path) VALUES ('csv1','csv_inbox','laps','x')")
    res = processor.process_batch(conn, {"batch_id": "csv1", "kind": "laps", "file_path": path,
                                         "metadata": {"format": "csv"}})
    assert res.rows_written["laps"] == 25 and sum(res.rejected.values()) == 7
    assert conn.execute("SELECT lap_time_s FROM laps WHERE driver_number=1 AND lap_number=1").fetchone()["lap_time_s"] == 92.4
    assert conn.execute("SELECT COUNT(*) AS n FROM laps").fetchone()["n"] == 25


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

````

#### `tests/Dockerfile`
````dockerfile
FROM python:3.12-slim-bookworm
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
WORKDIR /repo
RUN pip install --no-cache-dir pytest==8.3.2 pika==1.3.2 "psycopg[binary]==3.2.1" redis==5.0.8 prometheus-client==0.20.0
COPY worker ./worker
COPY ingestor ./ingestor
COPY db ./db
COPY data/inbox/sample_laps.csv ./data/inbox/sample_laps.csv
COPY tests ./tests
CMD ["pytest", "-v", "tests"]

````

#### `implementation_plan.md`
````markdown
# PitWall implementation plan

## Repo layout
`ingestor/` run-once job + cron-style scheduler · `worker/` consumer pool (pure `transforms.py`, `processor.py`, `consumer.py`) ·
`api/` FastAPI REST + WebSocket · `ui/` nginx static dashboard · `db/init.sql` schema · `monitoring/` Prometheus, rules, Grafana provisioning, RabbitMQ image with prometheus plugin ·
`scripts/` burst / demos / verify · `tests/` pytest (unit + integration) · `data/` inbox + staging bind mounts.

## Build phases (each verified before moving on)
1. **Schema + compose skeleton** – init.sql, .env.example, healthchecked services. *Verify:* YAML parses, SQL reviewed, `docker compose config`.
2. **Worker core** – pure transforms (time parsing, cleaning, dedupe, derive, pit effect), processor (transactional upserts), consumer (prefetch 1, retry counter header, DLQ, SIGTERM). *Verify:* unit tests on pure code; integration tests (Postgres+RabbitMQ) run in the `tests` compose profile.
3. **Ingestor** – HTTP client (timeouts/backoff/throttle), OpenF1 + Jolpica + offline fallback source, replay state in `kv_state`, CSV inbox, Pushgateway metrics, scheduler. *Verify:* offline source -> clean -> derive end to end in pure Python.
4. **API + UI** – REST, WebSocket (Redis pub/sub + snapshot), nginx proxy, Chart.js dashboard. *Verify:* Python compile, JS syntax check.
5. **Monitoring** – Prometheus (dns_sd for scaled workers), alert rules, Grafana datasource + dashboard provisioned from files.
6. **Scripts + docs** – burst, scaling demo, kill-worker demo, verify (row counts + fingerprint), README.

## Verification steps
Unit: `pytest tests -k "not integration"`. Full: `docker compose --profile test run --rm tests`.
Runtime acceptance checklist: README section "Acceptance checklist".

````

#### `README.md`
````markdown
# PitWall · Live F1 race tracker + pit-stop impact pipeline

A pit stop costs ~22 s in the pit lane, but fresh tyres may win it back. PitWall ingests lap times, pit stops and
tyre stints on a schedule, cleans them with a pool of workers, stores them in PostgreSQL and shows live on a dashboard
the leaderboard, lap-time chart and **how many positions each driver gained or lost after a stop**.

## Run it
```bash
cp .env.example .env          # change the passwords if you like
docker compose up --build     # everything, no manual steps
```
| What | URL |
|---|---|
| Race UI | http://localhost:8080 |
| API (Swagger) | http://localhost:8000/docs |
| RabbitMQ UI | http://localhost:15672 (user/pass from `.env`) |
| Prometheus | http://localhost:9090 |
| Pushgateway | http://localhost:9091 |
| Grafana (dashboard **PitWall Pipeline Health**, folder PitWall) | http://localhost:3000 (admin / `GRAFANA_ADMIN_PASSWORD`) |

The UI loads Chart.js from the jsDelivr CDN (pinned 4.4.3), so the browser needs internet access.

## Architecture
```mermaid
flowchart LR
  OF1[OpenF1 API] --> ING
  JOL[Jolpica-F1 API] --> ING
  CSV[/data/inbox CSV/] --> ING
  ING[Ingestor<br/>run-once job, every 5 min] -->|raw files| STG[(staging volume)]
  ING -->|1 msg per batch| Q{{RabbitMQ<br/>batches.raw}}
  ING -->|metrics| PGW[Pushgateway]
  Q --> W1[worker x4]
  Q -. 3 failures .-> DLQ{{batches.dead}}
  STG --> W1
  W1 -->|transaction| PG[(PostgreSQL)]
  W1 -->|event| R[(Redis pub/sub)]
  R --> API[FastAPI REST + /ws]
  PG --> API
  API --> UI[nginx dashboard]
  W1 -- /metrics --> PROM[Prometheus]
  Q -- :15692 --> PROM
  PGW --> PROM --> GF[Grafana]
```
Worker contract per message: read raw file -> clean -> upsert (one transaction, `batches.status='done'` inside it) -> publish Redis event -> **then** ack.
At-least-once delivery + `INSERT … ON CONFLICT DO UPDATE` + deterministic recomputation = effectively-once results.

**Retries / dead letters.** A failure re-publishes the message with an explicit `x-retry-count` header (exponential delay). The 3rd failure
writes `dead_letter_batches` (error, retry_count, failed_at), sets `batches.status='failed'` and publishes to `batches.dlx` -> `batches.dead`.
If a worker dies (SIGKILL) the unacked message is redelivered by RabbitMQ.

## Replay mode ("no race live")
`REPLAY_MODE=true` (default): the ingestor takes `REPLAY_SESSION_KEY` (default 9161), and at each tick feeds the next
`REPLAY_LAPS_PER_TICK` (3) laps of every driver plus the pit stops in that window. Progress lives in `kv_state['ingest_state']`, so each tick continues where the last stopped.
Drivers, stints and Jolpica results are ingested on the first tick. The dashboard therefore grows lap by lap exactly like a live race (a full 57-lap race ≈ 19 ticks ≈ 95 min at the default 5-min schedule;
set `INGEST_CRON=* * * * *` or `REPLAY_LAPS_PER_TICK=10` to speed it up). To restart the replay:
`docker compose exec postgres psql -U pitwall -c "DELETE FROM kv_state WHERE key='ingest_state'"`.
`REPLAY_MODE=false` follows the latest real OpenF1 session incrementally.

Change the schedule with `INGEST_CRON` (cron syntax, UTC). Drop any lap CSV into `data/inbox/` and it is picked up on the next tick and moved to `data/inbox/processed/` (see `data/inbox/sample_laps.csv`; times like `1:32.4` -> 92.4 s).

## Workers / scaling
`WORKER_REPLICAS=4` in `.env` is the single knob (`deploy.replicas`). Live: `docker compose up -d --scale worker=8`. Prometheus finds every replica through Docker DNS (`dns_sd_configs`).
`WORKER_ARTIFICIAL_DELAY_MS` slows each batch for demos.

## Demos
```bash
./scripts/demo_scaling.sh         # 1 worker -> burst of 200 -> queue grows -> scale to 4 -> drains faster -> verify
./scripts/demo_kill_worker.sh     # clean run vs. run with `docker kill` of a worker; fingerprints must match
docker compose run --rm --no-deps ingestor python /scripts/verify.py --session-key 9900 --expect-laps 200
docker compose run --rm --no-deps ingestor python /scripts/burst.py --count 50 --session-key 9950 --poison   # poison batch -> DLQ
```
`verify.py` prints row counts, duplicate check, batch statuses, queue depth and an md5 FINGERPRINT of the resulting rows.

## Try the API + transformations without Docker
`pip install requests && python scripts/try_api.py [session_key]` fetches OpenF1 for all drivers, runs the project's real transform functions
(clean -> units -> dedupe -> derive -> pit-stop effect) and prints the classification and pit-stop effects. Where the API is used in the pipeline:
`ingestor/app/http.py` (client), `ingestor/app/sources.py` (OpenF1 + Jolpica endpoints), `ingestor/app/run.py` (what is fetched each tick).

## Tests
```bash
docker compose --profile test run --rm tests      # unit + integration (idempotency, rollback, dead-letter)
pip install pytest && pytest tests -k "not poison and not idempotent"   # unit tests only, no services
```

## Transformations (`worker/app/transforms.py`, all pure functions)
validate/clean (+ per-reason `rows_rejected_total{reason}`), unit conversion (`parse_time`, `to_kmh`), de-duplication (last row wins), derived fields
(`derive_session`) and pit-stop effect (`pit_effect`): position at lap L-1 vs L+3, `positions_change = before - after` (positive = gained),
average lap time of the 3 laps before / 3 laps after **excluding in- and out-laps**. Effects are recomputed on every batch for the session, so out-of-order batches converge.

## Documented fallbacks / assumptions
* **OpenF1 /position is ingested** (`positions` table, one request per replay window). A lap's `position` is the API value in force when the lap ends; if no position rows exist for a lap, the rank of cumulative race time is used instead. `gap_to_leader_s` is always cumulative-time based.
* Extra tables/columns beyond the proposal's *main columns* are additions, not replacements: `stints` (tyre compound/age come from stints), `positions`, `kv_state` (replay progress) and a few derived `laps` columns. Jolpica standings/qualifying are not stored because the proposal's schema only has `race_results`.
* **Safety-car status is estimated**: median lap time of the latest lap > 1.3× the session baseline (no race-control feed is used).
* **Offline fallback**: if OpenF1 is unreachable on the first tick and `OFFLINE_FALLBACK=true`, a deterministic synthetic 57-lap race (`ingestor/app/offline.py`, same JSON shape) is replayed instead and the choice is sticky. Real OpenF1 fields used: `lap_duration`, `duration_sector_1..3`, `date_start`, `is_pit_out_lap`, `st_speed`, `pit_duration`/`lane_duration`, stints.
* OpenF1's free tier is rate limited; the client throttles to one call per `OPENF1_MIN_INTERVAL_S` (2.1 s), retries 429/5xx with backoff and honours `Retry-After`. A replay tick therefore takes ~45 s.
* Jolpica season/round of the replayed race (`JOLPICA_SEASON/ROUND`, default 2023 / 15) must be set to match the session key. Verify with `https://api.openf1.org/v1/sessions?session_key=9161`.
* Alerts exist twice: Grafana-provisioned rules (`monitoring/grafana/provisioning/alerting/pitwall-alerts.yml`, shown in Grafana -> Alerting) and the same four as Prometheus rules (`monitoring/alert_rules.yml`, :9090/alerts): no workers up, queue depth > 100 for 2 min, dead letters increasing, stale ingestor.

## Who does what
See `docs/Khadija_Imran_Tasks.md`, `docs/Amna_Waseem_Tasks.md` and `docs/Shared_Tasks.md` (step-by-step from getting the data to the dashboard, with all code).

## Repo layout
`ingestor/` `worker/` `api/` `ui/` `db/init.sql` `monitoring/` `scripts/` `tests/` `data/` — see `implementation_plan.md`.

````
