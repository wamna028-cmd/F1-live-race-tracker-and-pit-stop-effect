# PitWall · Live F1 race tracker + pit-stop impact pipeline

A pit stop costs ~22 s in the pit lane, but fresh tyres may win it back. PitWall ingests lap times, pit stops and
tyre stints on a schedule, cleans them with a pool of workers, stores them in PostgreSQL and shows live on a dashboard
the leaderboard, lap-time chart and **how many positions each driver gained or lost after a stop**.

## Run it
```bash
cp .env.example .env          # change the passwords before any real deployment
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
![PitWall architecture](docs/architecture.png)

(`python scripts/make_architecture_diagram.py` redraws the picture; the same flow as text:)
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

## Backup CSV of the latest race (Abu Dhabi GP 2026, round 23, 58 laps)
**Included:** `data/backup/abu_dhabi_gp_2026_reconstructed.csv` (copy in `data/inbox/`, ingested automatically). Official results are real (winner time, gaps, order, VER passing PIA on lap 57);
individual lap times are SIMULATED to reproduce them - see `data/backup/README.md`. Regenerate: `python scripts/make_abu_dhabi_backup.py`. View it: http://localhost:8080/?session_key=99023
**Real lap data:** `python scripts/export_csv.py` downloads it from OpenF1 and writes `data/backup/abu_dhabi_2026.csv` (permanent copy) and `data/inbox/abu_dhabi_2026.csv`
(the ingestor picks it up on its next tick). It prints the `.env` lines (REPLAY_SESSION_KEY, JOLPICA_SEASON=2026, JOLPICA_ROUND=23) to replay the same race live-style.
`python scripts/export_csv.py --selftest` checks the CSV format offline.

## Data quality: rejected rows
Every cleaning rule counts its rejections per reason (Prometheus `rows_rejected_total{reason}`, Grafana panel *Rejected rows by reason*).
In addition the worker keeps a **sample of the raw rejected rows** (at most 20 per batch, same transaction as the batch) in table `rejected_rows`
(`batch_id, kind, reason, raw_row JSONB`), so you can see *why* a row was dropped. Duplicates are only counted, they are not sampled.
`GET /api/rejected` (optional `?reason=implausible_lap_time`) shows the summary and the latest samples.
> Existing database volume? `db/init.sql` only runs on the first start: use `docker compose down -v` once, or run the `CREATE TABLE rejected_rows ...` statement from `db/init.sql` manually.

## Pit strategy analysis
`GET /api/pit-analysis` answers the proposal's question *"does a pit stop pay off?"*: stops grouped by the **tyre fitted** (compound of the out lap) with
average positions gained, gained/lost counts, average pit-lane time and average lap-time change (after minus before; negative = faster). It also gives the
net positions per driver. The dashboard shows it as the card *Pit strategy*.

## Acceptance checklist (run once before the demo/submission)
- [ ] `cp .env.example .env && docker compose up --build` starts without manual steps; every container is healthy (`docker compose ps`).
- [ ] http://localhost:8080 shows the leaderboard and, after a few ticks (or with `INGEST_CRON=* * * * *`), lap chart, pit-stop effect and the *Pit strategy* card.
- [ ] Grafana (:3000) loads *PitWall Pipeline Health* automatically; Prometheus (:9090/targets) shows workers, rabbitmq and pushgateway as UP.
- [ ] `./scripts/demo_scaling.sh`: queue grows with 1 worker, drains faster with 4 (screenshot the Grafana queue-depth panel).
- [ ] `./scripts/demo_kill_worker.sh`: fingerprint of the clean run equals the run with a killed worker (no lap data lost).
- [ ] `burst.py --poison`: poison batch lands in `dead_letter_batches` after 3 failures; Grafana dead-letter counter goes up and the alert fires.
- [ ] Drop `data/inbox/sample_laps.csv` again: rows are rejected (see `GET /api/rejected`), valid laps are upserted, re-running changes nothing (idempotent).
- [ ] `docker compose --profile test run --rm tests` is green.

## Differences from the proposal (on purpose)
| Proposal | Implementation | Why |
|---|---|---|
| Pit effect = average of the 3 laps before/after | in-laps and out-laps are excluded from the averages | they are 20+ s slower and would hide the tyre effect |
| 6 tables | + `stints`, `positions`, `kv_state`, `rejected_rows` | tyre data comes from stints, replay progress and rejected samples need a place |
| Jolpica: results, standings, qualifying | only race results are stored | the proposal schema has only `race_results` |
| Safety car alert | estimated from lap times (no race-control feed) | OpenF1 race-control is not ingested yet (future work) |
| Real lap data for the CSV | `abu_dhabi_gp_2026_reconstructed.csv` has simulated lap times (official results are real) | see `data/backup/README.md`; `scripts/export_csv.py` downloads the real laps |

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
