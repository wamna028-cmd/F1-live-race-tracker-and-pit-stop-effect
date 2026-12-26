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
