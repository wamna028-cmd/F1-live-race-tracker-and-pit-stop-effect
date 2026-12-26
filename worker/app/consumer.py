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
