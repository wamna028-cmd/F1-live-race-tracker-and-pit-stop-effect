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
