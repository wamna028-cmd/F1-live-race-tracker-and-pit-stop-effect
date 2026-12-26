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
REPLAY_RESET_ON_START = _b("REPLAY_RESET_ON_START", "true")
REPLAY_SESSION_KEY = int(os.getenv("REPLAY_SESSION_KEY", "9161"))
REPLAY_LAPS_PER_TICK = int(os.getenv("REPLAY_LAPS_PER_TICK", "3"))
# Download the whole race once and answer every tick from disk (needed for a replay faster than the API rate limit)
REPLAY_CACHE = _b("REPLAY_CACHE", "true")
JOLPICA_SEASON = int(os.getenv("JOLPICA_SEASON", "2023"))
JOLPICA_ROUND = int(os.getenv("JOLPICA_ROUND", "15"))
OFFLINE_FALLBACK = _b("OFFLINE_FALLBACK", "true")
FORCE_OFFLINE = _b("FORCE_OFFLINE", "false")

STAGING_DIR = os.getenv("STAGING_DIR", "/data/staging")
INBOX_DIR = os.getenv("INBOX_DIR", "/data/inbox")
