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
