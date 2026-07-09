import os

# --- Core settings for the PulseHook reliable webhook delivery system ---

DATABASE_URL = os.getenv(
    "DATABASE_URL",
    "postgresql+asyncpg://pulsehook:pulsehook@db:5432/pulsehook",
)

# Retry / backoff configuration for the async delivery worker
MAX_DELIVERY_ATTEMPTS = int(os.getenv("MAX_DELIVERY_ATTEMPTS", "6"))
BASE_BACKOFF_SECONDS = float(os.getenv("BASE_BACKOFF_SECONDS", "2"))
MAX_BACKOFF_SECONDS = float(os.getenv("MAX_BACKOFF_SECONDS", "300"))

# How often the worker polls the database for pending deliveries (seconds)
WORKER_POLL_INTERVAL = float(os.getenv("WORKER_POLL_INTERVAL", "2"))

# HTTP timeout when calling a subscriber's webhook URL (seconds)
DELIVERY_TIMEOUT_SECONDS = float(os.getenv("DELIVERY_TIMEOUT_SECONDS", "5"))
