# PulseHook — Reliable Webhook Delivery System

A backend service for reliably delivering events to subscriber-registered webhook
endpoints, with automatic retries, exponential backoff, a dead-letter queue for
permanently failing deliveries, HMAC-signed payloads, and idempotent event ingestion.

Built with **Python**, **FastAPI**, **PostgreSQL**, **SQLAlchemy (async)**, and
**Docker** — the kind of at-least-once delivery problem behind systems like
Stripe webhooks, Svix, and Hookdeck.

## Core capabilities

- **Asynchronous delivery worker** — polls the database for due deliveries and
  dispatches them concurrently via `httpx.AsyncClient`, without blocking the API.
- **Exponential backoff with a cap** — failed deliveries are retried on an
  increasing schedule (`2s, 4s, 8s, ... up to 300s`) instead of hammering a
  struggling subscriber.
- **Dead-letter queue** — after `MAX_DELIVERY_ATTEMPTS`, a delivery is marked
  `dead_letter` instead of retrying forever, and can be manually replayed.
- **HMAC-SHA256 signed payloads** — every webhook call includes an
  `X-PulseHook-Signature` header (`t=<timestamp>,v1=<hmac>`), so subscribers can
  verify authenticity and reject replayed requests.
- **Idempotent event ingestion** — `POST /events` takes a caller-supplied
  `idempotency_key`; resubmitting the same key returns the original event
  instead of creating a duplicate fan-out.
- **REST API** — subscription management, event ingestion, delivery history,
  and manual replay, all exposed over a versioned FastAPI REST API.

## Architecture

```
Client -> POST /events -> fan_out_event() -> Delivery rows (1 per matching subscription)
                                                    |
                                     async worker polls "due" deliveries
                                                    |
                              httpx.AsyncClient POST to subscriber.target_url
                                          (HMAC-signed body)
                                       /                        \
                              2xx response                  non-2xx / error
                                    |                              |
                              SUCCEEDED                  backoff + retry, or
                                                          DEAD_LETTER after max attempts
```

## Running locally

```bash
docker compose up --build
```

The API is then available at `http://localhost:8000` (interactive docs at
`http://localhost:8000/docs`).

## Dashboard

A single-page dashboard is served directly by the API at
`http://localhost:8000/dashboard` — no separate frontend build or server.
It lets you register subscriptions, fire test events, watch deliveries update
live (polls every 3s), and manually replay failed/dead-lettered deliveries.

CORS is currently wide open (`allow_origins=["*"]`) since this is a local/demo
setup — tighten this in `app/main.py` before deploying anywhere public.


## API reference

| Method | Path                              | Description                          |
|--------|-----------------------------------|---------------------------------------|
| POST   | `/subscriptions`                  | Register a webhook endpoint           |
| GET    | `/subscriptions`                  | List registered subscriptions         |
| POST   | `/events`                         | Submit an event for fan-out delivery  |
| GET    | `/events/{event_id}/deliveries`   | View delivery attempts for an event   |
| GET    | `/deliveries?status=`             | List/filter deliveries                |
| POST   | `/deliveries/{id}/replay`         | Manually retry a delivery             |
| GET    | `/health`                         | Health check                          |

### Example: register a subscription

```bash
curl -X POST http://localhost:8000/subscriptions \
  -H "Content-Type: application/json" \
  -d '{"target_url": "https://example.com/webhooks/pulsehook", "event_types": "order.created"}'
```

### Example: submit an event

```bash
curl -X POST http://localhost:8000/events \
  -H "Content-Type: application/json" \
  -d '{"event_type": "order.created", "payload": {"order_id": 123}, "idempotency_key": "order-123-created"}'
```

### Verifying the signature (subscriber side)

```python
from app.security import verify_signature

is_valid = verify_signature(secret, request_body_bytes, request.headers["X-PulseHook-Signature"])
```

## Tech stack / keywords

Python · FastAPI · PostgreSQL · SQLAlchemy (async) · asyncpg · Docker ·
REST API · Webhooks · Event-Driven Architecture · Asynchronous Processing ·
Exponential Backoff · Dead-Letter Queue · Idempotency · HMAC-SHA256 Signing ·
At-Least-Once Delivery · Distributed Systems · Fault Tolerance
