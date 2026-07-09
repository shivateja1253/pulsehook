"""HTTP-level smoke test: exercises the real FastAPI routes in-process
(no live server, no live Postgres) using an ASGI transport + SQLite."""
import asyncio
import os

import tempfile
_tmp_db = tempfile.NamedTemporaryFile(suffix=".db", delete=False)
os.environ["DATABASE_URL"] = f"sqlite+aiosqlite:///{_tmp_db.name}"

import httpx

from app.database import init_db
from app.main import app


async def main():
    await init_db()

    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        r = await client.get("/health")
        assert r.status_code == 200, r.text
        print("[1] GET /health ->", r.json())

        r = await client.post(
            "/subscriptions",
            json={"target_url": "https://example.com/hook", "event_types": "order.created"},
        )
        assert r.status_code == 201, r.text
        sub = r.json()
        print("[2] POST /subscriptions ->", {k: v for k, v in sub.items() if k != "secret"})

        r = await client.post(
            "/events",
            json={
                "event_type": "order.created",
                "payload": {"order_id": 1},
                "idempotency_key": "http-test-1",
            },
        )
        assert r.status_code == 201, r.text
        event = r.json()
        print("[3] POST /events ->", event)

        # Resubmitting the same idempotency key must not create a second event
        r2 = await client.post(
            "/events",
            json={
                "event_type": "order.created",
                "payload": {"order_id": 1},
                "idempotency_key": "http-test-1",
            },
        )
        assert r2.status_code == 201
        assert r2.json()["id"] == event["id"], "idempotency violated over HTTP!"
        print("[4] Duplicate submission returned the same event id — idempotency holds over HTTP")

        r = await client.get(f"/events/{event['id']}/deliveries")
        assert r.status_code == 200, r.text
        deliveries = r.json()
        assert len(deliveries) == 1
        print("[5] GET /events/{id}/deliveries ->", deliveries)

        r = await client.post(f"/deliveries/{deliveries[0]['id']}/replay")
        assert r.status_code == 200, r.text
        print("[6] POST /deliveries/{id}/replay ->", r.json()["status"])

    print("\nALL HTTP CHECKS PASSED")


asyncio.run(main())
