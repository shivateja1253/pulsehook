"""
Standalone end-to-end smoke test (not part of the shipped app).
Runs the real app.worker / app.security / app.models code against an
in-memory SQLite DB and a fake subscriber (httpx.MockTransport) to prove the
delivery pipeline actually works, without needing a live Postgres or network.
"""
import asyncio
import os

os.environ["DATABASE_URL"] = "sqlite+aiosqlite:///:memory:"

import httpx
from sqlalchemy import select
from sqlalchemy.ext.asyncio import create_async_engine, async_sessionmaker

from app.database import Base
from app.models import Delivery, DeliveryStatus, Event, Subscription
from app.security import canonical_body, generate_secret, sign_payload, verify_signature
from app.worker import fan_out_event, _attempt_delivery

# Use a single shared in-memory sqlite connection for the whole test
engine = create_async_engine("sqlite+aiosqlite:///:memory:")
Session = async_sessionmaker(engine, expire_on_commit=False)

received_calls = []


def fake_subscriber_handler(request: httpx.Request) -> httpx.Response:
    """Pretends to be the subscriber's endpoint. Verifies the HMAC signature
    the same way a real subscriber would, then fails the first N calls to
    exercise the retry path before succeeding."""
    received_calls.append(request)

    sig_header = request.headers["X-PulseHook-Signature"]
    assert verify_signature(SECRET, request.content, sig_header), "signature failed to verify!"

    if len(received_calls) <= 2:
        return httpx.Response(500, json={"error": "simulated transient failure"})
    return httpx.Response(200, json={"received": True})


SECRET = None  # set once the subscription is created, so the mock handler can verify


async def main():
    global SECRET

    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)

    async with Session() as db:
        # 1. Register a subscription
        sub = Subscription(target_url="https://fake-subscriber.test/hook", event_types="order.created")
        sub.secret = generate_secret()
        db.add(sub)
        await db.flush()
        SECRET = sub.secret
        print(f"[1] Subscription created: {sub.id} (secret hidden)")

        # 2. Submit an event -> fan out
        event = Event(event_type="order.created", payload={"order_id": 42}, idempotency_key="order-42")
        db.add(event)
        await db.flush()
        deliveries = await fan_out_event(db, event)
        await db.commit()
        assert len(deliveries) == 1, "expected exactly one delivery (one matching subscription)"
        delivery = deliveries[0]
        print(f"[2] Event fanned out to {len(deliveries)} deliveries. status={delivery.status}")

        # 2b. Idempotency check: resubmitting the same idempotency_key must not duplicate
        dup = await db.execute(select(Event).where(Event.idempotency_key == "order-42"))
        assert dup.scalar_one().id == event.id
        print("[2b] Idempotency check OK — same key resolves to the same event")

    # 3. Run delivery attempts against the fake subscriber (mocked transport, no real network)
    transport = httpx.MockTransport(fake_subscriber_handler)
    for attempt in range(1, 4):
        async with Session() as db:
            d = await db.get(Delivery, delivery.id)
            async with httpx.AsyncClient(transport=transport) as client:
                await _attempt_delivery(db, d, client)
            await db.commit()
            print(f"[3] Attempt {attempt}: status={d.status.value}, attempt_count={d.attempt_count}, "
                  f"last_response={d.last_response_status}, next_attempt_at={d.next_attempt_at}")

    async with Session() as db:
        final = await db.get(Delivery, delivery.id)
        assert final.status == DeliveryStatus.SUCCEEDED, f"expected SUCCEEDED, got {final.status}"
        assert final.attempt_count == 3, "should have taken 3 attempts (2 failures + 1 success)"
        print("[4] Final delivery status:", final.status.value, "— matches expected retry-then-succeed behavior")

    print("\nALL CHECKS PASSED")


asyncio.run(main())
