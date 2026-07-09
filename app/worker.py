import asyncio
import logging
from datetime import datetime, timedelta, timezone

import httpx
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.config import (
    BASE_BACKOFF_SECONDS,
    DELIVERY_TIMEOUT_SECONDS,
    MAX_BACKOFF_SECONDS,
    MAX_DELIVERY_ATTEMPTS,
    WORKER_POLL_INTERVAL,
)
from app.database import AsyncSessionLocal
from app.models import Delivery, DeliveryStatus, Event, Subscription
from app.security import canonical_body, sign_payload

logger = logging.getLogger("pulsehook.worker")


def _matches(event_type: str, subscribed_types: str) -> bool:
    if subscribed_types.strip() == "*":
        return True
    return event_type in {t.strip() for t in subscribed_types.split(",")}


async def fan_out_event(db: AsyncSession, event: Event) -> list[Delivery]:
    """Create a Delivery row (one per matching active subscription) for a new event."""
    result = await db.execute(select(Subscription).where(Subscription.is_active.is_(True)))
    subscriptions = result.scalars().all()

    deliveries: list[Delivery] = []
    for sub in subscriptions:
        if _matches(event.event_type, sub.event_types):
            delivery = Delivery(event_id=event.id, subscription_id=sub.id)
            db.add(delivery)
            deliveries.append(delivery)

    await db.flush()
    return deliveries


def _next_backoff(attempt_count: int) -> float:
    """Exponential backoff, capped, so retries don't hammer a struggling subscriber."""
    return min(BASE_BACKOFF_SECONDS * (2 ** attempt_count), MAX_BACKOFF_SECONDS)


async def _attempt_delivery(db: AsyncSession, delivery: Delivery, client: httpx.AsyncClient) -> None:
    event = await db.get(Event, delivery.event_id)
    subscription = await db.get(Subscription, delivery.subscription_id)

    if event is None or subscription is None or not subscription.is_active:
        delivery.status = DeliveryStatus.DEAD_LETTER
        delivery.last_error = "event or subscription no longer available"
        return

    body = canonical_body(event.event_type, event.payload, delivery.id)
    signature_header, _ = sign_payload(subscription.secret, body)

    delivery.status = DeliveryStatus.DELIVERING
    delivery.attempt_count += 1

    try:
        response = await client.post(
            subscription.target_url,
            content=body,
            headers={
                "Content-Type": "application/json",
                "X-PulseHook-Signature": signature_header,
                "X-PulseHook-Delivery-Id": delivery.id,
                "X-PulseHook-Event-Type": event.event_type,
            },
            timeout=DELIVERY_TIMEOUT_SECONDS,
        )
        delivery.last_response_status = response.status_code

        if 200 <= response.status_code < 300:
            delivery.status = DeliveryStatus.SUCCEEDED
            delivery.last_error = None
            return

        delivery.last_error = f"non-2xx response: {response.status_code}"

    except httpx.HTTPError as exc:
        delivery.last_error = f"{type(exc).__name__}: {exc}"

    # Failure path: schedule retry with backoff, or move to the dead-letter queue
    if delivery.attempt_count >= MAX_DELIVERY_ATTEMPTS:
        delivery.status = DeliveryStatus.DEAD_LETTER
        logger.warning("delivery %s moved to dead-letter after %s attempts", delivery.id, delivery.attempt_count)
    else:
        delivery.status = DeliveryStatus.FAILED
        backoff = _next_backoff(delivery.attempt_count)
        delivery.next_attempt_at = datetime.now(timezone.utc) + timedelta(seconds=backoff)
        logger.info("delivery %s failed, retrying in %.1fs (attempt %s)", delivery.id, backoff, delivery.attempt_count)


async def process_due_deliveries() -> int:
    """Pull all deliveries due for (re)attempt and process them concurrently. Returns count processed."""
    async with AsyncSessionLocal() as db:
        now = datetime.now(timezone.utc)
        result = await db.execute(
            select(Delivery).where(
                Delivery.status.in_([DeliveryStatus.PENDING, DeliveryStatus.FAILED]),
                Delivery.next_attempt_at <= now,
            )
        )
        due = result.scalars().all()
        if not due:
            return 0

        async with httpx.AsyncClient() as client:
            await asyncio.gather(*(_attempt_delivery(db, d, client) for d in due))

        await db.commit()
        return len(due)


async def run_worker_loop(stop_event: asyncio.Event | None = None) -> None:
    """Background polling loop — the async worker pool driving all deliveries."""
    logger.info("PulseHook delivery worker started (poll interval=%ss)", WORKER_POLL_INTERVAL)
    while stop_event is None or not stop_event.is_set():
        try:
            processed = await process_due_deliveries()
            if processed:
                logger.info("processed %s due deliveries", processed)
        except Exception:
            logger.exception("worker loop iteration failed")
        await asyncio.sleep(WORKER_POLL_INTERVAL)
