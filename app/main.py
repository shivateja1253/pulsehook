import asyncio
import logging
from contextlib import asynccontextmanager
from datetime import datetime, timezone

from fastapi import Depends, FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from fastapi.staticfiles import StaticFiles
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.database import get_db, init_db
from app.models import Delivery, DeliveryStatus, Event, Subscription
from app.schemas import DeliveryOut, EventCreate, EventOut, SubscriptionCreate, SubscriptionOut
from app.security import generate_secret
from app.worker import fan_out_event, run_worker_loop

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")

_worker_task: asyncio.Task | None = None


@asynccontextmanager
async def lifespan(app: FastAPI):
    global _worker_task
    await init_db()
    _worker_task = asyncio.create_task(run_worker_loop())
    yield
    if _worker_task:
        _worker_task.cancel()


app = FastAPI(title="PulseHook — Reliable Webhook Delivery System", lifespan=lifespan)

# Allow the dashboard (served from any origin, e.g. a local static file) to call the API
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=False,
    allow_methods=["*"],
    allow_headers=["*"],
)

# Serve the dashboard UI at /dashboard (e.g. http://localhost:8000/dashboard/)
app.mount("/dashboard", StaticFiles(directory="dashboard", html=True), name="dashboard")


@app.get("/health")
async def health():
    return {"status": "ok"}


# ---------------------------------------------------------------------------
# Subscriptions
# ---------------------------------------------------------------------------

@app.post("/subscriptions", response_model=SubscriptionOut, status_code=201)
async def create_subscription(body: SubscriptionCreate, db: AsyncSession = Depends(get_db)):
    sub = Subscription(
        target_url=body.target_url,
        event_types=body.event_types,
        secret=generate_secret(),
    )
    db.add(sub)
    await db.commit()
    await db.refresh(sub)
    # Secret is only ever returned once, on creation — subscriber must store it
    return sub


@app.get("/subscriptions", response_model=list[SubscriptionOut])
async def list_subscriptions(db: AsyncSession = Depends(get_db)):
    result = await db.execute(select(Subscription))
    subs = result.scalars().all()
    for s in subs:
        s.secret = None  # never leak secrets on list
    return subs


# ---------------------------------------------------------------------------
# Events (ingestion + fan-out)
# ---------------------------------------------------------------------------

@app.post("/events", response_model=EventOut, status_code=201)
async def create_event(body: EventCreate, db: AsyncSession = Depends(get_db)):
    # Idempotency: resubmitting the same idempotency_key returns the original event
    existing = await db.execute(select(Event).where(Event.idempotency_key == body.idempotency_key))
    existing_event = existing.scalar_one_or_none()
    if existing_event:
        return existing_event

    event = Event(
        event_type=body.event_type,
        payload=body.payload,
        idempotency_key=body.idempotency_key,
    )
    db.add(event)
    try:
        await db.flush()
    except IntegrityError:
        await db.rollback()
        raise HTTPException(status_code=409, detail="idempotency_key already used")

    await fan_out_event(db, event)
    await db.commit()
    await db.refresh(event)
    return event


@app.get("/events/{event_id}/deliveries", response_model=list[DeliveryOut])
async def get_event_deliveries(event_id: str, db: AsyncSession = Depends(get_db)):
    result = await db.execute(select(Delivery).where(Delivery.event_id == event_id))
    deliveries = result.scalars().all()
    if not deliveries:
        raise HTTPException(status_code=404, detail="no deliveries found for this event")
    return deliveries


# ---------------------------------------------------------------------------
# Deliveries (status, history, manual replay)
# ---------------------------------------------------------------------------

@app.get("/deliveries", response_model=list[DeliveryOut])
async def list_deliveries(status: str | None = None, db: AsyncSession = Depends(get_db)):
    query = select(Delivery)
    if status:
        query = query.where(Delivery.status == status)
    result = await db.execute(query.order_by(Delivery.created_at.desc()).limit(200))
    return result.scalars().all()


@app.post("/deliveries/{delivery_id}/replay", response_model=DeliveryOut)
async def replay_delivery(delivery_id: str, db: AsyncSession = Depends(get_db)):
    delivery = await db.get(Delivery, delivery_id)
    if delivery is None:
        raise HTTPException(status_code=404, detail="delivery not found")

    # Reset so the next worker poll picks it straight back up
    delivery.status = DeliveryStatus.PENDING
    delivery.next_attempt_at = datetime.now(timezone.utc)
    await db.commit()
    await db.refresh(delivery)
    return delivery
