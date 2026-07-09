from datetime import datetime

from pydantic import BaseModel, Field


class SubscriptionCreate(BaseModel):
    target_url: str = Field(..., description="Subscriber's webhook endpoint URL")
    event_types: str = Field("*", description="Comma-separated event types, or '*' for all")


class SubscriptionOut(BaseModel):
    id: str
    target_url: str
    event_types: str
    is_active: bool
    created_at: datetime
    # secret is intentionally never echoed back after creation, except once on creation
    secret: str | None = None

    class Config:
        from_attributes = True


class EventCreate(BaseModel):
    event_type: str = Field(..., description="e.g. 'order.created'")
    payload: dict = Field(..., description="Arbitrary JSON event payload")
    idempotency_key: str = Field(
        ..., description="Unique key; resubmitting the same key is a no-op"
    )


class EventOut(BaseModel):
    id: str
    event_type: str
    idempotency_key: str
    created_at: datetime

    class Config:
        from_attributes = True


class DeliveryOut(BaseModel):
    id: str
    event_id: str
    subscription_id: str
    status: str
    attempt_count: int
    next_attempt_at: datetime
    last_response_status: int | None
    last_error: str | None
    created_at: datetime
    updated_at: datetime

    class Config:
        from_attributes = True
