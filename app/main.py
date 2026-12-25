import json
import time
from datetime import datetime
from fastapi import FastAPI, Depends, HTTPException
from pydantic import BaseModel, ConfigDict, Field
from redis import Redis
from redis.exceptions import RedisError
from sqlalchemy import text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session
from app.db import settings, engine, get_db
from app.models import Event, Subscription, Delivery
from app.security import require_api_key, validate_target_url, RateLimiter

app = FastAPI(title=settings.app_name, version="0.1.0")
ENQUEUE_LUA = """
if redis.call('EXISTS', KEYS[1]) == 1 then return 0 end
local stream_id = redis.call('XADD', KEYS[2], '*', 'event_id', ARGV[1], 'event_type', ARGV[2], 'payload', ARGV[3])
redis.call('SET', KEYS[1], stream_id, 'EX', ARGV[4])
return stream_id
"""


def enqueue_event(redis, event):
    return redis.eval(
        ENQUEUE_LUA,
        2,
        f"event:queued:{event.id}",
        settings.redis_stream_name,
        str(event.id),
        event.event_type,
        json.dumps(event.payload),
        settings.queued_event_ttl_seconds,
    )


def secured(identity=Depends(require_api_key)):
    RateLimiter(Redis.from_url(settings.redis_url)).check(identity)
    return identity


class EventIn(BaseModel):
    event_type: str = Field(min_length=1, max_length=120)
    payload: dict
    idempotency_key: str = Field(min_length=1, max_length=255)


class SubscriptionIn(BaseModel):
    target_url: str = Field(min_length=8, max_length=2048)
    secret: str = Field(min_length=16, max_length=255)
    event_type: str = "*"


class SubscriptionOut(BaseModel):
    """Public view of a subscription. The signing secret is never returned."""

    model_config = ConfigDict(from_attributes=True)

    id: int
    target_url: str
    event_type: str
    is_active: bool


@app.get("/")
def root():
    return {"name": settings.app_name, "docs": "/docs"}


@app.get("/health")
def health():
    out = {"api": "ok"}
    try:
        with engine.connect() as c:
            c.execute(text("SELECT 1"))
        out["database"] = "ok"
    except Exception:
        out["database"] = "error"
    try:
        Redis.from_url(settings.redis_url).ping()
        out["redis"] = "ok"
    except Exception:
        out["redis"] = "error"
    return out


@app.post("/subscriptions", status_code=201, response_model=SubscriptionOut)
def add_subscription(
    body: SubscriptionIn, db: Session = Depends(get_db), key=Depends(secured)
):
    try:
        url = validate_target_url(body.target_url)
    except ValueError as e:
        raise HTTPException(422, str(e)) from e
    sub = Subscription(
        user_id=1, target_url=url, secret=body.secret, event_type=body.event_type
    )
    db.add(sub)
    db.commit()
    db.refresh(sub)
    return sub


@app.get("/subscriptions", response_model=list[SubscriptionOut])
def list_subscriptions(db: Session = Depends(get_db), key=Depends(secured)):
    return db.query(Subscription).filter_by(user_id=1, is_active=True).all()


@app.delete("/subscriptions/{sid}", status_code=204)
def delete_subscription(sid: int, db: Session = Depends(get_db), key=Depends(secured)):
    sub = db.query(Subscription).filter_by(id=sid, user_id=1).first()
    if not sub:
        raise HTTPException(404, "Subscription not found")
    sub.is_active = False
    db.commit()


@app.post("/events", status_code=201)
def publish_event(body: EventIn, db: Session = Depends(get_db), key=Depends(secured)):
    event = (
        db.query(Event)
        .filter_by(user_id=1, idempotency_key=body.idempotency_key)
        .first()
    )
    if not event:
        event = Event(
            user_id=1,
            event_type=body.event_type,
            payload=body.payload,
            idempotency_key=body.idempotency_key,
        )
        db.add(event)
        try:
            db.commit()
            db.refresh(event)
        except IntegrityError:
            # A concurrent request with the same idempotency key won the insert.
            db.rollback()
            event = (
                db.query(Event)
                .filter_by(user_id=1, idempotency_key=body.idempotency_key)
                .one()
            )
    try:
        enqueue_event(Redis.from_url(settings.redis_url, decode_responses=True), event)
    except Exception as e:
        raise HTTPException(
            503,
            "Event is persisted but queue is unavailable; retry with the same idempotency key",
        ) from e
    return {
        "id": event.id,
        "event_type": event.event_type,
        "payload": event.payload,
        "idempotency_key": event.idempotency_key,
    }


@app.get("/events/{eid}")
def get_event(eid: int, db: Session = Depends(get_db), key=Depends(secured)):
    event = db.query(Event).filter_by(id=eid, user_id=1).first()
    if not event:
        raise HTTPException(404, "Event not found")
    return {
        "id": event.id,
        "event_type": event.event_type,
        "payload": event.payload,
        "idempotency_key": event.idempotency_key,
    }


class DeliveryOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: int
    event_id: int
    subscription_id: int
    status: str
    attempts: int
    response_status: int | None
    last_error: str | None
    created_at: datetime


@app.get("/deliveries", response_model=list[DeliveryOut])
def list_deliveries(db: Session = Depends(get_db), key=Depends(secured)):
    return (
        db.query(Delivery)
        .join(Event, Delivery.event_id == Event.id)
        .filter(Event.user_id == 1)
        .order_by(Delivery.id)
        .all()
    )


@app.post("/deliveries/{delivery_id}/replay", status_code=202)
def replay_delivery(
    delivery_id: int, db: Session = Depends(get_db), key=Depends(secured)
):
    delivery = db.query(Delivery).filter_by(id=delivery_id).first()
    if not delivery:
        raise HTTPException(404, "Delivery not found")
    if delivery.status not in {"dead_letter", "failed"}:
        raise HTTPException(409, "Only failed/dead-letter deliveries can be replayed")
    event = db.query(Event).filter_by(id=delivery.event_id, user_id=1).first()
    if not event:
        raise HTTPException(404, "Event not found")
    # Replay only this delivery: other subscribers of the event are not touched.
    previous = (delivery.status, delivery.attempts)
    delivery.status, delivery.attempts = "pending", 0
    db.commit()
    try:
        Redis.from_url(settings.redis_url, decode_responses=True).zadd(
            settings.retry_set_name, {str(delivery.id): time.time()}
        )
    except RedisError as e:
        delivery.status, delivery.attempts = previous
        db.commit()
        raise HTTPException(503, "Queue is unavailable; try the replay again") from e
    return {
        "message": "Delivery queued for redelivery",
        "delivery_id": delivery.id,
        "event_id": event.id,
    }
