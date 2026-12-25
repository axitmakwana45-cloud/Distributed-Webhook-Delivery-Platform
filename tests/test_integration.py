import os
import time
import uuid

import pytest
from fastapi.testclient import TestClient
from redis import Redis
from sqlalchemy import create_engine, text
from sqlalchemy.orm import sessionmaker

from app import main
from app.db import Base, get_db, settings
from app.models import Delivery, Event, Subscription


@pytest.fixture
def real_services(monkeypatch):
    database_url = os.getenv("INTEGRATION_DATABASE_URL")
    redis_url = os.getenv("INTEGRATION_REDIS_URL")
    if not database_url or not redis_url:
        pytest.skip("Set INTEGRATION_DATABASE_URL and INTEGRATION_REDIS_URL")

    engine = create_engine(database_url, pool_pre_ping=True)
    if engine.dialect.name != "postgresql":
        engine.dispose()
        pytest.fail("INTEGRATION_DATABASE_URL must point to PostgreSQL")
    redis = Redis.from_url(redis_url, decode_responses=True)
    schema = f"webhook_test_{uuid.uuid4().hex}"
    stream_name = f"webhook:test:{uuid.uuid4().hex}"
    retry_set_name = f"webhook:test-retries:{uuid.uuid4().hex}"
    with engine.begin() as connection:
        connection.execute(text(f'CREATE SCHEMA "{schema}"'))
    test_engine = engine.execution_options(schema_translate_map={None: schema})
    Base.metadata.create_all(test_engine)
    redis.ping()
    Session = sessionmaker(bind=test_engine, autoflush=False, autocommit=False)

    monkeypatch.setattr(settings, "redis_url", redis_url)
    monkeypatch.setattr(settings, "redis_stream_name", stream_name)
    monkeypatch.setattr(settings, "retry_set_name", retry_set_name)
    monkeypatch.setattr(settings, "queued_event_ttl_seconds", 2)
    monkeypatch.setattr(main, "validate_target_url", lambda url: url)

    def override_db():
        with Session() as db:
            yield db

    main.app.dependency_overrides[get_db] = override_db
    client = TestClient(main.app, headers={"X-API-Key": "test-key"})
    try:
        yield {
            "Session": Session,
            "client": client,
            "redis": redis,
            "stream_name": stream_name,
            "retry_set_name": retry_set_name,
        }
    finally:
        main.app.dependency_overrides.pop(get_db, None)
        redis.delete(stream_name, retry_set_name)
        redis.close()
        with engine.begin() as connection:
            connection.execute(text(f'DROP SCHEMA "{schema}" CASCADE'))
        engine.dispose()


def test_deliveries_endpoint_reads_postgresql(real_services):
    with real_services["Session"]() as db:
        event = Event(
            event_type="order.created",
            payload={"order_id": 42},
            idempotency_key="integration-delivery",
        )
        subscription = Subscription(
            target_url="https://receiver.example/hook",
            secret="integration-secret-value",
            event_type="order.created",
        )
        db.add_all([event, subscription])
        db.flush()
        delivery = Delivery(
            event_id=event.id,
            subscription_id=subscription.id,
            status="dead_letter",
            attempts=5,
        )
        db.add(delivery)
        db.commit()
        event_id = event.id
        subscription_id = subscription.id
        delivery_id = delivery.id

    response = real_services["client"].get("/deliveries")

    assert response.status_code == 200
    item = response.json()[0]
    assert {
        key: item[key]
        for key in (
            "id",
            "event_id",
            "subscription_id",
            "status",
            "attempts",
            "response_status",
            "last_error",
        )
    } == {
        "id": delivery_id,
        "event_id": event_id,
        "subscription_id": subscription_id,
        "status": "dead_letter",
        "attempts": 5,
        "response_status": None,
        "last_error": None,
    }
    assert item["created_at"]


def test_subscription_delete_is_soft_in_postgresql(real_services):
    with real_services["Session"]() as db:
        event = Event(
            event_type="order.created",
            payload={},
            idempotency_key="integration-delete",
        )
        subscription = Subscription(
            target_url="https://receiver.example/hook",
            secret="integration-secret-value",
        )
        db.add_all([event, subscription])
        db.flush()
        delivery = Delivery(event_id=event.id, subscription_id=subscription.id)
        db.add(delivery)
        db.commit()
        subscription_id = subscription.id
        delivery_id = delivery.id

    response = real_services["client"].delete(f"/subscriptions/{subscription_id}")

    assert response.status_code == 204
    with real_services["Session"]() as db:
        stored_subscription = db.get(Subscription, subscription_id)
        stored_delivery = db.get(Delivery, delivery_id)
        assert stored_subscription is not None
        assert stored_subscription.is_active is False
        assert stored_delivery is not None
    assert real_services["client"].get("/subscriptions").json() == []


def test_queued_event_marker_expires_in_real_redis(real_services):
    event_id = 1_000_000_000 + int(uuid.uuid4().hex[:8], 16) % 1_000_000_000
    event = Event(
        id=event_id,
        event_type="order.created",
        payload={},
        idempotency_key=f"integration-ttl-{event_id}",
    )

    main.enqueue_event(real_services["redis"], event)
    marker = f"event:queued:{event_id}"

    assert 0 < real_services["redis"].ttl(marker) <= 2
    assert real_services["redis"].xlen(real_services["stream_name"]) == 1
    time.sleep(2.1)
    assert real_services["redis"].exists(marker) == 0
