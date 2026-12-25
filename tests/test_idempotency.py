from app import worker
from app.db import settings
from app.models import Delivery, Event, Subscription

EVENT = {"event_type": "order.created", "idempotency_key": "o-1", "payload": {}}


def test_same_key_creates_and_queues_once(client, db, redis):
    first = client.post("/events", json=EVENT)
    second = client.post("/events", json=EVENT)

    assert first.json()["id"] == second.json()["id"]
    assert db.query(Event).count() == 1
    assert redis.xlen(settings.redis_stream_name) == 1
    assert (
        0
        < redis.ttl(f"event:queued:{first.json()['id']}")
        <= settings.queued_event_ttl_seconds
    )


def test_repeated_fan_out_creates_no_duplicates(db, redis, seeded):
    worker.fan_out(db, redis, seeded.id)
    worker.fan_out(db, redis, seeded.id)

    assert db.query(Delivery).count() == 2
    assert redis.zcard(settings.retry_set_name) == 2


def test_replay_touches_only_the_failed_delivery(client, db, redis, seeded):
    ok = Delivery(event_id=seeded.id, subscription_id=1, status="success")
    bad = Delivery(event_id=seeded.id, subscription_id=2, status="dead_letter")
    db.add_all([ok, bad])
    db.commit()

    assert client.post(f"/deliveries/{bad.id}/replay").status_code == 202
    assert client.post(f"/deliveries/{ok.id}/replay").status_code == 409
    assert redis.zrange(settings.retry_set_name, 0, -1) == [str(bad.id)]
    assert redis.xlen(settings.redis_stream_name) == 0


def test_secret_is_never_returned(client):
    body = {"target_url": "https://a.example/hook", "secret": "x" * 20}
    assert "secret" not in client.post("/subscriptions", json=body).json()
    assert "secret" not in client.get("/subscriptions").json()[0]


def test_subscription_delete_deactivates_and_deliveries_are_listed(
    client, db, seeded
):
    subscription = db.query(Subscription).order_by(Subscription.id).first()
    delivery = Delivery(
        event_id=seeded.id,
        subscription_id=subscription.id,
        status="dead_letter",
        attempts=5,
    )
    db.add(delivery)
    db.commit()
    delivery_id = delivery.id

    response = client.delete(f"/subscriptions/{subscription.id}")

    assert response.status_code == 204
    db.refresh(subscription)
    assert subscription.is_active is False
    assert all(
        sub["id"] != subscription.id for sub in client.get("/subscriptions").json()
    )
    deliveries_response = client.get("/deliveries")
    assert deliveries_response.status_code == 200
    assert deliveries_response.json()[0]["id"] == delivery_id
