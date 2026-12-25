import time

from app import worker
from app.db import settings
from app.models import Delivery


def deliveries(db):
    return db.query(Delivery).order_by(Delivery.id).all()


def test_failure_is_scheduled_not_slept(db, redis, seeded, no_ssrf, monkeypatch):
    monkeypatch.setattr(worker, "send", lambda *a: 500)
    worker.fan_out(db, redis, seeded.id)
    first = deliveries(db)[0]

    started = time.time()
    worker.attempt_delivery(db, redis, first.id)

    assert time.time() - started < 1
    assert (first.status, first.attempts) == ("retrying", 1)
    due = redis.zscore(settings.retry_set_name, str(first.id))
    assert started + 1.5 < due < started + 3.5


def test_dead_letter_after_max_attempts(db, redis, seeded, no_ssrf, monkeypatch):
    monkeypatch.setattr(worker, "send", lambda *a: 500)
    monkeypatch.setattr(worker.CircuitBreaker, "before", lambda self, host: None)
    worker.fan_out(db, redis, seeded.id)
    first = deliveries(db)[0]
    for _ in range(worker.MAX_ATTEMPTS):
        worker.attempt_delivery(db, redis, first.id)

    assert (first.status, first.attempts) == ("dead_letter", worker.MAX_ATTEMPTS)
    assert redis.zscore(settings.retry_set_name, str(first.id)) is None
    assert redis.xlen(worker.DEAD_LETTER_STREAM) == 1


def test_backoff_doubles_and_is_capped():
    assert [worker.backoff_seconds(n) for n in (1, 2, 3, 4, 10)] == [2, 4, 8, 16, 60]


def test_claim_leases_each_delivery_once(redis):
    redis.zadd(settings.retry_set_name, {"1": 0})
    assert worker.claim_due(redis, 10) == ["1"]
    assert worker.claim_due(redis, 10) == []
    assert redis.zscore(settings.retry_set_name, "1") > time.time()


def test_unacked_message_is_reclaimed(Session, db, redis, seeded, monkeypatch):
    monkeypatch.setattr(worker, "SessionLocal", Session)
    monkeypatch.setattr(settings, "reclaim_idle_ms", 0)
    worker.ensure_group(redis)
    redis.xadd(settings.redis_stream_name, {"event_id": str(seeded.id)})
    # A consumer reads the message and dies before acknowledging it.
    redis.xreadgroup(
        settings.redis_consumer_group, "dead", {settings.redis_stream_name: ">"}
    )

    worker.reclaim_pending(redis)

    assert len(deliveries(db)) == 2
    pending = redis.xpending(settings.redis_stream_name, settings.redis_consumer_group)
    assert pending["pending"] == 0
