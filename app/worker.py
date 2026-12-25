"""Delivery worker.

Two queues feed it:
  * a Redis Stream of new events, which are fanned out into one delivery row
    per subscription;
  * a sorted set of delivery ids, scored by the time the next attempt is due.

Nothing sleeps between retries. A claimed delivery is not removed from the
sorted set; its score is pushed forward by a lease, so if the worker dies the
delivery becomes due again. Delivery is therefore at-least-once.
"""

import json
import logging
import time
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from functools import lru_cache
from urllib.parse import urlparse

import httpx
from redis import Redis

from app.db import settings, SessionLocal
from app.models import Event, Subscription, Delivery
from app.security import (
    validate_target_url,
    sign_payload,
    CircuitBreaker,
    CircuitOpenError,
)

log = logging.getLogger("webhook-worker")
MAX_ATTEMPTS = 5
BASE_BACKOFF_SECONDS = 2
MAX_BACKOFF_SECONDS = 60
RECLAIM_EVERY_SECONDS = 5
IDLE_WAIT_SECONDS = 0.05
DEAD_LETTER_STREAM = "webhook:dead-letter"
FINISHED = {"success", "dead_letter"}

# Atomically take due ids and lease them, so two workers never get the same one.
CLAIM_LUA = """
local ids = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', ARGV[1], 'LIMIT', 0, ARGV[3])
for _, id in ipairs(ids) do redis.call('ZADD', KEYS[1], ARGV[2], id) end
return ids
"""


def backoff_seconds(attempt):
    return min(BASE_BACKOFF_SECONDS * 2 ** (attempt - 1), MAX_BACKOFF_SECONDS)


def fan_out(db, redis, event_id):
    """Create and schedule one delivery per matching subscription. Safe to repeat."""
    event = db.get(Event, event_id)
    if not event:
        return
    subs = (
        db.query(Subscription)
        .filter(
            Subscription.user_id == event.user_id,
            Subscription.is_active.is_(True),
            Subscription.event_type.in_([event.event_type, "*"]),
        )
        .all()
    )
    for sub in subs:
        d = (
            db.query(Delivery)
            .filter_by(event_id=event.id, subscription_id=sub.id)
            .first()
        )
        if not d:
            d = Delivery(event_id=event.id, subscription_id=sub.id, status="pending")
            db.add(d)
            db.commit()
        if d.status not in FINISHED:
            # nx: keep an existing retry time or lease.
            redis.zadd(settings.retry_set_name, {str(d.id): time.time()}, nx=True)


@lru_cache
def http_client():
    """One shared client: building one per request reloads TLS certificates."""
    return httpx.Client(
        timeout=settings.webhook_timeout_seconds, follow_redirects=False
    )


def send(url, body, headers):
    """Return the HTTP status code. The response body is not read."""
    with http_client().stream("POST", url, content=body, headers=headers) as response:
        return response.status_code


def attempt_delivery(db, redis, delivery_id):
    """Make at most one HTTP attempt, then finish or reschedule the delivery."""
    key = str(delivery_id)
    d = db.get(Delivery, delivery_id)
    if not d or d.status in FINISHED:
        redis.zrem(settings.retry_set_name, key)
        return
    event = db.get(Event, d.event_id)
    sub = db.get(Subscription, d.subscription_id)
    body = json.dumps(
        {"id": event.id, "type": event.event_type, "data": event.payload},
        separators=(",", ":"),
    ).encode()
    host = urlparse(sub.target_url).hostname or "unknown"
    breaker = CircuitBreaker(redis)

    try:
        breaker.before(host)
    except CircuitOpenError:
        # No request was made, so this does not use up an attempt.
        redis.zadd(settings.retry_set_name, {key: time.time() + breaker.reset})
        return

    d.attempts += 1
    try:
        validate_target_url(sub.target_url)
        timestamp, signature = sign_payload(sub.secret, body)
        d.response_status = send(
            sub.target_url,
            body,
            {
                "Content-Type": "application/json",
                "X-Webhook-Timestamp": timestamp,
                "X-Webhook-Signature": signature,
                "X-Webhook-Event": event.event_type,
                "X-Webhook-Delivery": key,
            },
        )
        ok = 200 <= d.response_status < 300
        d.last_error = None if ok else f"HTTP {d.response_status}"
    except Exception as exc:
        ok = False
        d.response_status = None
        d.last_error = str(exc)[:2000]

    if ok:
        breaker.success(host)
        d.status = "success"
    else:
        breaker.failure(host)
        d.status = "retrying" if d.attempts < MAX_ATTEMPTS else "dead_letter"

    # Commit first: if we crash before updating Redis, the lease expires and
    # the next claim sees the saved status.
    db.commit()

    if d.status == "retrying":
        due = time.time() + backoff_seconds(d.attempts)
        redis.zadd(settings.retry_set_name, {key: due})
        return
    if d.status == "dead_letter":
        redis.xadd(
            DEAD_LETTER_STREAM,
            {
                "delivery_id": key,
                "event_id": str(event.id),
                "subscription_id": str(sub.id),
                "error": d.last_error or "delivery failed",
            },
        )
    redis.zrem(settings.retry_set_name, key)


def claim_due(redis, limit):
    now = time.time()
    return redis.eval(
        CLAIM_LUA,
        1,
        settings.retry_set_name,
        now,
        now + settings.retry_lease_seconds,
        limit,
    )


def handle_messages(redis, messages):
    for mid, fields in messages:
        db = SessionLocal()
        try:
            fan_out(db, redis, int(fields["event_id"]))
            redis.xack(settings.redis_stream_name, settings.redis_consumer_group, mid)
        except Exception:
            log.exception("Fan-out failed for message %s; it stays pending", mid)
        finally:
            db.close()


def reclaim_pending(redis, start="0-0"):
    """Take over messages that a crashed or failed consumer never acknowledged."""
    result = redis.xautoclaim(
        settings.redis_stream_name,
        settings.redis_consumer_group,
        settings.worker_consumer_name,
        min_idle_time=settings.reclaim_idle_ms,
        start_id=start,
        count=10,
    )
    handle_messages(redis, result[1])
    return result[0]


def run_attempt(redis, delivery_id):
    db = SessionLocal()
    try:
        attempt_delivery(db, redis, delivery_id)
    except Exception:
        log.exception("Delivery %s failed; retried when the lease ends", delivery_id)
    finally:
        db.close()


def ensure_group(redis):
    try:
        redis.xgroup_create(
            settings.redis_stream_name,
            settings.redis_consumer_group,
            id="0",
            mkstream=True,
        )
    except Exception as e:
        if "BUSYGROUP" not in str(e):
            raise


def run():
    logging.basicConfig(level=logging.INFO)
    redis = Redis.from_url(settings.redis_url, decode_responses=True)
    ensure_group(redis)
    http_client()  # build before the threads start
    log.info("Worker consuming %s", settings.redis_stream_name)
    cursor, next_reclaim = "0-0", 0.0
    running = set()
    with ThreadPoolExecutor(max_workers=settings.worker_concurrency) as pool:
        while True:
            try:
                if time.time() >= next_reclaim:
                    cursor = reclaim_pending(redis, cursor)
                    next_reclaim = time.time() + RECLAIM_EVERY_SECONDS
                batches = redis.xreadgroup(
                    settings.redis_consumer_group,
                    settings.worker_consumer_name,
                    {settings.redis_stream_name: ">"},
                    count=10,
                )
                for _, messages in batches or []:
                    handle_messages(redis, messages)
                running = {f for f in running if not f.done()}
                free = settings.worker_concurrency - len(running)
                claimed = claim_due(redis, free) if free > 0 else []
                for delivery_id in claimed:
                    running.add(pool.submit(run_attempt, redis, int(delivery_id)))
                if not batches and not claimed:
                    if running:
                        wait(running, IDLE_WAIT_SECONDS, return_when=FIRST_COMPLETED)
                    else:
                        time.sleep(IDLE_WAIT_SECONDS)
            except Exception:
                log.exception("Worker loop error")
                time.sleep(1)


if __name__ == "__main__":
    run()
