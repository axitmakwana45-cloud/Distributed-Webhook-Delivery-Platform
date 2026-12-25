# Distributed Webhook Delivery Platform

FastAPI + PostgreSQL + Redis (Streams and sorted set) + a delivery worker.

## Architecture

```mermaid
flowchart LR
    C[Client] -->|POST /events| API[FastAPI]
    API -->|save event| DB[(PostgreSQL)]
    API -->|XADD| S[[Redis Stream]]
    S -->|consumer group, XAUTOCLAIM| W[Worker]
    W -->|one delivery per subscription| DB
    W -->|schedule| R[[Retry sorted set]]
    R -->|claim due, with lease| W
    W -->|signed POST| T[Subscriber URL]
    W -->|after 5 failed attempts| D[[Dead-letter stream]]
    C -->|replay one delivery| API
    API -->|ZADD| R
```

## Reliability

- Retries wait 2, 4, 8 and 16 seconds in a sorted set; the worker never sleeps on them.
- Stream messages left unacknowledged for 60 seconds are reclaimed.
- A claimed delivery is leased for 60 seconds, so a crashed worker's work is picked up again.
- Delivery is **at-least-once**: receivers should de-duplicate on `X-Webhook-Delivery`.
- A circuit breaker per host defers requests without using up attempts.
- Give each worker process its own `WORKER_CONSUMER_NAME`.
- Event enqueue markers expire after `QUEUED_EVENT_TTL_SECONDS` (default: 24 hours).

## Security

API key, HMAC-SHA256 timestamp signature, atomic Redis rate limit, SSRF IP checks, redirects disabled. Signing secrets are never returned by the API.

## Start (PowerShell)
Copy-Item .env.example .env

Edit API_KEY and pgAdmin password, then run docker compose up --build -d.
API docs: http://localhost:8000/docs | pgAdmin: http://localhost:5050

Inside Docker DATABASE_URL is postgresql+psycopg://postgres:postgres@db:5432/webhooks. From Windows host use localhost instead of db. pgAdmin server host is db, port 5432.

## Database migrations (run after containers start)

    docker compose exec api alembic upgrade head

## Tests

    pip install -r requirements-dev.txt
    pytest

The regular suite uses SQLite and fakeredis for fast unit tests. Integration tests
use real PostgreSQL and Redis when `INTEGRATION_DATABASE_URL` and
`INTEGRATION_REDIS_URL` are set; they create and remove a uniquely named
PostgreSQL schema and expect a dedicated Redis database. CI runs both services.

## Load test

Median of 3 runs: 2000 events, 20 concurrent publishers, 1 subscriber.

| Metric | Result |
|---|---|
| Publish throughput | 62 events/s |
| Publish latency p50 / p95 / p99 | 180 ms / 1.08 s / 1.64 s |
| Delivery throughput | 43 events/s |
| End-to-end latency p50 / p95 / p99 | 14.4 s / 16.9 s / 17.6 s |
| Delivered | 2000 / 2000 |

Environment: **1 CPU core**, about 3 GB RAM, Linux, no Docker. PostgreSQL 16, Redis 7.0 (AOF everysec), one API process, one worker (concurrency 10) and a local receiver, all on that one core. End-to-end latency is mostly queueing, because events were published faster than they were delivered. These numbers are not a production capacity figure.

To reproduce, start PostgreSQL and Redis with an empty database, set `API_KEY`, `DATABASE_URL`, `REDIS_URL`, a high `RATE_LIMIT_REQUESTS` and `PYTHONPATH=.`, run `alembic upgrade head`, then in separate terminals:

    uvicorn app.main:app --port 8000
    uvicorn loadtest.receiver:app --port 9000
    python loadtest/worker_harness.py
    python loadtest/load_test.py

## API usage

All business endpoints require X-API-Key matching API_KEY in .env. Create subscription JSON: {"target_url":"https://your-endpoint.example/hook","secret":"long-random-secret-value","event_type":"*"}. Publish event JSON: {"event_type":"order.created","idempotency_key":"order-1-created","payload":{"order_id":1}}. Use `GET /deliveries` to find delivery IDs for replay. Deleting a subscription deactivates it while retaining its delivery history.

Outgoing webhook headers: X-Webhook-Timestamp, X-Webhook-Signature, X-Webhook-Event, X-Webhook-Delivery. HMAC signs timestamp + dot + exact raw request bytes.

## Known gaps

One demo tenant and one API key; no per-tenant ownership. SSRF DNS rebinding needs DNS pinning or an egress proxy. No metrics, tracing, TLS or secret manager.
