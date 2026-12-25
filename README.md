# Distributed Webhook Delivery Platform

Backend-first webhook delivery service using FastAPI, PostgreSQL, Redis Streams and a separate worker. This repository contains the Phase 1–6 baseline.

## Phase coverage
1. Foundation: FastAPI, environment settings, SQLAlchemy models/session, DATABASE_URL, Alembic scaffold and Docker Compose.
2. Event management: publish/lookup events, idempotency key, subscription create/list/delete.
3. Redis Streams: producer, consumer group and acknowledgement.
4. Worker: independent HTTP delivery worker, event filtering and persisted outcomes.
5. Reliability foundation: delivery status/attempt count and circuit breaker. Scheduled exponential retries, DLQ, replay API and crashed-consumer reclaim remain TODO.
6. Security: API-key authentication, HMAC-SHA256 timestamp signatures, verification helper, atomic Redis rate limiter, non-public IP URL rejection, redirects disabled and Redis-shared circuit breaker.

## Start (Windows PowerShell)
1. Copy .env.example to .env using Copy-Item .env.example .env.
2. Change API_KEY and pgAdmin password in .env.
3. Run docker compose up --build -d.

API docs: http://localhost:8000/docs
pgAdmin: http://localhost:5050

## DATABASE_URL
Inside Docker: postgresql+psycopg://postgres:postgres@db:5432/webhooks
From Windows host: replace db with localhost.
In pgAdmin register a server using host db, port 5432, database webhooks and credentials from Compose.

## Alembic (run manually)
Migration environment and template are scaffolded. After containers start, run:
- docker compose exec api alembic revision --autogenerate -m initial_schema
- docker compose exec api alembic upgrade head
Do not run alembic init; migrations directory is already prepared.

## API
Business endpoints require X-API-Key equal to API_KEY from .env.
Create subscription JSON: {"target_url":"https://your-public-endpoint.example/webhook","secret":"a-long-random-secret","event_type":"*"}
Publish event JSON: {"event_type":"order.created","idempotency_key":"order-100-created","payload":{"order_id":100}}
Outgoing requests include X-Webhook-Timestamp, X-Webhook-Signature (sha256=<hex>), X-Webhook-Event and X-Webhook-Delivery. HMAC input is timestamp + dot + exact raw request bytes. Receiver helper: app.security.verify_signature.

## Production gaps
This is a portfolio baseline, not production-ready. It currently uses one configured API key and demo tenant ID 1; add per-tenant hashed API keys and ownership scopes. SSRF validation rejects non-global IPs and redirects are disabled, but DNS rebinding requires DNS pinning or an egress proxy. Delivery currently performs one attempt; add exponential retries, DLQ, replay and XAUTOCLAIM recovery. Add tests, metrics, tracing, structured logs, secret management and TLS before public deployment.
