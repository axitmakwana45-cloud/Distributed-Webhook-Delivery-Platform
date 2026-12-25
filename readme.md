# Distributed Webhook Delivery Platform

FastAPI + PostgreSQL + Redis Streams + worker. Phases 1–6 foundation is implemented.

1. Foundation: settings, SQLAlchemy models/session, DATABASE_URL, Alembic scaffold, Docker Compose.
2. Event management: event publish/read, idempotency, subscription CRUD.
3. Redis Streams: producer, consumer group and acknowledgement.
4. Worker: independent HTTP delivery worker with persisted delivery status.
5. Reliability: bounded exponential retry (5 attempts), Redis dead-letter stream and manual replay endpoint. Consumer pending-message reclaim remains TODO.
6. Security: API key, HMAC-SHA256 timestamp signature, verification helper, atomic Redis rate limit, SSRF IP checks, redirects disabled and Redis circuit breaker.

## Start (PowerShell)
Copy-Item .env.example .env
Edit API_KEY and pgAdmin password, then run docker compose up --build -d.
API docs: http://localhost:8000/docs | pgAdmin: http://localhost:5050

Inside Docker DATABASE_URL is postgresql+psycopg://postgres:postgres@db:5432/webhooks. From Windows host use localhost instead of db. pgAdmin server host is db, port 5432.

## Alembic (run manually after containers start)
docker compose exec api alembic revision --autogenerate -m initial_schema
docker compose exec api alembic upgrade head
Do not run alembic init; migrations directory/template are prepared.

All business endpoints require X-API-Key matching API_KEY in .env. Create subscription JSON: {"target_url":"https://your-endpoint.example/hook","secret":"long-random-secret-value","event_type":"*"}. Publish event JSON: {"event_type":"order.created","idempotency_key":"order-1-created","payload":{"order_id":1}}.

Outgoing webhook headers: X-Webhook-Timestamp, X-Webhook-Signature, X-Webhook-Event, X-Webhook-Delivery. HMAC signs timestamp + dot + exact raw request bytes.

Production gaps: demo tenant ID 1 and one API key; implement real tenant/user ownership and hashed per-tenant keys. SSRF DNS rebinding needs DNS pinning or egress proxy. Consumer pending reclaim, test suite, metrics, tracing, TLS and secret manager integration remain required before production.
