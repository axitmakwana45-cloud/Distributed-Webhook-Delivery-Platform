"""Publish events to a running stack and report throughput and latency.

Use an empty database and Redis, with a high RATE_LIMIT_REQUESTS.
The receiver must be on port 9000.
"""

import asyncio
import os
import statistics
import time
import uuid

import httpx

from app.db import SessionLocal
from app.models import Subscription

API = "http://127.0.0.1:8000"
SINK = "http://127.0.0.1:9000/"
TOTAL = int(os.getenv("TOTAL", "2000"))
CONCURRENCY = int(os.getenv("CONCURRENCY", "20"))


def percentiles(values):
    q = statistics.quantiles(values, n=100)
    return f"p50={q[49] * 1000:.0f}ms p95={q[94] * 1000:.0f}ms p99={q[98] * 1000:.0f}ms"


async def main():
    # Inserted directly because the API rightly rejects a localhost target.
    with SessionLocal() as db:
        db.add(Subscription(target_url=SINK, secret="load-test-secret-value"))
        db.commit()
    run_id, latencies = uuid.uuid4().hex, []
    queue = iter(range(TOTAL))
    headers = {"X-API-Key": os.environ["API_KEY"]}
    async with httpx.AsyncClient(base_url=API, headers=headers, timeout=30) as client:

        async def publisher():
            for i in queue:
                started = time.perf_counter()
                response = await client.post(
                    "/events",
                    json={
                        "event_type": "load.test",
                        "idempotency_key": f"{run_id}-{i}",
                        "payload": {"sent_at": time.time()},
                    },
                )
                response.raise_for_status()
                latencies.append(time.perf_counter() - started)

        start = time.time()
        await asyncio.gather(*(publisher() for _ in range(CONCURRENCY)))
        publish_time = time.time() - start
        received = []
        while len(received) < TOTAL and time.time() - start < 250:
            await asyncio.sleep(1)
            received = (await client.get(SINK)).json()

    print(f"events={TOTAL} concurrency={CONCURRENCY}")
    print(f"publish: {TOTAL / publish_time:.0f} events/s {percentiles(latencies)}")
    total_time = max(at for _, at in received) - start
    print(
        f"delivered: {len(received)}/{TOTAL}, {len(received) / total_time:.0f} events/s "
        f"end-to-end {percentiles([lat for lat, _ in received])}"
    )


if __name__ == "__main__":
    asyncio.run(main())
