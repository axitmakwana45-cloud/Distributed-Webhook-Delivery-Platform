"""Local webhook target that records end-to-end latency. GET returns the samples."""

import json
import time

samples = []  # (latency_seconds, received_at)


async def app(scope, receive, send):
    if scope["type"] != "http":
        return
    body, more = b"", True
    while more:
        message = await receive()
        body += message.get("body", b"")
        more = message.get("more_body", False)
    if scope["method"] == "POST":
        now = time.time()
        samples.append((now - json.loads(body)["data"]["sent_at"], now))
    out = json.dumps(samples if scope["method"] == "GET" else []).encode()
    await send({"type": "http.response.start", "status": 200, "headers": []})
    await send({"type": "http.response.body", "body": out})
