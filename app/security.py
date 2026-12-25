import hashlib, hmac, ipaddress, socket, time
from urllib.parse import urlparse
from fastapi import Header, HTTPException
from redis import Redis
from redis.exceptions import RedisError
from app.db import settings


def require_api_key(x_api_key: str = Header(..., alias="X-API-Key")):
    if not hmac.compare_digest(
        hashlib.sha256(x_api_key.encode()).digest(),
        hashlib.sha256(settings.api_key.encode()).digest(),
    ):
        raise HTTPException(401, "Invalid API key")
    return x_api_key


def sign_payload(secret: str, body: bytes, timestamp: str | None = None):
    ts = timestamp or str(int(time.time()))
    digest = hmac.new(
        secret.encode(), ts.encode() + b"." + body, hashlib.sha256
    ).hexdigest()
    return ts, "sha256=" + digest


def verify_signature(secret: str, body: bytes, timestamp: str, signature: str):
    try:
        if (
            abs(int(time.time()) - int(timestamp))
            > settings.webhook_timestamp_tolerance_seconds
        ):
            return False
    except (TypeError, ValueError):
        return False
    return hmac.compare_digest(sign_payload(secret, body, timestamp)[1], signature)


def validate_target_url(url: str):
    p = urlparse(url)
    if p.scheme not in {"http", "https"} or not p.hostname:
        raise ValueError("Only absolute http/https URLs are allowed")
    if p.username or p.password:
        raise ValueError("URL credentials are forbidden")
    host = p.hostname.rstrip(".").lower()
    if host == "localhost" or host.endswith(".localhost"):
        raise ValueError("Localhost is forbidden")
    try:
        ips = {ipaddress.ip_address(host)}
    except ValueError:
        try:
            ips = {
                ipaddress.ip_address(x[4][0])
                for x in socket.getaddrinfo(
                    host,
                    p.port or (443 if p.scheme == "https" else 80),
                    type=socket.SOCK_STREAM,
                )
            }
        except socket.gaierror as exc:
            raise ValueError("DNS lookup failed") from exc
    if not ips or any(not ip.is_global for ip in ips):
        raise ValueError("Private/reserved IP destinations are forbidden")
    return url


_LUA = "local n=redis.call('INCR',KEYS[1]); if n==1 then redis.call('EXPIRE',KEYS[1],ARGV[1]) end; return n"


class RateLimiter:
    def __init__(self, redis: Redis):
        self.redis = redis
        self.script = redis.register_script(_LUA)

    def check(self, identity: str):
        bucket = int(time.time() // settings.rate_limit_window_seconds)
        try:
            count = int(
                self.script(
                    keys=[f"rate:{identity}:{bucket}"],
                    args=[settings.rate_limit_window_seconds],
                )
            )
        except RedisError as exc:
            raise HTTPException(503, "Rate limiter unavailable") from exc
        if count > settings.rate_limit_requests:
            raise HTTPException(429, "Rate limit exceeded")


class CircuitOpenError(Exception):
    pass


class CircuitBreaker:
    def __init__(self, redis: Redis, threshold=5, reset=30):
        self.r = redis
        self.threshold = threshold
        self.reset = reset

    def before(self, host):
        k = "cb:" + host
        state = self.r.hgetall(k)
        if state.get("state") in ("open", "half_open"):
            if time.time() - float(state.get("opened_at", "0")) < self.reset:
                raise CircuitOpenError("Circuit open")
            if not self.r.set(k + ":probe", "1", nx=True, ex=10):
                raise CircuitOpenError("Half-open probe busy")
            self.r.hset(k, "state", "half_open")

    def success(self, host):
        self.r.delete("cb:" + host, "cb:" + host + ":probe")

    def failure(self, host):
        k = "cb:" + host
        p = self.r.pipeline()
        p.hincrby(k, "failures", 1)
        p.expire(k, 86400)
        n = int(p.execute()[0])
        if n >= self.threshold:
            self.r.hset(k, mapping={"state": "open", "opened_at": str(time.time())})
        self.r.delete(k + ":probe")
