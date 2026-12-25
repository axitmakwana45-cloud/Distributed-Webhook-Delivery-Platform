import pytest

from app.security import CircuitBreaker, CircuitOpenError


def trip(breaker, host="h"):
    for _ in range(breaker.threshold):
        breaker.failure(host)


def test_opens_after_threshold(redis):
    breaker = CircuitBreaker(redis)
    trip(breaker)
    with pytest.raises(CircuitOpenError):
        breaker.before("h")


def test_half_open_allows_one_probe(redis):
    breaker = CircuitBreaker(redis, reset=0)
    trip(breaker)
    breaker.before("h")
    with pytest.raises(CircuitOpenError):
        breaker.before("h")


def test_success_closes(redis):
    breaker = CircuitBreaker(redis)
    trip(breaker)
    breaker.success("h")
    breaker.before("h")
