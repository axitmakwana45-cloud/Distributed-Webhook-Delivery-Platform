import time

from app.security import sign_payload, verify_signature

SECRET = "s" * 20


def test_valid_signature():
    ts, sig = sign_payload(SECRET, b"body")
    assert verify_signature(SECRET, b"body", ts, sig)


def test_tampering_is_rejected():
    ts, sig = sign_payload(SECRET, b"body")
    assert not verify_signature(SECRET, b"other", ts, sig)
    assert not verify_signature("wrong" * 4, b"body", ts, sig)


def test_old_or_bad_timestamp_is_rejected():
    ts, sig = sign_payload(SECRET, b"body", str(int(time.time()) - 3600))
    assert not verify_signature(SECRET, b"body", ts, sig)
    assert not verify_signature(SECRET, b"body", "abc", sig)
