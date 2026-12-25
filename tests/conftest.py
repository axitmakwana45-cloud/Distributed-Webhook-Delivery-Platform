import os

os.environ["API_KEY"] = "test-key"
os.environ["DATABASE_URL"] = "sqlite://"

import fakeredis
import pytest
from fastapi.testclient import TestClient
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool

from app import main, worker
from app.db import Base, get_db
from app.models import Event, Subscription


@pytest.fixture
def redis():
    # Same decode_responses setting as production.
    return fakeredis.FakeRedis(decode_responses=True)


@pytest.fixture
def Session():
    engine = create_engine(
        "sqlite://",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    Base.metadata.create_all(engine)
    return sessionmaker(bind=engine)


@pytest.fixture
def db(Session):
    with Session() as session:
        yield session


@pytest.fixture
def client(Session, redis, monkeypatch):
    def override():
        with Session() as session:
            yield session

    monkeypatch.setattr(main.Redis, "from_url", lambda *a, **k: redis)
    monkeypatch.setattr(main, "validate_target_url", lambda url: url)
    main.app.dependency_overrides[get_db] = override
    yield TestClient(main.app, headers={"X-API-Key": "test-key"})
    main.app.dependency_overrides.clear()


@pytest.fixture
def no_ssrf(monkeypatch):
    monkeypatch.setattr(worker, "validate_target_url", lambda url: url)


@pytest.fixture
def seeded(db):
    """One event and two subscribers."""
    event = Event(event_type="order.created", payload={"n": 1}, idempotency_key="k")
    subs = [
        Subscription(target_url=f"https://{h}.example/hook", secret="s" * 20)
        for h in ("a", "b")
    ]
    db.add_all([event, *subs])
    db.commit()
    return event
