from sqlalchemy import create_engine
from sqlalchemy.orm import DeclarativeBase, sessionmaker
from pydantic_settings import BaseSettings, SettingsConfigDict
from functools import lru_cache

class Settings(BaseSettings):
    app_name: str = "Distributed Webhook Delivery Platform"
    api_key: str = "change-this-api-key"
    database_url: str = "postgresql+psycopg://postgres:postgres@db:5432/webhooks"
    redis_url: str = "redis://redis:6379/0"
    webhook_timeout_seconds: float = 10
    webhook_timestamp_tolerance_seconds: int = 300
    rate_limit_requests: int = 100
    rate_limit_window_seconds: int = 60
    redis_stream_name: str = "webhook:events"
    redis_consumer_group: str = "webhook-workers"
    worker_consumer_name: str = "worker-1"
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

@lru_cache
def get_settings(): return Settings()
settings = get_settings()

class Base(DeclarativeBase): pass
engine = create_engine(settings.database_url, pool_pre_ping=True)
SessionLocal = sessionmaker(bind=engine, autoflush=False, autocommit=False)
def get_db():
    db = SessionLocal()
    try: yield db
    finally: db.close()
