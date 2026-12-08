"""
SQLAlchemy engine / session plumbing shared by all services.
Each service calls init_db() once on startup, which creates any tables
declared in shared.models that don't exist yet (safe / idempotent).
"""
import logging

from sqlalchemy import create_engine
from sqlalchemy.orm import DeclarativeBase, sessionmaker
from tenacity import retry, stop_after_attempt, wait_fixed

from shared.config import get_settings

logger = logging.getLogger(__name__)

settings = get_settings()

engine = create_engine(settings.database_url, pool_pre_ping=True, future=True)
SessionLocal = sessionmaker(bind=engine, autoflush=False, autocommit=False, future=True)


class Base(DeclarativeBase):
    pass


@retry(wait=wait_fixed(2), stop=stop_after_attempt(20), reraise=True)
def init_db() -> None:
    """Create tables if they don't exist yet. Retries while postgres warms up."""
    # Import models here so Base.metadata is fully populated before create_all.
    from shared import models  # noqa: F401

    Base.metadata.create_all(bind=engine)
    logger.info("Database tables ensured")


def get_db():
    """FastAPI dependency that yields a scoped session and always closes it."""
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()
