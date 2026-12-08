import logging
import uuid
from contextlib import asynccontextmanager

from fastapi import Depends, FastAPI, Query
from sqlalchemy import select
from sqlalchemy.orm import Session

from shared.config import get_settings
from shared.db import get_db, init_db
from shared.kafka_utils import KafkaConsumerWorker
from shared.models import Notification
from shared.schemas import NotificationResponse

from .consumer import handle_payment_result

settings = get_settings()

logging.basicConfig(level=settings.log_level)
logger = logging.getLogger("notification-service")

payment_result_consumer: KafkaConsumerWorker | None = None


@asynccontextmanager
async def lifespan(app: FastAPI):
    global payment_result_consumer
    logger.info("Starting notification-service...")
    init_db()

    payment_result_consumer = KafkaConsumerWorker(
        topic=settings.topic_payment_result,
        group_id=settings.notification_service_group_id,
        bootstrap_servers=settings.kafka_bootstrap_servers,
        handler=handle_payment_result,
    )
    await payment_result_consumer.start()
    logger.info("notification-service ready")
    yield
    logger.info("Shutting down notification-service...")
    if payment_result_consumer is not None:
        await payment_result_consumer.stop()


app = FastAPI(title="Notification Service", version="1.0.0", lifespan=lifespan)


@app.get("/health", tags=["health"])
def health():
    return {"status": "ok", "service": "notification-service"}


@app.get("/api/v1/notifications", response_model=list[NotificationResponse], tags=["notifications"])
def list_notifications(
    transfer_id: uuid.UUID | None = Query(default=None),
    limit: int = Query(default=20, ge=1, le=100),
    db: Session = Depends(get_db),
):
    """Debugging/demo endpoint so you can see what would have been emailed/texted."""
    stmt = select(Notification).order_by(Notification.created_at.desc()).limit(limit)
    if transfer_id is not None:
        stmt = stmt.where(Notification.transfer_id == transfer_id)
    return list(db.execute(stmt).scalars().all())
