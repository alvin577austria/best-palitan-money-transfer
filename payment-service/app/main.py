import logging
from contextlib import asynccontextmanager

from fastapi import FastAPI

from shared.config import get_settings
from shared.db import init_db
from shared.kafka_utils import KafkaConsumerWorker, KafkaProducerClient
from shared.outbox import OutboxRelay

from .consumer import PRODUCER_NAME, make_handler

settings = get_settings()

logging.basicConfig(level=settings.log_level)
logger = logging.getLogger("payment-service")

producer = KafkaProducerClient(settings.kafka_bootstrap_servers)
outbox_relay = OutboxRelay(
    PRODUCER_NAME,
    producer,
    poll_interval_seconds=settings.outbox_poll_interval_seconds,
    batch_size=settings.outbox_batch_size,
)
transfer_consumer: KafkaConsumerWorker | None = None


@asynccontextmanager
async def lifespan(app: FastAPI):
    global transfer_consumer
    logger.info("Starting payment-service...")
    init_db()
    await producer.start()
    await outbox_relay.start()

    transfer_consumer = KafkaConsumerWorker(
        topic=settings.topic_transfer_requested,
        group_id=settings.payment_service_group_id,
        bootstrap_servers=settings.kafka_bootstrap_servers,
        handler=make_handler(
            producer, settings.topic_payment_started, settings.topic_payment_result
        ),
    )
    await transfer_consumer.start()
    logger.info("payment-service ready")
    yield
    logger.info("Shutting down payment-service...")
    if transfer_consumer is not None:
        await transfer_consumer.stop()
    await outbox_relay.stop()
    await producer.stop()


app = FastAPI(title="Payment Service", version="1.1.0", lifespan=lifespan)


@app.get("/health", tags=["health"])
def health():
    return {"status": "ok", "service": "payment-service"}
