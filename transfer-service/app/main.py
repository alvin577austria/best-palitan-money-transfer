import logging
from contextlib import asynccontextmanager

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware

from shared.config import get_settings
from shared.db import init_db
from shared.kafka_utils import KafkaConsumerWorker, KafkaProducerClient
from shared.outbox import OutboxRelay

from .api import router
from .consumer import handle_payment_result, handle_payment_started
from .crud import PRODUCER_NAME

settings = get_settings()

logging.basicConfig(level=settings.log_level)
logger = logging.getLogger("transfer-service")

producer = KafkaProducerClient(settings.kafka_bootstrap_servers)
outbox_relay = OutboxRelay(
    PRODUCER_NAME,
    producer,
    poll_interval_seconds=settings.outbox_poll_interval_seconds,
    batch_size=settings.outbox_batch_size,
)
status_consumer = KafkaConsumerWorker(
    topic=settings.topic_payment_result,
    group_id=settings.transfer_status_group_id,
    bootstrap_servers=settings.kafka_bootstrap_servers,
    handler=handle_payment_result,
)
processing_consumer = KafkaConsumerWorker(
    topic=settings.topic_payment_started,
    group_id=settings.transfer_processing_group_id,
    bootstrap_servers=settings.kafka_bootstrap_servers,
    handler=handle_payment_started,
)


@asynccontextmanager
async def lifespan(app: FastAPI):
    logger.info("Starting transfer-service...")
    init_db()
    await producer.start()
    await outbox_relay.start()
    await status_consumer.start()
    await processing_consumer.start()
    logger.info("transfer-service ready")
    yield
    logger.info("Shutting down transfer-service...")
    await processing_consumer.stop()
    await status_consumer.stop()
    await outbox_relay.stop()
    await producer.stop()


app = FastAPI(title="Transfer Service", version="1.1.0", lifespan=lifespan)

origins = ["*"] if settings.allowed_origins == "*" else settings.allowed_origins.split(",")
app.add_middleware(
    CORSMiddleware,
    allow_origins=origins,
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

app.include_router(router)


@app.get("/health", tags=["health"])
def health():
    return {"status": "ok", "service": "transfer-service"}
