"""
Thin async Kafka helpers built on aiokafka, shared by every service.

Design notes:
- One AIOKafkaProducer per process, started on FastAPI startup, stopped on shutdown.
- Consumers run as a background asyncio task per topic, started on startup and
  cancelled on shutdown. A handler callback receives the decoded JSON payload.
- Both producer.start() and the consumer connection retry with backoff so
  services can boot before Kafka has fully finished electing itself in
  docker-compose, without needing an extra wait-for-it container.
"""
import asyncio
import json
import logging
from collections.abc import Awaitable, Callable
from typing import Any

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer
from aiokafka.errors import KafkaConnectionError

logger = logging.getLogger(__name__)

Handler = Callable[[dict[str, Any]], Awaitable[None]]


def _serialize(value: dict[str, Any]) -> bytes:
    return json.dumps(value, default=str).encode("utf-8")


def _deserialize(raw: bytes) -> dict[str, Any]:
    return json.loads(raw.decode("utf-8"))


class KafkaProducerClient:
    def __init__(self, bootstrap_servers: str):
        self._bootstrap_servers = bootstrap_servers
        self._producer: AIOKafkaProducer | None = None

    async def start(self, retries: int = 15, delay_seconds: float = 2.0) -> None:
        attempt = 0
        while True:
            attempt += 1
            try:
                self._producer = AIOKafkaProducer(
                    bootstrap_servers=self._bootstrap_servers,
                    value_serializer=_serialize,
                    key_serializer=lambda k: k.encode("utf-8") if k is not None else None,
                )
                await self._producer.start()
                logger.info("Kafka producer connected to %s", self._bootstrap_servers)
                return
            except KafkaConnectionError:
                if attempt >= retries:
                    raise
                logger.warning(
                    "Kafka not ready yet (attempt %s/%s), retrying in %ss",
                    attempt,
                    retries,
                    delay_seconds,
                )
                await asyncio.sleep(delay_seconds)

    async def stop(self) -> None:
        if self._producer is not None:
            await self._producer.stop()
            logger.info("Kafka producer stopped")

    async def send(self, topic: str, value: dict[str, Any], key: str | None = None) -> None:
        if self._producer is None:
            raise RuntimeError("KafkaProducerClient.start() must be called before send()")
        await self._producer.send_and_wait(topic, value=value, key=key)
        logger.info("Published event to %s: %s", topic, value.get("event_type"))


class KafkaConsumerWorker:
    """Runs one topic/group consumer loop as a background asyncio task."""

    def __init__(self, topic: str, group_id: str, bootstrap_servers: str, handler: Handler):
        self._topic = topic
        self._group_id = group_id
        self._bootstrap_servers = bootstrap_servers
        self._handler = handler
        self._consumer: AIOKafkaConsumer | None = None
        self._task: asyncio.Task | None = None

    async def start(self) -> None:
        self._consumer = AIOKafkaConsumer(
            self._topic,
            bootstrap_servers=self._bootstrap_servers,
            group_id=self._group_id,
            value_deserializer=_deserialize,
            auto_offset_reset="earliest",
            enable_auto_commit=True,
        )
        await self._connect_with_retry()
        self._task = asyncio.create_task(self._run(), name=f"kafka-consumer:{self._topic}")

    async def _connect_with_retry(self, retries: int = 15, delay_seconds: float = 2.0) -> None:
        attempt = 0
        while True:
            attempt += 1
            try:
                await self._consumer.start()
                logger.info(
                    "Kafka consumer subscribed to '%s' (group=%s)", self._topic, self._group_id
                )
                return
            except KafkaConnectionError:
                if attempt >= retries:
                    raise
                logger.warning(
                    "Kafka not ready yet for consumer on '%s' (attempt %s/%s), retrying in %ss",
                    self._topic,
                    attempt,
                    retries,
                    delay_seconds,
                )
                await asyncio.sleep(delay_seconds)

    async def _run(self) -> None:
        assert self._consumer is not None
        try:
            async for message in self._consumer:
                try:
                    await self._handler(message.value)
                except Exception:  # noqa: BLE001 - keep the consumer loop alive
                    logger.exception(
                        "Error handling message from topic %s (offset=%s)",
                        self._topic,
                        message.offset,
                    )
        except asyncio.CancelledError:
            logger.info("Consumer loop for '%s' cancelled", self._topic)
            raise

    async def stop(self) -> None:
        if self._task is not None:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
        if self._consumer is not None:
            await self._consumer.stop()
            logger.info("Kafka consumer for '%s' stopped", self._topic)
