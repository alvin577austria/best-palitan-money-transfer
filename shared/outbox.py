"""
Transactional outbox: write side (add_outbox_event) and relay (OutboxRelay).

Write side
    Call add_outbox_event() inside the same Session/transaction that writes
    your business row, then commit once. The event is persisted atomically
    with the business change.

Relay side
    OutboxRelay runs as a background asyncio task. Each tick it locks a batch
    of unpublished rows for its producer (FOR UPDATE SKIP LOCKED, so several
    replicas of a service never publish the same row twice at once), sends
    them to Kafka in id order, stamps published_at and commits.

Guarantee: at-least-once. If the process dies after Kafka accepted a message
but before the commit, the row is published again on restart. Consumers must
therefore be idempotent (see the unique constraints on payments/notifications).
"""
import asyncio
import json
import logging
from datetime import datetime, timezone
from typing import Any

from sqlalchemy import select

from shared.db import SessionLocal
from shared.kafka_utils import KafkaProducerClient
from shared.models import OutboxEvent

logger = logging.getLogger(__name__)


def add_outbox_event(db, *, producer: str, topic: str, key: str | None, event: dict[str, Any]) -> OutboxEvent:
    """Stage an outbox row on `db`. The caller owns the commit."""
    row = OutboxEvent(producer=producer, topic=topic, event_key=key, payload=json.dumps(event, default=str))
    db.add(row)
    return row


class OutboxRelay:
    def __init__(
        self,
        producer_name: str,
        kafka: KafkaProducerClient,
        poll_interval_seconds: float = 0.5,
        batch_size: int = 50,
    ):
        self._producer_name = producer_name
        self._kafka = kafka
        self._poll_interval = poll_interval_seconds
        self._batch_size = batch_size
        self._task: asyncio.Task | None = None

    async def start(self) -> None:
        self._task = asyncio.create_task(self._run(), name=f"outbox-relay:{self._producer_name}")
        logger.info("Outbox relay started for '%s'", self._producer_name)

    async def stop(self) -> None:
        if self._task is not None:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
            logger.info("Outbox relay stopped for '%s'", self._producer_name)

    async def _run(self) -> None:
        while True:
            try:
                published = await self.drain_once()
                # Busy: go straight back for the next batch. Idle: sleep.
                if published == 0:
                    await asyncio.sleep(self._poll_interval)
            except asyncio.CancelledError:
                raise
            except Exception:  # noqa: BLE001 - keep the relay alive across Kafka/DB blips
                logger.exception("Outbox relay tick failed; retrying")
                await asyncio.sleep(max(self._poll_interval, 1.0))

    async def drain_once(self) -> int:
        """Publish one batch. Returns the number of events published."""
        db = SessionLocal()
        published = 0
        try:
            rows = (
                db.execute(
                    select(OutboxEvent)
                    .where(OutboxEvent.producer == self._producer_name, OutboxEvent.published_at.is_(None))
                    .order_by(OutboxEvent.id)
                    .limit(self._batch_size)
                    .with_for_update(skip_locked=True)
                )
                .scalars()
                .all()
            )
            for row in rows:
                try:
                    await self._kafka.send(row.topic, json.loads(row.payload), key=row.event_key)
                except Exception:  # noqa: BLE001
                    # Stop at the first failure so later events never overtake this one.
                    # Rows already sent in this batch still get committed below.
                    logger.exception("Failed to publish outbox event id=%s to %s", row.id, row.topic)
                    break
                row.published_at = datetime.now(timezone.utc)
                published += 1
            db.commit()
        except Exception:
            db.rollback()
            raise
        finally:
            db.close()
        return published
