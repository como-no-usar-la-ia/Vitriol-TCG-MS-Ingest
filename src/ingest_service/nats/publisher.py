"""Outbox relay for publishing events to NATS."""

import asyncio
import json
import logging

from nats.js import JetStreamContext

from ingest_service.config import get_settings
from ingest_service.database import get_session_factory
from ingest_service.db.outbox import OutboxRepository

logger = logging.getLogger(__name__)


class IngestOutboxRelay:
    """Relay that reads outbox and publishes to NATS.

    This implements the outbox pattern to reliably publish events.
    It runs in a background loop, polling for unpublished events.
    """

    def __init__(
        self,
        js: JetStreamContext,
        session_factory=None,
        batch_size: int = 100,
        poll_interval: float = 1.0,
        poison_interval: int = 60,
        max_retry_count: int | None = None,
    ) -> None:
        """Initialize outbox relay.

        Args:
            js: JetStream context
            session_factory: Factory for creating DB sessions
            batch_size: Max events to fetch per poll
            poll_interval: Seconds to wait between polls when no events
            poison_interval: Number of poll cycles between moving poison messages
            max_retry_count: Maximum retry count before poison (from settings, default: 5)
        """
        self._js = js
        self._settings = get_settings()
        self._session_factory = session_factory or get_session_factory()
        self._batch_size = batch_size or self._settings.outbox_relay_batch_size
        self._poll_interval = poll_interval or self._settings.outbox_relay_interval_seconds
        self._max_retry_count = max_retry_count or self._settings.outbox_max_retry_count
        self._poison_interval = poison_interval
        self._running = False
        self._poll_count = 0

    async def start(self) -> None:
        """Start the relay loop."""
        self._running = True
        logger.info("Outbox relay started for ingest")

        while self._running:
            try:
                if not self._running:
                    break

                # Periodically move poison messages
                self._poll_count += 1
                if self._poison_interval > 0 and self._poll_count >= self._poison_interval:
                    await self._move_poison_messages()
                    self._poll_count = 0

                published = await self._publish_pending()
                if not self._running:
                    break
                if published == 0:
                    await asyncio.sleep(self._poll_interval)
                else:
                    await asyncio.sleep(0.01)
            except Exception as e:
                logger.exception(f"Error in outbox relay: {e}")
                if not self._running:
                    break
                await asyncio.sleep(self._poll_interval)

    async def stop(self) -> None:
        """Stop the relay loop."""
        self._running = False
        logger.info("Outbox relay stopped for ingest")

    async def _publish_pending(self) -> int:
        """Publish pending events from outbox.

        Returns:
            Number of events published
        """
        async with self._session_factory() as session:
            repo = OutboxRepository(session)
            events = await repo.get_unpublished(limit=self._batch_size, max_retry_count=self._max_retry_count)

            if not events:
                return 0

            published = 0
            for event in events:
                try:
                    # Publish to NATS - publish only the payload, not the full envelope
                    await self._js.publish(
                        subject=event.topic,
                        payload=json.dumps(event.payload).encode(),
                        headers={
                            "event_id": str(event.event_id),
                            "event_type": event.event_type,
                        },
                    )

                    # Mark as published
                    await repo.mark_published(event.id)
                    published += 1
                    logger.debug(f"Published event {event.event_id} to {event.topic}")

                    # Commit per event
                    await session.commit()

                except Exception as e:
                    logger.error(f"Failed to publish event {event.id}: {e}")
                    await session.rollback()
                    await repo.increment_retry(event.id, str(e))
                    await session.commit()

            if published > 0:
                logger.info(f"Published {published} events for ingest")

            return published

    async def _move_poison_messages(self) -> None:
        """Move poison messages to outbox_poison table.

        Messages with retry_count >= max_retry_count are considered poison.
        """
        try:
            async with self._session_factory() as session:
                repo = OutboxRepository(session)
                moved = await repo.move_to_poison(
                    limit=self._settings.dlq_poison_message_limit,
                    max_retry_count=self._max_retry_count
                )
                if moved > 0:
                    logger.warning(f"Moved {moved} poison messages to outbox_poison table")
        except Exception as e:
            logger.error(f"Failed to move poison messages: {e}")
