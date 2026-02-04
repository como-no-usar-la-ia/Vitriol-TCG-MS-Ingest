"""NATS consumer for Ingest Service commands."""

import asyncio
import logging
import json

from mtcg_events.envelope import CommandEnvelope
from mtcg_nats_common import BaseConsumer
from sqlalchemy.ext.asyncio import AsyncSession

from ingest_service.config import get_settings
from ingest_service.database import get_db_context
from ingest_service.nats.handlers import IngestCommandHandler

logger = logging.getLogger(__name__)


class IngestCommandConsumer(BaseConsumer):
    """Consumer for cmd.ingest.submit.v1 commands.

    Pulls commands from NATS and processes them using the IngestCommandHandler.
    """

    def __init__(self, manager=None) -> None:
        """Initialize consumer.

        Args:
            manager: NATS service manager
        """
        super().__init__(manager=manager)
        self._settings = get_settings()

    @property
    def consumer_name(self) -> str:
        """Get consumer name for durable subscription."""
        return "ingest-service-cmd"

    @property
    def stream(self) -> str:
        """Get NATS stream name."""
        return "S_CMD"

    @property
    def subject(self) -> str:
        """Get subject to consume from."""
        return "cmd.ingest.>"

    @property
    def batch_size(self) -> int:
        """Number of messages to fetch per batch."""
        return self._settings.consumer_fetch_size

    @property
    def fetch_timeout_seconds(self) -> int:
        """Timeout in seconds for fetch operation."""
        return self._settings.consumer_timeout_ms // 1000

    @property
    def max_deliveries(self) -> int:
        """Maximum message delivery count before DLQ."""
        return self._settings.nats_max_deliver

    async def process_message(self, msg) -> None:
        """Process a single command message.

        Args:
            msg: NATS message with data, ack, nak methods
        """
        data = msg.data
        subject = msg.subject

        logger.debug(f"Processing message from {subject}")

        # Parse command envelope
        try:
            envelope_dict = json.loads(data)
            envelope = CommandEnvelope(**envelope_dict)
        except Exception as e:
            logger.error(f"Failed to parse command envelope: {e}")
            # Don't retry malformed messages
            return

        # Route to handler based on command type
        if envelope.event_type == "cmd.ingest.submit.v1":
            async with get_db_context() as session:
                handler = IngestCommandHandler(session)
                await handler.handle_submit(envelope)
                await session.commit()
        else:
            logger.warning(f"Unknown command type: {envelope.event_type}")
