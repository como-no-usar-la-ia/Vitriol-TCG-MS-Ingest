"""Event handlers for Ingest Service."""

import json
import logging
import uuid
from datetime import UTC, datetime

from mtcg_events.envelope import CommandEnvelope
from mtcg_events.commands.ingest import IngestSubmitCommand, IngestItemPayload
from mtcg_events.events.ingest import IngestAcceptedEvent, IngestFailedEvent
from mtcg_events.types import IngestionSource
from sqlalchemy.ext.asyncio import AsyncSession

from ingest_service.config import get_settings
from ingest_service.db.outbox import OutboxRepository
from ingest_service.db.repository import IngestionRepository, IngestionItemInput
from ingest_service.db.outbox import IngestProcessedEventRepository

logger = logging.getLogger(__name__)

CONSUMER_NAME = "ingest-service-cmd"


class IngestCommandHandler:
    """Handler for ingest submit commands.

    Processes cmd.ingest.submit.v1 commands from NATS.
    Validates the submission and publishes evt.ingest.accepted.v1
    or evt.ingest.failed.v1 events.
    """

    def __init__(self, session: AsyncSession) -> None:
        """Initialize handler.

        Args:
            session: Database session
        """
        self._session = session
        self._ingestion_repo = IngestionRepository(session)
        self._outbox_repo = OutboxRepository(session)
        self._processed_repo = IngestProcessedEventRepository(session)
        self._settings = get_settings()

    async def handle_submit(self, envelope: CommandEnvelope) -> None:
        """Handle cmd.ingest.submit.v1.

        Args:
            envelope: Command envelope
        """
        # Check idempotency
        if await self._processed_repo.is_processed(str(envelope.event_id), CONSUMER_NAME):
            logger.debug(f"Command {envelope.event_id} already processed, skipping")
            return

        logger.info(
            f"Processing ingest submit command: batch_id={envelope.payload.get('batch_id')}"
        )

        # Extract command data
        batch_id_str = envelope.payload.get("batch_id")
        source_str = envelope.payload.get("source")
        tcg = envelope.payload.get("tcg")
        items_data = envelope.payload.get("items", [])

        try:
            # Parse batch_id
            batch_id = uuid.UUID(batch_id_str) if batch_id_str else uuid.uuid4()

            # Validate source
            try:
                source = IngestionSource(source_str)
            except ValueError:
                raise ValueError(f"Invalid source: {source_str}")

            # Validate items
            if not items_data or len(items_data) > self._settings.max_items_per_batch:
                raise ValueError(
                    f"Items count must be between 1 and {self._settings.max_items_per_batch}"
                )

            # Convert items to IngestionItemInput
            items = [
                IngestionItemInput(
                    raw_text=item["raw_text"],
                    quantity=item.get("quantity", 1),
                    metadata=item.get("metadata"),
                )
                for item in items_data
            ]

            # Get tenant_id
            try:
                tenant_id = uuid.UUID(envelope.tenant_id)
            except (ValueError, AttributeError):
                tenant_id = uuid.UUID(self._settings.default_tenant_id)

            # Check for idempotency key collision
            if envelope.idempotency_key:
                existing = await self._ingestion_repo.get_batch_by_idempotency_key(
                    envelope.idempotency_key
                )
                if existing:
                    # Already processed - publish accepted event with existing batch_id
                    await self._publish_accepted(
                        batch_id=existing.id,
                        tenant_id=envelope.tenant_id,
                        user_id=envelope.user_id,
                        source=source,
                        item_count=existing.total_items,
                        correlation_id=envelope.correlation_id,
                        idempotency_key=envelope.idempotency_key,
                    )
                    await self._processed_repo.mark_processed(
                        str(envelope.event_id), CONSUMER_NAME
                    )
                    logger.info(f"Returning existing batch {existing.id} for idempotent request")
                    return

            # Create ingestion batch
            created_batch_id = await self._ingestion_repo.create_batch(
                tenant_id=tenant_id,
                user_id=envelope.user_id,
                source=source.value,
                items=items,
                correlation_id=envelope.correlation_id,
                idempotency_key=envelope.idempotency_key,
            )

            # Publish accepted event
            await self._publish_accepted(
                batch_id=created_batch_id,
                tenant_id=envelope.tenant_id,
                user_id=envelope.user_id,
                source=source,
                item_count=len(items),
                correlation_id=envelope.correlation_id,
                idempotency_key=envelope.idempotency_key or str(created_batch_id),
            )

            # Mark as processed
            await self._processed_repo.mark_processed(str(envelope.event_id), CONSUMER_NAME)

            logger.info(
                f"Processed ingest submit command: batch_id={created_batch_id}, "
                f"items={len(items)}"
            )

        except Exception as e:
            logger.error(f"Error processing ingest submit command: {e}")
            # Publish failed event — use safe fallback for source since it may be invalid
            try:
                safe_source = IngestionSource(source_str) if source_str else IngestionSource.PASTE
            except ValueError:
                safe_source = IngestionSource.PASTE
            await self._publish_failed(
                batch_id=uuid.uuid4(),  # New ID for failed batch
                tenant_id=envelope.tenant_id,
                user_id=envelope.user_id,
                source=safe_source,
                error_code="VALIDATION_ERROR",
                error_message=str(e),
                correlation_id=envelope.correlation_id,
                idempotency_key=envelope.idempotency_key or str(uuid.uuid4()),
            )
            raise

    async def _publish_accepted(
        self,
        batch_id: uuid.UUID,
        tenant_id: str,
        user_id: str,
        source: IngestionSource,
        item_count: int,
        correlation_id: str,
        idempotency_key: str,
    ) -> None:
        """Publish evt.ingest.accepted.v1.

        Args:
            batch_id: Batch UUID
            tenant_id: Tenant ID
            user_id: User ID
            source: Ingestion source
            item_count: Number of items
            correlation_id: Correlation ID
            idempotency_key: Idempotency key
        """
        event_id = uuid.uuid4()
        now = datetime.now(UTC)

        event = IngestAcceptedEvent.create(
            event_id=event_id,
            occurred_at=now,
            tenant_id=tenant_id,
            user_id=user_id,
            correlation_id=correlation_id,
            idempotency_key=idempotency_key,
            batch_id=batch_id,
            source=source,
            item_count=item_count,
        )
        await self._outbox_repo.insert(event)
        logger.debug(f"Enqueued ingest.accepted event for batch_id={batch_id}")

    async def _publish_failed(
        self,
        batch_id: uuid.UUID,
        tenant_id: str,
        user_id: str,
        source: IngestionSource,
        error_code: str,
        error_message: str,
        correlation_id: str,
        idempotency_key: str,
    ) -> None:
        """Publish evt.ingest.failed.v1.

        Args:
            batch_id: Batch UUID
            tenant_id: Tenant ID
            user_id: User ID
            source: Ingestion source
            error_code: Error code
            error_message: Error message
            correlation_id: Correlation ID
            idempotency_key: Idempotency key
        """
        event_id = uuid.uuid4()
        now = datetime.now(UTC)

        event = IngestFailedEvent.create(
            event_id=event_id,
            occurred_at=now,
            tenant_id=tenant_id,
            user_id=user_id,
            correlation_id=correlation_id,
            idempotency_key=idempotency_key,
            batch_id=batch_id,
            source=source,
            error_code=error_code,
            error_message=error_message,
        )
        await self._outbox_repo.insert(event)
        logger.debug(f"Enqueued ingest.failed event: {error_code}")
