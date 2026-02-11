"""Tests for Ingest Service NATS handlers."""

import json
import uuid
import pytest
from unittest.mock import AsyncMock, Mock, patch
from sqlalchemy import select

from ingest_service.nats.handlers import IngestCommandHandler, CONSUMER_NAME
from ingest_service.db.models import IngestionStatus, IngestionSource


class TestIngestCommandHandler:
    """Tests for IngestCommandHandler."""

    @pytest.mark.asyncio
    async def test_handle_submit_new_batch(self, db_session, sample_tenant, sample_ingest_submit_command):
        """Test handling submit command for new batch."""
        from mtcg_events.envelope import CommandEnvelope

        handler = IngestCommandHandler(db_session)

        envelope = CommandEnvelope(**sample_ingest_submit_command)
        await handler.handle_submit(envelope)
        await db_session.commit()

        # Verify batch was created
        from ingest_service.db.repository import IngestionRepository

        repo = IngestionRepository(db_session)
        batches = await repo.list_batches(sample_tenant, "test-user")

        assert len(batches) == 1
        batch = batches[0]
        assert batch.source == IngestionSource.PASTE.value
        assert batch.total_items == 2
        assert batch.status == IngestionStatus.PENDING.value

    @pytest.mark.asyncio
    async def test_handle_submit_idempotent(
        self, db_session, sample_tenant, sample_ingest_submit_command
    ):
        """Test idempotent handling of submit command."""
        from mtcg_events.envelope import CommandEnvelope

        handler = IngestCommandHandler(db_session)

        # First call
        envelope1 = CommandEnvelope(**sample_ingest_submit_command)
        await handler.handle_submit(envelope1)
        await db_session.commit()

        # Get the batch_id from first call
        from ingest_service.db.repository import IngestionRepository

        repo = IngestionRepository(db_session)
        batches = await repo.list_batches(sample_tenant, "test-user")
        first_batch_id = batches[0].id

        # Clear pending events (simulate outbox relay)
        from ingest_service.db.models import OutboxEvent

        await db_session.execute(OutboxEvent.__table__.delete())
        await db_session.commit()

        # Second call with same correlation/idempotency
        # Update with different items but same idempotency key
        sample_ingest_submit_command["payload"]["batch_id"] = str(uuid.uuid4())
        sample_ingest_submit_command["event_id"] = str(uuid.uuid4())
        sample_ingest_submit_command["payload"]["items"] = [
            {"raw_text": "Different Card", "quantity": 1}
        ]

        envelope2 = CommandEnvelope(**sample_ingest_submit_command)
        await handler.handle_submit(envelope2)
        await db_session.commit()

        # Should still have the original batch
        batch = await repo.get_batch(first_batch_id)
        assert batch is not None
        assert batch.total_items == 2  # Original count

    @pytest.mark.asyncio
    async def test_handle_submit_invalid_items_count(
        self, db_session, sample_tenant, sample_ingest_submit_command
    ):
        """Test handling submit with too many items."""
        from mtcg_events.envelope import CommandEnvelope

        handler = IngestCommandHandler(db_session)

        # Add too many items
        sample_ingest_submit_command["payload"]["items"] = [
            {"raw_text": f"Card {i}", "quantity": 1} for i in range(101)
        ]

        envelope = CommandEnvelope(**sample_ingest_submit_command)

        with pytest.raises(Exception):
            await handler.handle_submit(envelope)

    @pytest.mark.asyncio
    async def test_handle_submit_invalid_source(
        self, db_session, sample_tenant, sample_ingest_submit_command
    ):
        """Test handling submit with invalid source."""
        from mtcg_events.envelope import CommandEnvelope

        handler = IngestCommandHandler(db_session)

        sample_ingest_submit_command["payload"]["source"] = "invalid_source"

        envelope = CommandEnvelope(**sample_ingest_submit_command)

        with pytest.raises(Exception):
            await handler.handle_submit(envelope)

    @pytest.mark.asyncio
    async def test_already_processed(
        self, db_session, sample_tenant, sample_ingest_submit_command
    ):
        """Test that already processed commands are skipped."""
        from mtcg_events.envelope import CommandEnvelope

        handler = IngestCommandHandler(db_session)

        envelope = CommandEnvelope(**sample_ingest_submit_command)

        # Mark as processed
        await handler._processed_repo.mark_processed(
            str(envelope.event_id), CONSUMER_NAME
        )
        await db_session.commit()

        # Should be skipped
        await handler.handle_submit(envelope)
        await db_session.commit()

        # No batch should be created
        from ingest_service.db.repository import IngestionRepository

        repo = IngestionRepository(db_session)
        batches = await repo.list_batches(sample_tenant, "test-user")
        assert len(batches) == 0


class TestIngestEventPublishing:
    """Tests for event publishing in handlers."""

    @pytest.mark.asyncio
    async def test_publish_accepted(self, db_session, sample_tenant):
        """Test publishing accepted event."""
        from ingest_service.nats.handlers import IngestCommandHandler
        from mtcg_events.types import IngestionSource

        handler = IngestCommandHandler(db_session)

        batch_id = uuid.uuid4()

        await handler._publish_accepted(
            batch_id=batch_id,
            tenant_id=str(sample_tenant),
            user_id="test-user",
            source=IngestionSource.PASTE,
            item_count=5,
            correlation_id="test-correlation",
            idempotency_key="test-key",
        )

        await db_session.commit()

        # Check outbox
        from ingest_service.db.models import OutboxEvent

        result = await db_session.execute(
            select(OutboxEvent).where(
                OutboxEvent.service_name == "ingest",
                OutboxEvent.event_type == "evt.ingest.accepted.v1",
            )
        )
        events = result.scalars().all()

        assert len(events) == 1
        event = events[0]
        assert event.tenant_id == str(sample_tenant)
        assert event.user_id == "test-user"
        assert event.published is False

    @pytest.mark.asyncio
    async def test_publish_failed(self, db_session, sample_tenant):
        """Test publishing failed event."""
        from ingest_service.nats.handlers import IngestCommandHandler
        from mtcg_events.types import IngestionSource

        handler = IngestCommandHandler(db_session)

        batch_id = uuid.uuid4()

        await handler._publish_failed(
            batch_id=batch_id,
            tenant_id=str(sample_tenant),
            user_id="test-user",
            source=IngestionSource.PASTE,
            error_code="VALIDATION_ERROR",
            error_message="Invalid card format",
            correlation_id="test-correlation",
            idempotency_key="test-key",
        )

        await db_session.commit()

        # Check outbox
        from ingest_service.db.models import OutboxEvent
        from sqlalchemy import select

        result = await db_session.execute(
            select(OutboxEvent).where(
                OutboxEvent.service_name == "ingest",
                OutboxEvent.event_type == "evt.ingest.failed.v1",
            )
        )
        events = result.scalars().all()

        assert len(events) == 1
        event = events[0]
        assert event.tenant_id == str(sample_tenant)
        assert event.user_id == "test-user"
        assert event.published is False

        # Check payload - payload is the entire event envelope as JSON
        import json
        envelope = json.loads(event.payload) if isinstance(event.payload, str) else event.payload
        payload = envelope.get("payload", {})
        assert payload["batch_id"] == str(batch_id)
        assert payload["error_code"] == "VALIDATION_ERROR"
        assert payload["error_message"] == "Invalid card format"
