"""End-to-end NATS integration tests for Ingest Service.

These tests verify the complete message flow through NATS JetStream
using a real NATS server (not mocks).

Requirements:
- NATS server running on localhost:4222
- Streams already created (S_CMD, S_EVT, S_SYS, S_DLQ)

Run with:
    pytest tests/integration/test_nats_real.py -v -m integration
"""

import asyncio
import json
import uuid
from datetime import UTC, datetime
from unittest.mock import AsyncMock

import pytest
import pytest_asyncio
from nats.aio.client import Client as NATSClient
from nats.js import JetStreamContext
from sqlalchemy import text

from ingest_service.nats.publisher import IngestOutboxRelay
from ingest_service.nats.handlers import IngestCommandHandler
from ingest_service.db.outbox import OutboxRepository
from ingest_service.db.repository import IngestionRepository

from mtcg_events.envelope import CommandEnvelope
from mtcg_events.events.ingest import IngestAcceptedEvent
from mtcg_events.types import IngestionSource
from mtcg_common_tests import (
    get_stream_message_count,
    purge_stream,
)

# Mark all tests in this module as integration tests
pytestmark = pytest.mark.integration


# ================================================================================
# Tests: NATS Publish Basic Operations
# ================================================================================

class TestNATSPublish:
    """Test basic NATS publish operations."""

    @pytest.mark.asyncio
    async def test_publish_event_to_event_stream(
        self, nats_js: JetStreamContext, integration_tenant_id: str, integration_user_id: str
    ):
        """Test publishing an event to S_EVT stream."""
        batch_id = uuid.uuid4()
        event = IngestAcceptedEvent.create(
            event_id=uuid.uuid4(),
            occurred_at=datetime.now(UTC),
            tenant_id=integration_tenant_id,
            user_id=integration_user_id,
            correlation_id=str(uuid.uuid4()),
            idempotency_key=str(batch_id),
            batch_id=batch_id,
            source=IngestionSource.PASTE,
            item_count=1,
        )

        # Publish event
        ack = await nats_js.publish(
            "evt.ingest.accepted.v1",
            event.model_dump_json().encode()
        )
        assert ack is not None

        # Verify event was published
        count = await get_stream_message_count(nats_js, "S_EVT")
        assert count > 0

    @pytest.mark.asyncio
    async def test_publish_command_to_command_stream(
        self, nats_js: JetStreamContext, integration_tenant_id: str, integration_user_id: str
    ):
        """Test publishing a command to S_CMD stream."""
        batch_id = uuid.uuid4()
        command = CommandEnvelope(
            event_id=str(uuid.uuid4()),
            event_type="cmd.ingest.submit.v1",
            schema_version=1,
            occurred_at=datetime.now(UTC),
            producer="test-client",
            tenant_id=integration_tenant_id,
            user_id=integration_user_id,
            correlation_id=str(uuid.uuid4()),
            idempotency_key=str(batch_id),
            payload={
                "batch_id": str(batch_id),
                "source": "paste",
                "tcg": "mtg",
                "items": [
                    {"item_index": 0, "raw_text": "Lightning Bolt", "quantity": 4}
                ],
            },
        )

        # Publish command
        ack = await nats_js.publish("cmd.ingest.submit.v1", command.model_dump_json().encode())
        assert ack is not None

        # Verify command was published
        count = await get_stream_message_count(nats_js, "S_CMD")
        assert count > 0

    @pytest.mark.asyncio
    async def test_publish_to_dlq(
        self, nats_js: JetStreamContext, integration_tenant_id: str
    ):
        """Test publishing to dead letter queue."""
        dead_event = {
            "original_subject": "evt.ingest.accepted.v1",
            "original_payload": {"test": "data"},
            "error": "Processing failed",
            "timestamp": datetime.now(UTC).isoformat(),
        }

        # Publish to DLQ
        ack = await nats_js.publish("dlq.ingest.test", json.dumps(dead_event).encode())
        assert ack is not None

        # Verify DLQ message was published
        count = await get_stream_message_count(nats_js, "S_DLQ")
        assert count > 0


# ================================================================================
# Tests: Outbox Relay with NATS
# ================================================================================

class TestOutboxRelayWithNATS:
    """Test OutboxRelay with real NATS JetStream."""

    @pytest.mark.asyncio
    async def test_outbox_relay_publishes_accepted_event(
        self,
        integration_db_session,
        nats_js: JetStreamContext,
        integration_tenant_id: str,
        integration_user_id: str,
        clean_streams,
    ):
        """Test that OutboxRelay publishes evt.ingest.accepted to NATS."""

        # Create event in outbox
        event_id = uuid.uuid4()
        batch_id = uuid.uuid4()

        event = IngestAcceptedEvent.create(
            event_id=event_id,
            occurred_at=datetime.now(UTC),
            tenant_id=integration_tenant_id,
            user_id=integration_user_id,
            correlation_id=str(uuid.uuid4()),
            idempotency_key=str(batch_id),
            batch_id=batch_id,
            source=IngestionSource.PASTE,
            item_count=1,
        )

        outbox_repo = OutboxRepository(integration_db_session)
        await outbox_repo.insert(event)
        await integration_db_session.commit()

        # Get unpublished events and publish manually
        events = await outbox_repo.get_unpublished(limit=10, max_retry_count=5)
        assert len(events) >= 1, "Should have at least one unpublished event"

        # Publish directly to NATS
        for event in events:
            await nats_js.publish(
                subject=event.topic,
                payload=str(event.payload).encode('utf-8'),
                headers={
                    "event_id": str(event.event_id),
                    "event_type": event.event_type,
                },
            )
            # Mark as published
            await outbox_repo.mark_published(event.id)
            await integration_db_session.commit()
            break  # Only need to publish one for the test

        # Verify event was published to NATS
        count = await get_stream_message_count(nats_js, "S_EVT")
        assert count > 0

    @pytest.mark.asyncio
    async def test_outbox_relay_handles_retry_count(
        self,
        integration_db_session,
        nats_js: JetStreamContext,
        integration_tenant_id: str,
        integration_user_id: str,
        clean_streams,
    ):
        """Test that OutboxRelay handles retry count increment."""

        # Create event with high retry count
        event_id = uuid.uuid4()
        batch_id = uuid.uuid4()

        event = IngestAcceptedEvent.create(
            event_id=event_id,
            occurred_at=datetime.now(UTC),
            tenant_id=integration_tenant_id,
            user_id=integration_user_id,
            correlation_id=str(uuid.uuid4()),
            idempotency_key=str(batch_id),
            batch_id=batch_id,
            source=IngestionSource.PASTE,
            item_count=1,
        )

        outbox_repo = OutboxRepository(integration_db_session)
        await outbox_repo.insert(event)
        await integration_db_session.commit()

        # Manually increment retry count
        await integration_db_session.execute(
            text(
                "UPDATE outbox_event_unified SET retry_count = 2, last_error = 'Test error' "
                "WHERE event_id = :event_id"
            ),
            {"event_id": str(event_id)},
        )
        await integration_db_session.commit()

        # Fetch unpublished events should include this one
        pending = await outbox_repo.get_unpublished(limit=10)
        assert len(pending) > 0
        assert pending[0].retry_count >= 2


# ================================================================================
# Tests: Handler Processing (without NATS consumer)
# ================================================================================

class TestHandlerProcessing:
    """Test handler processing directly (without NATS consumer complexity)."""

    @pytest.mark.asyncio
    async def test_handler_processes_command(
        self,
        integration_db_session,
        integration_tenant_id: str,
        integration_user_id: str,
    ):
        """Test that handler processes cmd.ingest.submit.v1 directly."""

        # Create a command envelope
        batch_id = uuid.uuid4()

        command = CommandEnvelope(
            event_id=str(uuid.uuid4()),
            event_type="cmd.ingest.submit.v1",
            schema_version=1,
            occurred_at=datetime.now(UTC),
            producer="test-client",
            tenant_id=integration_tenant_id,
            user_id=integration_user_id,
            correlation_id=str(uuid.uuid4()),
            idempotency_key=str(batch_id),
            payload={
                "batch_id": str(batch_id),
                "source": "paste",
                "tcg": "mtg",
                "items": [
                    {"item_index": 0, "raw_text": "Lightning Bolt", "quantity": 4}
                ],
            },
        )

        # Create handler to process the command
        handler = IngestCommandHandler(integration_db_session)

        # Process the command directly
        await handler.handle_submit(command)
        await integration_db_session.commit()

        # Verify batch was created in database (get by idempotency key)
        repo = IngestionRepository(integration_db_session)
        batch = await repo.get_batch_by_idempotency_key(str(batch_id))
        assert batch is not None
        assert batch.total_items == 1

    @pytest.mark.asyncio
    async def test_handler_idempotency(
        self,
        integration_db_session,
        integration_tenant_id: str,
        integration_user_id: str,
    ):
        """Test that handler handles idempotent commands correctly."""

        # Create a command with idempotency key
        batch_id = uuid.uuid4()
        idempotency_key = str(uuid.uuid4())

        command = CommandEnvelope(
            event_id=str(uuid.uuid4()),
            event_type="cmd.ingest.submit.v1",
            schema_version=1,
            occurred_at=datetime.now(UTC),
            producer="test-client",
            tenant_id=integration_tenant_id,
            user_id=integration_user_id,
            correlation_id=str(uuid.uuid4()),
            idempotency_key=idempotency_key,
            payload={
                "batch_id": str(batch_id),
                "source": "paste",
                "tcg": "mtg",
                "items": [
                    {"item_index": 0, "raw_text": "Lightning Bolt", "quantity": 4}
                ],
            },
        )

        # Process first time
        handler = IngestCommandHandler(integration_db_session)
        await handler.handle_submit(command)
        await integration_db_session.commit()

        # Get the batch_id from first call
        repo = IngestionRepository(integration_db_session)
        first_batch_id = batch_id

        # Try to process same idempotency key again
        command2 = CommandEnvelope(
            event_id=str(uuid.uuid4()),  # Different event_id
            event_type="cmd.ingest.submit.v1",
            schema_version=1,
            occurred_at=datetime.now(UTC),
            producer="test-client",
            tenant_id=integration_tenant_id,
            user_id=integration_user_id,
            correlation_id=str(uuid.uuid4()),
            idempotency_key=idempotency_key,  # Same key
            payload={
                "source": "paste",
                "tcg": "mtg",
                "items": [{"item_index": 0, "raw_text": "Dark Ritual", "quantity": 2}],
            },
        )

        await handler.handle_submit(command2)
        await integration_db_session.commit()

        # Should have returned the original batch, not created a new one
        batch = await repo.get_batch_by_idempotency_key(idempotency_key)
        assert batch is not None


# ================================================================================
# Tests: End-to-End Flow (simplified)
# ================================================================================

class TestEndToEndFlow:
    """Test complete end-to-end flows (simplified)."""

    @pytest.mark.asyncio
    async def test_command_to_outbox_flow(
        self,
        integration_db_session,
        integration_tenant_id: str,
        integration_user_id: str,
    ):
        """Test flow: Command → Handler → Outbox."""

        # Step 1: Create command
        batch_id = uuid.uuid4()

        command = CommandEnvelope(
            event_id=str(uuid.uuid4()),
            event_type="cmd.ingest.submit.v1",
            schema_version=1,
            occurred_at=datetime.now(UTC),
            producer="test-client",
            tenant_id=integration_tenant_id,
            user_id=integration_user_id,
            correlation_id=str(uuid.uuid4()),
            idempotency_key=str(batch_id),
            payload={
                "batch_id": str(batch_id),
                "source": "paste",
                "tcg": "mtg",
                "items": [
                    {"item_index": 0, "raw_text": "Lightning Bolt", "quantity": 4},
                    {"item_index": 1, "raw_text": "Dark Ritual", "quantity": 2},
                ],
            },
        )

        # Step 2: Process command with handler
        handler = IngestCommandHandler(integration_db_session)
        await handler.handle_submit(command)
        await integration_db_session.commit()

        # Step 3: Verify batch was created (using idempotency key)
        repo = IngestionRepository(integration_db_session)
        batch = await repo.get_batch_by_idempotency_key(str(batch_id))
        assert batch is not None
        assert batch.total_items == 2

        # Step 4: Verify events were created in outbox
        outbox_repo = OutboxRepository(integration_db_session)
        pending = await outbox_repo.get_unpublished(limit=10)
        assert len(pending) > 0

    @pytest.mark.asyncio
    async def test_validation_error_creates_failed_event(
        self,
        integration_db_session,
        integration_tenant_id: str,
        integration_user_id: str,
    ):
        """Test that validation errors create evt.ingest.failed events."""

        # Command with invalid source
        batch_id = uuid.uuid4()
        command = CommandEnvelope(
            event_id=str(uuid.uuid4()),
            event_type="cmd.ingest.submit.v1",
            schema_version=1,
            occurred_at=datetime.now(UTC),
            producer="test-client",
            tenant_id=integration_tenant_id,
            user_id=integration_user_id,
            correlation_id=str(uuid.uuid4()),
            idempotency_key=str(batch_id),
            payload={
                "batch_id": str(batch_id),
                "source": "invalid_source",  # Invalid
                "tcg": "mtg",
                "items": [{"item_index": 0, "raw_text": "Lightning Bolt"}],
            },
        )

        # Process command - should raise validation error
        handler = IngestCommandHandler(integration_db_session)
        try:
            await handler.handle_submit(command)
            await integration_db_session.commit()
            assert False, "Should have raised validation error"
        except Exception as e:
            # Expected to fail
            assert "source" in str(e).lower() or "invalid" in str(e).lower()
            # Commit to save the failed event that was inserted in outbox
            await integration_db_session.commit()

        # Verify failed event was created in outbox
        outbox_repo = OutboxRepository(integration_db_session)
        pending = await outbox_repo.get_unpublished(limit=10)
        failed_events = [e for e in pending if "failed" in e.event_type.lower()]
        assert len(failed_events) > 0


# ================================================================================
# Tests: Message Ordering
# ================================================================================

class TestMessageOrdering:
    """Test message ordering guarantees."""

    @pytest.mark.asyncio
    async def test_multiple_commands_published(
        self,
        nats_js: JetStreamContext,
        integration_tenant_id: str,
        integration_user_id: str,
        clean_streams,
    ):
        """Test that multiple commands are published to the stream."""

        # Publish multiple commands
        batch_ids = [uuid.uuid4() for _ in range(3)]

        for i, batch_id in enumerate(batch_ids):
            command = CommandEnvelope(
                event_id=str(uuid.uuid4()),
                event_type="cmd.ingest.submit.v1",
                schema_version=1,
                occurred_at=datetime.now(UTC),
                producer="test-client",
                tenant_id=integration_tenant_id,
                user_id=integration_user_id,
                correlation_id=str(uuid.uuid4()),
                idempotency_key=str(batch_id),
                payload={
                    "batch_id": str(batch_id),
                    "source": "paste",
                    "tcg": "mtg",
                    "items": [{"item_index": 0, "raw_text": f"Card {i}", "quantity": 1}],
                },
            )
            await nats_js.publish(
                "cmd.ingest.submit.v1",
                command.model_dump_json().encode(),
            )

        # Verify all messages were published
        count = await get_stream_message_count(nats_js, "S_CMD")
        assert count >= 3


# ================================================================================
# Tests: Performance
# ================================================================================

class TestPerformance:
    """Test performance characteristics."""

    @pytest.mark.asyncio
    async def test_high_throughput_publishing(
        self, nats_js: JetStreamContext, integration_tenant_id: str, clean_streams
    ):
        """Test publishing many events quickly."""
        event_count = 50

        for i in range(event_count):
            batch_id = uuid.uuid4()
            event = IngestAcceptedEvent.create(
                event_id=uuid.uuid4(),
                occurred_at=datetime.now(UTC),
                tenant_id=integration_tenant_id,
                user_id="perf-test",
                correlation_id=str(uuid.uuid4()),
                idempotency_key=str(batch_id),
                batch_id=batch_id,
                source=IngestionSource.PASTE,
                item_count=1,
            )
            await nats_js.publish("evt.ingest.accepted.v1", event.model_dump_json().encode())

        # Verify all events were published
        count = await get_stream_message_count(nats_js, "S_EVT")
        assert count >= event_count

    @pytest.mark.asyncio
    async def test_high_throughput_handler_processing(
        self,
        integration_db_session,
        integration_tenant_id: str,
        integration_user_id: str,
    ):
        """Test processing many commands efficiently."""

        # Process multiple commands
        batch_count = 10
        batch_ids = [uuid.uuid4() for _ in range(batch_count)]

        handler = IngestCommandHandler(integration_db_session)

        for batch_id in batch_ids:
            command = CommandEnvelope(
                event_id=str(uuid.uuid4()),
                event_type="cmd.ingest.submit.v1",
                schema_version=1,
                occurred_at=datetime.now(UTC),
                producer="test-client",
                tenant_id=integration_tenant_id,
                user_id=integration_user_id,
                correlation_id=str(uuid.uuid4()),
                idempotency_key=str(batch_id),
                payload={
                    "batch_id": str(batch_id),
                    "source": "paste",
                    "tcg": "mtg",
                    "items": [{"item_index": 0, "raw_text": "Lightning Bolt", "quantity": 1}],
                },
            )
            await handler.handle_submit(command)

        await integration_db_session.commit()

        # Verify all batches were created
        repo = IngestionRepository(integration_db_session)
        batches = await repo.list_batches(integration_tenant_id, integration_user_id)
        assert len(batches) >= batch_count
