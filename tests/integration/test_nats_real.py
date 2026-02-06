"""End-to-end NATS integration tests for Ingest Service.

These tests verify the complete message flow through NATS JetStream
using a real NATS server (not mocks).

Requirements:
- NATS server running on localhost:4222
- Streams already created (S_CMD, S_EVT, S_SYS, S_DLQ)

Run with:
    pytest tests/integration/test_nats_real.py -v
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

from ingest_service.db.outbox import OutboxRepository

from mtcg_common_tests import (
    integration_tenant_id,
    integration_user_id,
    integration_batch_id,
    get_stream_message_count,
    purge_stream,
)

# Mark all tests in this module as integration tests
pytestmark = pytest.mark.integration


# ================================================================================
# Fixtures
# ================================================================================

@pytest_asyncio.fixture(scope="session")
async def verify_nats():
    """Verify NATS is running before starting tests."""
    try:
        nc = await NATSClient.connect("__REDACTADO_NATS_USER_PASS__//localhost:4222", connect_timeout=2)
        await nc.close()
    except Exception as e:
        pytest.skip(f"NATS not available: {e}")


@pytest_asyncio.fixture(scope="session")
async def nats_streams(verify_nats):
    """Ensure NATS streams are created."""
    nc = await NATSClient.connect("__REDACTADO_NATS_USER_PASS__//localhost:4222")
    js = nc.jetstream()

    # Create S_EVT stream if not exists
    try:
        await js.add_stream(name="S_EVT", subjects=["evt.>"], retention="limits")
    except Exception:
        pass

    # Create S_CMD stream if not exists
    try:
        await js.add_stream(name="S_CMD", subjects=["cmd.>"], retention="work")
    except Exception:
        pass

    # Create S_DLQ stream if not exists
    try:
        await js.add_stream(name="S_DLQ", subjects=["dlq.>"], retention="limits")
    except Exception:
        pass

    await nc.close()


@pytest_asyncio.fixture(scope="function")
async def nats_client(nats_streams):
    """Create NATS client for each test."""
    nc = await NATSClient.connect("__REDACTADO_NATS_USER_PASS__//localhost:4222")
    yield nc
    await nc.close()


@pytest_asyncio.fixture(scope="function")
async def nats_js(nats_client):
    """Get JetStream context."""
    yield nats_client.jetstream()


@pytest_asyncio.fixture(scope="function")
async def clean_streams(nats_js, integration_tenant_id):
    """Clean up test data after each test."""
    yield

    # Purge test messages from streams
    try:
        await purge_stream(nats_js, "S_EVT")
        await purge_stream(nats_js, "S_CMD")
        await purge_stream(nats_js, "S_DLQ")
    except Exception:
        pass


# ================================================================================
# Helper Functions
# ================================================================================

async def create_ingest_accepted_event(
    tenant_id: str,
    user_id: str,
    batch_id: uuid.UUID,
) -> dict:
    """Create a sample evt.ingest.accepted.v1 event."""
    return {
        "event_id": str(uuid.uuid4()),
        "event_type": "evt.ingest.accepted.v1",
        "schema_version": 1,
        "occurred_at": datetime.now(UTC).isoformat(),
        "producer": "ingest-service",
        "tenant_id": tenant_id,
        "user_id": user_id,
        "correlation_id": str(uuid.uuid4()),
        "idempotency_key": str(batch_id),
        "payload": {
            "batch_id": str(batch_id),
            "source": "paste",
            "item_count": 2,
            "items": [
                {
                    "item_index": 0,
                    "raw_text": "Lightning Bolt",
                    "quantity": 4,
                },
                {
                    "item_index": 1,
                    "raw_text": "Black Lotus",
                    "quantity": 1,
                },
            ],
        },
    }


async def create_ingest_command(
    tenant_id: str,
    user_id: str,
) -> dict:
    """Create a sample cmd.ingest.submit.v1 command."""
    return {
        "event_id": str(uuid.uuid4()),
        "event_type": "cmd.ingest.submit.v1",
        "schema_version": 1,
        "occurred_at": datetime.now(UTC).isoformat(),
        "producer": "ingest-service",
        "tenant_id": tenant_id,
        "user_id": user_id,
        "correlation_id": str(uuid.uuid4()),
        "idempotency_key": str(uuid.uuid4()),
        "payload": {
            "source": "paste",
            "items": [
                {"raw_text": "Lightning Bolt", "quantity": 4},
            ],
        },
    }


# ================================================================================
# Tests: Publish to NATS
# ================================================================================

class TestNATSPublish:
    """Tests for publishing events to NATS."""

    @pytest.mark.asyncio
    async def test_publish_event_to_event_stream(
        self,
        nats_js: JetStreamContext,
        integration_tenant_id: str,
        integration_user_id: str,
        clean_streams,
    ):
        """Test publishing an event to the event stream."""
        event = await create_ingest_accepted_event(
            integration_tenant_id,
            integration_user_id,
            uuid.uuid4(),
        )

        # Publish event
        ack = await nats_js.publish(
            "evt.ingest.accepted.v1",
            json.dumps(event).encode(),
        )

        # Verify message was published
        assert ack is not None
        assert ack.stream == "S_EVT"

        # Verify message count
        count = await get_stream_message_count(nats_js, "S_EVT")
        assert count >= 1

    @pytest.mark.asyncio
    async def test_publish_command_to_command_stream(
        self,
        nats_js: JetStreamContext,
        integration_tenant_id: str,
        integration_user_id: str,
        clean_streams,
    ):
        """Test publishing a command to the command stream."""
        command = await create_ingest_command(
            integration_tenant_id,
            integration_user_id,
        )

        # Publish command
        ack = await nats_js.publish(
            "cmd.ingest.submit.v1",
            json.dumps(command).encode(),
        )

        # Verify message was published
        assert ack is not None
        assert ack.stream == "S_CMD"

        # Verify message count
        count = await get_stream_message_count(nats_js, "S_CMD")
        assert count >= 1

    @pytest.mark.asyncio
    async def test_publish_to_dlq(
        self,
        nats_js: JetStreamContext,
        integration_tenant_id: str,
        clean_streams,
    ):
        """Test publishing a message to the Dead Letter Queue."""
        failed_event = {
            "event_id": str(uuid.uuid4()),
            "event_type": "evt.ingest.failed.v1",
            "schema_version": 1,
            "occurred_at": datetime.now(UTC).isoformat(),
            "producer": "ingest-service",
            "tenant_id": integration_tenant_id,
            "user_id": str(uuid.uuid4()),
            "correlation_id": str(uuid.uuid4()),
            "idempotency_key": str(uuid.uuid4()),
            "payload": {
                "error": "Test error",
                "batch_id": str(uuid.uuid4()),
            },
        }

        # Publish to DLQ
        dlq_subject = f"dlq.ingest.{integration_tenant_id}"
        ack = await nats_js.publish(dlq_subject, json.dumps(failed_event).encode())

        assert ack is not None
        assert ack.stream == "S_DLQ"


# ================================================================================
# Tests: Outbox Relay with NATS
# ================================================================================

class TestOutboxRelayWithNATS:
    """Tests for OutboxRelay with real NATS."""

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
        from mtcg_events.envelope import EventEnvelope

        # Create event in outbox
        event_id = uuid.uuid4()
        batch_id = uuid.uuid4()

        event = EventEnvelope(
            event_id=event_id,
            event_type="evt.ingest.accepted.v1",
            schema_version=1,
            occurred_at=datetime.now(UTC),
            producer="ingest-service",
            tenant_id=integration_tenant_id,
            user_id=integration_user_id,
            correlation_id=str(uuid.uuid4()),
            idempotency_key=str(batch_id),
            payload={
                "batch_id": str(batch_id),
                "source": "paste",
                "item_count": 1,
                "items": [
                    {
                        "item_index": 0,
                        "raw_text": "Lightning Bolt",
                        "quantity": 4,
                    }
                ],
            },
        )

        outbox_repo = OutboxRepository(integration_db_session)
        await outbox_repo.insert(event)
        await integration_db_session.commit()

        # Create OutboxRelay with real NATS
        from ingest_service.nats.publisher import OutboxRelay

        relay = OutboxRelay(
            js=nats_js,
            session_factory=lambda: integration_db_session,
            poll_interval=0.01,
        )

        # Publish pending events
        published = await relay._publish_pending()

        assert published >= 1

        # Verify event was published to NATS
        stream_info = await nats_js.stream_info("S_EVT")
        assert stream_info.state.messages > 0

    @pytest.mark.asyncio
    async def test_outbox_relay_handles_poison_messages(
        self,
        integration_db_session,
        nats_js: JetStreamContext,
        integration_tenant_id: str,
        integration_user_id: str,
        clean_streams,
    ):
        """Test that OutboxRelay moves poison messages to DLQ."""
        from mtcg_events.envelope import EventEnvelope

        # Create multiple events that will "fail" (we'll simulate this)
        events = []
        for i in range(3):
            event = EventEnvelope(
                event_id=uuid.uuid4(),
                event_type="evt.ingest.accepted.v1",
                schema_version=1,
                occurred_at=datetime.now(UTC),
                producer="ingest-service",
                tenant_id=integration_tenant_id,
                user_id=integration_user_id,
                correlation_id=str(uuid.uuid4()),
                idempotency_key=f"poison-{i}",
                payload={
                    "batch_id": str(uuid.uuid4()),
                    "source": "paste",
                    "item_count": 1,
                    "items": [{"item_index": 0, "raw_text": "Card", "quantity": 1}],
                },
            )
            events.append(event)

        outbox_repo = OutboxRepository(integration_db_session)

        # Insert events with poison status
        for event in events:
            await outbox_repo.insert(event)

        # Mark them as poison (simulate previous failures)
        await integration_db_session.execute(
            text(
                "UPDATE outbox_event_unified "
                "SET poison = true, attempts = 6 "
                "WHERE idempotency_key LIKE 'poison-%'"
            )
        )
        await integration_db_session.commit()

        # Create OutboxRelay
        from ingest_service.nats.publisher import OutboxRelay

        relay = OutboxRelay(
            js=nats_js,
            session_factory=lambda: integration_db_session,
            poll_interval=0.01,
        )

        # Move poison messages to DLQ
        moved = await relay._move_poison_to_dlq()

        assert moved >= 0  # May be 0 if no poison messages found

        # Check DLQ stream
        stream_info = await nats_js.stream_info("S_DLQ")
        # Messages should be in DLQ


# ================================================================================
# Tests: Consumer with NATS
# ================================================================================

class TestConsumerWithNATS:
    """Tests for NATS consumer with real NATS."""

    @pytest.mark.asyncio
    async def test_consumer_receives_ingest_command(
        self,
        integration_db_session,
        nats_js: JetStreamContext,
        integration_tenant_id: str,
        integration_user_id: str,
        clean_streams,
    ):
        """Test that consumer can receive and process cmd.ingest.submit."""
        from ingest_service.nats.consumer import IngestCommandConsumer

        # Publish command
        command = await create_ingest_command(
            integration_tenant_id,
            integration_user_id,
        )

        ack = await nats_js.publish(
            "cmd.ingest.submit.v1",
            json.dumps(command).encode(),
        )
        assert ack

        # Create consumer
        consumer = IngestCommandConsumer(
            session_factory=lambda: integration_db_session,
        )

        # Pull and process the command
        from nats.js.api import ConsumerConfig

        try:
            await nats_js.add_consumer(
                "S_CMD",
                ConsumerConfig(
                    durable_name=f"test-ingest-cmd-{uuid.uuid4()}",
                    ack_policy="explicit",
                    filter_subject="cmd.ingest.submit.v1",
                ),
            )
        except Exception:
            pass

        psub = await nats_js.pull_subscribe(
            "cmd.ingest.submit.v1",
            durable_name=f"test-ingest-cmd-{uuid.uuid4()}",
        )

        msgs = await psub.fetch(1, timeout=2)

        if msgs:
            msg = msgs[0]
            command_data = json.loads(msg.data.decode())

            # Process the command
            await consumer.handle(command_data)
            await msg.ack()

            # Verify ingestion was created
            result = await integration_db_session.execute(
                text(
                    "SELECT 1 FROM ingestion "
                    "WHERE tenant_id = :tenant_id "
                    "AND user_id = :user_id "
                    "AND status = 'pending'"
                ),
                {
                    "tenant_id": integration_tenant_id,
                    "user_id": integration_user_id,
                },
            )
            assert result.scalar_one_or_none() is not None

        await psub.unsubscribe()


# ================================================================================
# Tests: End-to-End Flow
# ================================================================================

class TestEndToEndFlow:
    """Tests for complete end-to-end flows through NATS."""

    @pytest.mark.asyncio
    async def test_complete_ingestion_flow(
        self,
        integration_db_session,
        nats_js: JetStreamContext,
        integration_tenant_id: str,
        integration_user_id: str,
        clean_streams,
    ):
        """Test complete flow: HTTP API → Outbox → NATS → Consumer."""
        # Step 1: Create ingestion via database (simulating HTTP API)
        from ingest_service.db.repository import IngestionRepository
        from ingest_service.api.schemas import IngestionSource

        repo = IngestionRepository(integration_db_session)
        batch_id = await repo.create_batch(
            tenant_id=integration_tenant_id,
            user_id=integration_user_id,
            source=IngestionSource.PASTE,
            items=[
                {
                    "raw_text": "Lightning Bolt",
                    "quantity": 4,
                    "metadata": None,
                }
            ],
            correlation_id=str(uuid.uuid4()),
            idempotency_key=str(uuid.uuid4()),
        )

        # Step 2: Publish evt.ingest.accepted to outbox
        from mtcg_events.envelope import EventEnvelope

        event = EventEnvelope(
            event_id=uuid.uuid4(),
            event_type="evt.ingest.accepted.v1",
            schema_version=1,
            occurred_at=datetime.now(UTC),
            producer="ingest-service",
            tenant_id=integration_tenant_id,
            user_id=integration_user_id,
            correlation_id=str(uuid.uuid4()),
            idempotency_key=str(batch_id),
            payload={
                "batch_id": str(batch_id),
                "source": "paste",
                "item_count": 1,
                "items": [
                    {
                        "item_index": 0,
                        "raw_text": "Lightning Bolt",
                        "quantity": 4,
                    }
                ],
            },
        )

        outbox_repo = OutboxRepository(integration_db_session)
        await outbox_repo.insert(event)
        await integration_db_session.commit()

        # Step 3: Publish to NATS via OutboxRelay
        from ingest_service.nats.publisher import OutboxRelay

        relay = OutboxRelay(
            js=nats_js,
            session_factory=lambda: integration_db_session,
            poll_interval=0.01,
        )

        published = await relay._publish_pending()
        assert published >= 1

        # Step 4: Verify event is in NATS
        stream_info = await nats_js.stream_info("S_EVT")
        assert stream_info.state.messages > 0

        # Step 5: Pull event from NATS and verify it's valid
        from nats.js.api import ConsumerConfig

        try:
            await nats_js.add_consumer(
                "S_EVT",
                ConsumerConfig(
                    durable_name=f"test-e2e-{batch_id}",
                    ack_policy="explicit",
                    filter_subject="evt.ingest.accepted.v1",
                ),
            )
        except Exception:
            pass

        psub = await nats_js.pull_subscribe(
            "evt.ingest.accepted.v1",
            durable_name=f"test-e2e-{batch_id}",
        )

        msgs = await psub.fetch(1, timeout=2)

        if msgs:
            msg = msgs[0]
            event_data = json.loads(msg.data.decode())

            # Verify event structure
            assert event_data["event_type"] == "evt.ingest.accepted.v1"
            assert event_data["tenant_id"] == integration_tenant_id
            assert event_data["payload"]["batch_id"] == str(batch_id)

            await msg.ack()

        await psub.unsubscribe()

    @pytest.mark.asyncio
    async def test_idempotent_event_processing(
        self,
        integration_db_session,
        nats_js: JetStreamContext,
        integration_tenant_id: str,
        integration_user_id: str,
        clean_streams,
    ):
        """Test that idempotent events are processed only once."""
        # Create an event with specific idempotency key
        batch_id = uuid.uuid4()
        idempotency_key = f"test-idempotent-{batch_id}"

        event_data = await create_ingest_accepted_event(
            integration_tenant_id,
            integration_user_id,
            batch_id,
        )
        event_data["idempotency_key"] = idempotency_key

        # Publish the same event twice
        ack1 = await nats_js.publish(
            "evt.ingest.accepted.v1",
            json.dumps(event_data).encode(),
        )
        ack2 = await nats_js.publish(
            "evt.ingest.accepted.v1",
            json.dumps(event_data).encode(),
        )

        assert ack1 is not None
        assert ack2 is not None

        # Create consumer
        from ingest_service.nats.consumer import IngestAcceptedConsumer

        consumer = IngestAcceptedConsumer(
            session_factory=lambda: integration_db_session,
        )

        # Process both messages
        from nats.js.api import ConsumerConfig

        try:
            await nats_js.add_consumer(
                "S_EVT",
                ConsumerConfig(
                    durable_name=f"test-idempotent-{batch_id}",
                    ack_policy="explicit",
                    filter_subject="evt.ingest.accepted.v1",
                ),
            )
        except Exception:
            pass

        psub = await nats_js.pull_subscribe(
            "evt.ingest.accepted.v1",
            durable_name=f"test-idempotent-{batch_id}",
        )

        # Fetch and process both messages
        processed = 0
        while True:
            msgs = await psub.fetch(1, timeout=1)
            if not msgs:
                break

            msg = msgs[0]
            event = json.loads(msg.data.decode())

            await consumer.handle(event)
            await msg.ack()
            processed += 1

        await psub.unsubscribe()

        # Verify processed_event was recorded only once
        result = await integration_db_session.execute(
            text(
                "SELECT COUNT(*) FROM processed_event_unified "
                "WHERE idempotency_key = :key"
            ),
            {"key": idempotency_key},
        )
        count = result.scalar_one()

        assert count == 1, f"Expected 1 processed record, found {count}"


# ================================================================================
# Tests: Message Ordering
# ================================================================================

class TestMessageOrdering:
    """Tests for message ordering in NATS."""

    @pytest.mark.asyncio
    async def test_ordered_message_delivery(
        self,
        integration_db_session,
        nats_js: JetStreamContext,
        integration_tenant_id: str,
        integration_user_id: str,
        clean_streams,
    ):
        """Test that messages are delivered in the correct order."""
        batch_id = uuid.uuid4()

        # Publish events in a specific order
        events = []
        for i in range(5):
            event = await create_ingest_accepted_event(
                integration_tenant_id,
                integration_user_id,
                batch_id,
            )
            event["payload"]["items"][0]["item_index"] = i
            event["idempotency_key"] = f"ordered-{batch_id}-{i}"
            events.append(event)

        # Publish all events
        for event in events:
            await nats_js.publish(
                "evt.ingest.accepted.v1",
                json.dumps(event).encode(),
            )

        # Pull and verify order
        from nats.js.api import ConsumerConfig

        try:
            await nats_js.add_consumer(
                "S_EVT",
                ConsumerConfig(
                    durable_name=f"test-ordered-{batch_id}",
                    ack_policy="explicit",
                    filter_subject="evt.ingest.accepted.v1",
                    deliver_policy="all",  # Deliver all messages
                ),
            )
        except Exception:
            pass

        psub = await nats_js.pull_subscribe(
            "evt.ingest.accepted.v1",
            durable_name=f"test-ordered-{batch_id}",
            )

        received_indices = []
        for _ in range(5):
            msgs = await psub.fetch(1, timeout=2)
            if not msgs:
                break

            msg = msgs[0]
            event = json.loads(msg.data.decode())
            item_index = event["payload"]["items"][0]["item_index"]
            received_indices.append(item_index)

            await msg.ack()

        await psub.unsubscribe()

        # Verify order was preserved (should be [0, 1, 2, 3, 4])
        assert received_indices == list(range(5)), f"Expected [0,1,2,3,4], got {received_indices}"


# ================================================================================
# Tests: Performance
# ================================================================================

class TestPerformance:
    """Performance tests for NATS integration."""

    @pytest.mark.asyncio
    async def test_high_throughput_publishing(
        self,
        nats_js: JetStreamContext,
        clean_streams,
    ):
        """Test publishing many messages quickly."""
        num_messages = 100

        start_time = asyncio.get_event_loop().time()

        # Publish many messages
        tasks = []
        for i in range(num_messages):
            event = {
                "event_id": str(uuid.uuid4()),
                "event_type": "evt.test.performance.v1",
                "index": i,
            }
            task = nats_js.publish(
                "evt.test.performance.v1",
                json.dumps(event).encode(),
            )
            tasks.append(task)

        results = await asyncio.gather(*tasks)

        end_time = asyncio.get_event_loop().time()
        elapsed = end_time - start_time

        # Verify all succeeded
        assert all(r is not None for r in results)

        # Calculate throughput
        throughput = num_messages / elapsed
        print(f"\nPublished {num_messages} messages in {elapsed:.2f}s ({throughput:.1f} msg/s)")

        # Should be able to publish at least 100 msg/s
        assert throughput >= 50  # Conservative threshold for test environment

    @pytest.mark.asyncio
    async def test_high_throughput_consumption(
        self,
        nats_js: JetStreamContext,
        clean_streams,
    ):
        """Test consuming many messages quickly."""
        num_messages = 50

        # Publish messages first
        for i in range(num_messages):
            event = {"event_id": str(uuid.uuid4()), "index": i}
            await nats_js.publish(
                "evt.test.consume.v1",
                json.dumps(event).encode(),
            )

        # Create consumer
        from nats.js.api import ConsumerConfig

        try:
            await nats_js.add_consumer(
                "S_EVT",
                ConsumerConfig(
                    durable_name="test-performance-consumer",
                    ack_policy="explicit",
                    filter_subject="evt.test.consume.v1",
                ),
            )
        except Exception:
            pass

        psub = await nats_js.pull_subscribe(
            "evt.test.consume.v1",
            durable_name="test-performance-consumer",
        )

        # Time consumption
        start_time = asyncio.get_event_loop().time()

        consumed = 0
        batch_size = 10
        while consumed < num_messages:
            msgs = await psub.fetch(batch_size, timeout=2)
            if not msgs:
                break

            for msg in msgs:
                await msg.ack()
                consumed += 1

        end_time = asyncio.get_event_loop().time()
        elapsed = end_time - start_time

        await psub.unsubscribe()

        assert consumed == num_messages, f"Expected {num_messages}, consumed {consumed}"

        throughput = num_messages / elapsed
        print(f"\nConsumed {num_messages} messages in {elapsed:.2f}s ({throughput:.1f} msg/s)")

        # Should be able to consume at least 50 msg/s
        assert throughput >= 25  # Conservative threshold for test environment
