"""Tests for IngestOutboxRelay._publish_pending()."""

import uuid
from datetime import UTC, datetime
from unittest.mock import AsyncMock

import pytest
import pytest_asyncio
from mtcg_events.events.ingest import IngestAcceptedEvent
from mtcg_events.types import IngestionSource
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from ingest_service.db.outbox import OutboxRepository
from ingest_service.nats.publisher import IngestOutboxRelay


def _make_event():
    """Crea un IngestAcceptedEvent de prueba."""
    event_id = uuid.uuid4()
    batch_id = uuid.uuid4()
    event = IngestAcceptedEvent.create(
        event_id=event_id,
        occurred_at=datetime.now(UTC),
        tenant_id=str(uuid.uuid4()),
        user_id="test-user",
        correlation_id=str(uuid.uuid4()),
        idempotency_key=str(batch_id),
        batch_id=batch_id,
        source=IngestionSource.PASTE,
        item_count=1,
    )
    return event, event_id, batch_id


@pytest_asyncio.fixture()
def session_factory(test_engine):
    """Session factory usando el engine de test."""
    return async_sessionmaker(
        test_engine,
        class_=AsyncSession,
        expire_on_commit=False,
    )


class TestPublishPending:
    """Tests para IngestOutboxRelay._publish_pending()."""

    @pytest.mark.asyncio
    async def test_publish_success_marks_published(
        self, db_session, session_factory
    ):
        """Publish exitoso → mark_published en DB."""
        event, event_id, _ = _make_event()

        outbox_repo = OutboxRepository(db_session)
        await outbox_repo.insert(event)
        await db_session.commit()

        mock_js = AsyncMock()
        relay = IngestOutboxRelay(
            js=mock_js,
            session_factory=session_factory,
            batch_size=10,
            max_retry_count=5,
        )

        published = await relay._publish_pending()

        assert published == 1
        mock_js.publish.assert_called_once()

        # Verificar que fue marcado como publicado en DB
        async with session_factory() as verify_session:
            repo = OutboxRepository(verify_session)
            events = await repo.get_unpublished(limit=10, max_retry_count=5)
            assert len(events) == 0

    @pytest.mark.asyncio
    async def test_publish_failure_increments_retry(
        self, db_session, session_factory
    ):
        """Fallo de publish → increment_retry."""
        event, event_id, _ = _make_event()

        outbox_repo = OutboxRepository(db_session)
        await outbox_repo.insert(event)
        await db_session.commit()

        mock_js = AsyncMock()
        mock_js.publish.side_effect = Exception("NATS connection lost")

        relay = IngestOutboxRelay(
            js=mock_js,
            session_factory=session_factory,
            batch_size=10,
            max_retry_count=5,
        )

        published = await relay._publish_pending()

        assert published == 0

        # Verificar que retry fue incrementado
        async with session_factory() as verify_session:
            repo = OutboxRepository(verify_session)
            events = await repo.get_unpublished(limit=10, max_retry_count=5)
            assert len(events) == 1
            assert events[0].retry_count >= 1

    @pytest.mark.asyncio
    async def test_no_pending_events(self, session_factory):
        """Sin eventos pendientes → retorna 0 sin llamar publish."""
        mock_js = AsyncMock()
        relay = IngestOutboxRelay(
            js=mock_js,
            session_factory=session_factory,
            batch_size=10,
            max_retry_count=5,
        )

        published = await relay._publish_pending()

        assert published == 0
        mock_js.publish.assert_not_called()

    @pytest.mark.asyncio
    async def test_stop_sets_running_false(self, session_factory):
        """stop() → _running = False."""
        mock_js = AsyncMock()
        relay = IngestOutboxRelay(
            js=mock_js,
            session_factory=session_factory,
        )

        relay._running = True
        await relay.stop()

        assert relay._running is False
