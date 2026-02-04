"""NATS publisher for Ingest Service events (Outbox Relay)."""

import logging

from mtcg_nats_common import BaseOutboxRelay
from sqlalchemy.ext.asyncio import AsyncSession

from ingest_service.config import get_settings
from ingest_service.database import get_session_factory
from ingest_service.db.outbox import OutboxRepository

logger = logging.getLogger(__name__)


class IngestOutboxRelay(BaseOutboxRelay):
    """Outbox relay for Ingest Service.

    Polls the outbox table for unpublished events and publishes them to NATS.
    """

    def __init__(self, manager=None) -> None:
        """Initialize outbox relay.

        Args:
            manager: NATS service manager
        """
        self._settings = get_settings()
        poll_interval = self._settings.outbox_relay_interval_seconds
        super().__init__(manager=manager, poll_interval=poll_interval)

    @property
    def service_name(self) -> str:
        """Get service name for outbox filtering."""
        return "ingest"

    def create_session(self) -> AsyncSession:
        """Create a new database session.

        Returns:
            SQLAlchemy async session
        """
        session_factory = get_session_factory()
        return session_factory()

    def get_repository(self, session: AsyncSession) -> OutboxRepository:
        """Get outbox repository for session.

        Args:
            session: Database session

        Returns:
            Outbox repository instance
        """
        return OutboxRepository(session)

    @property
    def batch_size(self) -> int:
        """Number of events to fetch per batch."""
        return self._settings.outbox_relay_batch_size

    @property
    def poison_batch_size(self) -> int:
        """Number of poisoned events to move per batch."""
        return self._settings.dlq_poison_message_limit
