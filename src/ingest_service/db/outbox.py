"""Outbox repository for reliable event publishing (uses mtcg-nats-common)."""

import logging
import uuid
from dataclasses import dataclass
from datetime import datetime

from mtcg_events.envelope import EventEnvelope
from mtcg_nats_common import BaseOutboxRepository, ProcessedEventRepository
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

logger = logging.getLogger(__name__)

SERVICE_NAME = "ingest"


class OutboxRepository(BaseOutboxRepository):
    """Repository for outbox_event_unified table (Ingest Service)."""

    def __init__(self, session: AsyncSession) -> None:
        """Initialize repository.

        Args:
            session: SQLAlchemy async session
        """
        super().__init__(session)

    @property
    def service_name(self) -> str:
        """Get service name for filtering."""
        return SERVICE_NAME


class IngestProcessedEventRepository(ProcessedEventRepository):
    """Repository for processed_event_unified table (Ingest Service).

    This wrapper pre-configures the service name for backward compatibility.
    """

    def __init__(self, session: AsyncSession) -> None:
        """Initialize repository with Ingest service name.

        Args:
            session: SQLAlchemy async session
        """
        super().__init__(session, SERVICE_NAME)
