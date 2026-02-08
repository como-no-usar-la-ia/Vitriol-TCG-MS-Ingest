"""NATS client with connection management and JetStream."""

import logging

from mtcg_nats_common import BaseNatsService

from ingest_service.config import get_settings

logger = logging.getLogger(__name__)


class NatsService(BaseNatsService):
    """NATS service with JetStream for Ingest Service.

    Extends BaseNatsService with Ingest-specific configuration.

    Connection behavior:
    - Automatic reconnection with exponential backoff
    - Infinite retries by default (max_reconnect_attempts=-1)
    - Reconnect delay: from NATS_RECONNECT_WAIT_SECONDS env var (default: 2 seconds)
    - Connection name: Auto-generated using get_nats_client_id()

    Graceful shutdown:
    - Call close() to drain and close connection
    - In-flight messages will be delivered before shutdown
    """

    # Maximum reconnection attempts (None = infinite, int = limit)
    MAX_RECONNECT_ATTEMPTS = None

    def __init__(self, max_reconnect_attempts: int | None = None) -> None:
        """Initialize NATS service.

        Args:
            max_reconnect_attempts: Maximum reconnection attempts (None = infinite)
        """
        settings = get_settings()
        super().__init__(
            nats_url=settings.nats_url,
            nats_client_id=settings.nats_client_id,
            service_name="ingest",
            max_reconnect_attempts=max_reconnect_attempts or self.MAX_RECONNECT_ATTEMPTS,
            reconnect_wait_seconds=settings.nats_reconnect_wait_seconds,
        )


__all__ = ["NatsService"]
