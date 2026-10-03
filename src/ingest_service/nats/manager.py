"""NATS Service lifecycle manager for Ingest Service."""

import logging

from mtcg_nats_common import NatsServiceManager as BaseNatsServiceManager

from ingest_service.nats.client import NatsService

logger = logging.getLogger(__name__)

# Re-export for backward compatibility
NatsServiceManager = BaseNatsServiceManager

__all__ = ["NatsServiceManager", "NatsService"]


# Global instance for backward compatibility (deprecated)
_global_manager: NatsServiceManager | None = None


async def get_nats_service() -> NatsService:
    """Get NATS service from global manager (deprecated).

    Use NatsServiceManager explicitly in new code.
    """
    global _global_manager
    if _global_manager is None:
        _global_manager = NatsServiceManager(service_factory=NatsService)
    return await _global_manager.get_service()


async def close_nats_service() -> None:
    """Close global NATS service (deprecated)."""
    global _global_manager
    if _global_manager is not None:
        await _global_manager.close()
        _global_manager = None
