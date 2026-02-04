"""NATS Service lifecycle manager for Ingest Service."""

import logging
from mtcg_nats_common import NatsServiceManager as BaseNatsServiceManager

logger = logging.getLogger(__name__)

# Re-export for backward compatibility
NatsServiceManager = BaseNatsServiceManager

__all__ = ["NatsServiceManager"]
