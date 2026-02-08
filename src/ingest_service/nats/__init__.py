"""NATS package for Ingest Service."""

from ingest_service.nats.client import NatsService
from ingest_service.nats.manager import NatsServiceManager, close_nats_service, get_nats_service

__all__ = ["NatsServiceManager", "NatsService", "get_nats_service", "close_nats_service"]
