"""SQLAlchemy models for Ingest Service."""

import datetime
import uuid
from enum import IntEnum

from sqlalchemy import DateTime, Integer, String, Text, func, text, UniqueConstraint
from sqlalchemy.dialects.postgresql import JSONB, UUID
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column


class Base(DeclarativeBase):
    """Base class for all models."""

    pass


class IngestionStatus(IntEnum):
    """Ingestion batch status enum - integer values for DB normalization."""

    PENDING = 0
    PROCESSING = 1
    COMPLETED = 2
    FAILED = 3


class IngestionSource(IntEnum):
    """Ingestion source enum - integer values for DB normalization."""

    SCAN = 0
    CSV = 1
    IMPORT = 2
    PASTE = 3
    API = 4


class IngestionItemStatus(IntEnum):
    """Ingestion item status enum - integer values for DB normalization."""

    PENDING = 0
    RESOLVED = 1
    UNRESOLVED = 2
    FAILED = 3


# String conversion helpers
_INGESTION_STATUS_STR_TO_INT = {
    "pending": 0,
    "processing": 1,
    "completed": 2,
    "failed": 3,
}
_INGESTION_STATUS_INT_TO_STR = {v: k for k, v in _INGESTION_STATUS_STR_TO_INT.items()}

_INGESTION_SOURCE_STR_TO_INT = {
    "scan": 0,
    "csv": 1,
    "import": 2,
    "paste": 3,
    "api": 4,
}
_INGESTION_SOURCE_INT_TO_STR = {v: k for k, v in _INGESTION_SOURCE_STR_TO_INT.items()}

_INGESTION_ITEM_STATUS_STR_TO_INT = {
    "pending": 0,
    "resolved": 1,
    "unresolved": 2,
    "failed": 3,
}
_INGESTION_ITEM_STATUS_INT_TO_STR = {v: k for k, v in _INGESTION_ITEM_STATUS_STR_TO_INT.items()}


def ingestion_status_from_string(value: str | int) -> int:
    if isinstance(value, int):
        return value
    return _INGESTION_STATUS_STR_TO_INT.get(value.lower(), 0)


def ingestion_status_to_string(value: int) -> str:
    return _INGESTION_STATUS_INT_TO_STR.get(value, "pending")


def ingestion_source_from_string(value: str | int) -> int:
    if isinstance(value, int):
        return value
    return _INGESTION_SOURCE_STR_TO_INT.get(value.lower(), 2)


def ingestion_source_to_string(value: int) -> str:
    return _INGESTION_SOURCE_INT_TO_STR.get(value, "import")


def ingestion_item_status_from_string(value: str | int) -> int:
    if isinstance(value, int):
        return value
    return _INGESTION_ITEM_STATUS_STR_TO_INT.get(value.lower(), 0)


def ingestion_item_status_to_string(value: int) -> str:
    return _INGESTION_ITEM_STATUS_INT_TO_STR.get(value, "pending")


class Ingestion(Base):
    """Ingestion batch table - owned by Ingest Service.

    Represents a batch of cards submitted for ingestion from various sources
    (scan, csv, import, paste). Each batch contains multiple items that will
    be processed by the Catalog Service.
    """

    __tablename__ = "ingestion"

    id: Mapped[uuid.UUID] = mapped_column(
        UUID,
        primary_key=True,
        server_default=text("uuid_generate_v4()"),
    )
    tenant_id: Mapped[uuid.UUID] = mapped_column(
        UUID,
        nullable=False,
        index=True,
    )
    user_id: Mapped[str] = mapped_column(
        String(200),
        nullable=False,
    )
    game_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID,
        nullable=True,
    )

    # Source information (Integer enum for DB normalization)
    # Uses source_enum column (smallint), source VARCHAR is deprecated
    source: Mapped[int] = mapped_column(
        "source_enum",
        Integer,
        nullable=False,
        default=IngestionSource.IMPORT.value,
    )

    # Raw data
    raw_payload: Mapped[dict] = mapped_column(
        JSONB,
        nullable=False,
    )
    image_ref: Mapped[str | None] = mapped_column(
        Text,
        nullable=True,
    )

    # Processing status (Integer enum for DB normalization)
    # Uses status_enum column (smallint), status VARCHAR is deprecated
    status: Mapped[int] = mapped_column(
        "status_enum",
        Integer,
        nullable=False,
        default=IngestionStatus.PENDING.value,
    )
    error_code: Mapped[str | None] = mapped_column(
        String(50),
        nullable=True,
    )
    error_message: Mapped[str | None] = mapped_column(
        Text,
        nullable=True,
    )

    # Stats
    total_items: Mapped[int] = mapped_column(
        Integer,
        nullable=False,
        default=0,
    )
    resolved_items: Mapped[int] = mapped_column(
        Integer,
        nullable=False,
        default=0,
    )
    failed_items: Mapped[int] = mapped_column(
        Integer,
        nullable=False,
        default=0,
    )

    # Tracing
    correlation_id: Mapped[str] = mapped_column(
        String(100),
        nullable=False,
    )
    idempotency_key: Mapped[str | None] = mapped_column(
        String(100),
        nullable=True,
        unique=True,
    )

    # Timestamps
    created_at: Mapped[datetime.datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        nullable=False,
    )
    started_at: Mapped[datetime.datetime | None] = mapped_column(
        DateTime(timezone=True),
        nullable=True,
    )
    completed_at: Mapped[datetime.datetime | None] = mapped_column(
        DateTime(timezone=True),
        nullable=True,
    )

    def __repr__(self) -> str:
        return (
            f"<Ingestion(id={self.id}, tenant_id={self.tenant_id}, "
            f"user_id={self.user_id}, source={self.source}, status={self.status})>"
        )


class IngestionItem(Base):
    """Individual card item within an ingestion batch.

    Each item represents a single card entry with its raw text input,
    quantity, and resolution status. The Catalog Service will resolve
    these to catalog_item_id references.
    """

    __tablename__ = "ingestion_item"

    id: Mapped[uuid.UUID] = mapped_column(
        UUID,
        primary_key=True,
        server_default=text("uuid_generate_v4()"),
    )
    ingestion_id: Mapped[uuid.UUID] = mapped_column(
        UUID,
        nullable=False,
        index=True,
    )
    item_index: Mapped[int] = mapped_column(
        Integer,
        nullable=False,
    )

    # Input
    raw_text: Mapped[str] = mapped_column(
        Text,
        nullable=False,
    )
    quantity: Mapped[int] = mapped_column(
        Integer,
        nullable=False,
        default=1,
    )
    # Metadata about the item (e.g., scan confidence, CSV row number)
    # Named 'item_metadata' to avoid conflict with SQLAlchemy's reserved 'metadata'
    item_metadata: Mapped[dict] = mapped_column(
        "metadata",  # Column name in DB is 'metadata'
        JSONB,
        nullable=False,
        default={},
    )

    # Resolution result (Integer enum for DB normalization)
    # Uses status_enum column (smallint), status VARCHAR is deprecated
    status: Mapped[int] = mapped_column(
        "status_enum",
        Integer,
        nullable=False,
        default=IngestionItemStatus.PENDING.value,
    )
    catalog_item_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID,
        nullable=True,
    )

    # For ambiguous matches
    candidates: Mapped[list] = mapped_column(
        JSONB,
        nullable=False,
        default=[],
    )
    resolution_reason: Mapped[str | None] = mapped_column(
        String(50),
        nullable=True,
    )

    # Timestamps
    created_at: Mapped[datetime.datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        nullable=False,
    )
    resolved_at: Mapped[datetime.datetime | None] = mapped_column(
        DateTime(timezone=True),
        nullable=True,
    )

    # Unique constraint
    __table_args__ = (
        UniqueConstraint("ingestion_id", "item_index", name="uq_ingestion_item_index"),
    )

    def __repr__(self) -> str:
        return (
            f"<IngestionItem(id={self.id}, ingestion_id={self.ingestion_id}, "
            f"raw_text={self.raw_text[:20]}..., status={self.status})>"
        )


class OutboxEvent(Base):
    """Outbox pattern for reliable event publishing (UNIFIED)."""

    __tablename__ = "outbox_event_unified"

    id: Mapped[uuid.UUID] = mapped_column(
        UUID,
        primary_key=True,
        server_default=text("uuid_generate_v4()"),
    )
    service_name: Mapped[str] = mapped_column(
        String(50),
        nullable=False,
        default="ingest",
        index=True,
    )

    # Event envelope (required fields)
    event_id: Mapped[str] = mapped_column(
        String(100),
        nullable=False,
        index=True,
    )
    event_type: Mapped[str] = mapped_column(
        String(255),
        nullable=False,
        index=True,
    )
    schema_version: Mapped[int] = mapped_column(
        Integer,
        nullable=False,
        default=1,
    )
    occurred_at: Mapped[datetime.datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        nullable=False,
    )
    producer: Mapped[str] = mapped_column(
        String(255),
        nullable=False,
        default="ingest-service",
    )

    # Partitioning and routing
    topic: Mapped[str] = mapped_column(
        String(255),
        nullable=False,
    )
    partition_key: Mapped[str | None] = mapped_column(
        String(255),
        nullable=True,
    )
    tenant_id: Mapped[str] = mapped_column(
        String(100),
        nullable=False,
        index=True,
    )
    user_id: Mapped[str] = mapped_column(
        String(200),
        nullable=False,
        index=True,
    )
    correlation_id: Mapped[str | None] = mapped_column(
        String(100),
        nullable=True,
    )
    idempotency_key: Mapped[str | None] = mapped_column(
        String(100),
        nullable=True,
        index=True,
    )

    # Event payload
    payload: Mapped[dict] = mapped_column(
        JSONB,
        nullable=False,
    )

    # Publishing status
    published: Mapped[bool] = mapped_column(
        default=False,
        nullable=False,
        index=True,
    )
    published_at: Mapped[datetime.datetime | None] = mapped_column(
        DateTime(timezone=True),
        nullable=True,
    )
    retry_count: Mapped[int] = mapped_column(
        default=0,
        nullable=False,
    )
    last_error: Mapped[str | None] = mapped_column(
        Text,
        nullable=True,
    )
    last_attempt_at: Mapped[datetime.datetime | None] = mapped_column(
        DateTime(timezone=True),
        nullable=True,
    )

    created_at: Mapped[datetime.datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        nullable=False,
    )

    # Unique constraint
    __table_args__ = (
        UniqueConstraint("service_name", "event_id", name="uq_outbox_event_unified"),
    )

    def __repr__(self) -> str:
        return (
            f"<OutboxEvent(id={self.id}, service_name={self.service_name}, "
            f"event_type={self.event_type}, published={self.published})>"
        )


class ProcessedEvent(Base):
    """Track processed events for idempotency (UNIFIED)."""

    __tablename__ = "processed_event_unified"
    __table_args__ = (
        UniqueConstraint(
            "service_name",
            "event_id",
            "consumer_name",
            name="uq_processed_event_unified",
        ),
    )

    id: Mapped[uuid.UUID] = mapped_column(
        UUID,
        primary_key=True,
        server_default=text("uuid_generate_v4()"),
    )
    service_name: Mapped[str] = mapped_column(
        String(50),
        nullable=False,
        default="ingest",
        index=True,
    )
    event_id: Mapped[str] = mapped_column(
        String(100),
        nullable=False,
        index=True,
    )
    consumer_name: Mapped[str] = mapped_column(
        String(255),
        nullable=False,
        index=True,
    )
    processed_at: Mapped[datetime.datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        nullable=False,
    )

    def __repr__(self) -> str:
        return (
            f"<ProcessedEvent(service_name={self.service_name}, "
            f"event_id={self.event_id}, consumer_name={self.consumer_name})>"
        )
