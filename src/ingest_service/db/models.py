"""SQLAlchemy models for Ingest Service."""

import datetime
import uuid
from enum import IntEnum

# Import shared models from mtcg_common
# Re-exports: conftest y tests los importan desde este módulo (contrato del paquete)
from mtcg_common.db.models import Base, OutboxEvent, ProcessedEvent  # noqa: F401
from sqlalchemy import (
    DateTime,
    Index,
    Integer,
    SmallInteger,
    String,
    Text,
    UniqueConstraint,
    func,
    text,
)
from sqlalchemy.dialects.postgresql import JSONB, UUID
from sqlalchemy.orm import Mapped, mapped_column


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
    __table_args__ = (
        Index("idx_ingestion_tenant", "tenant_id"),
        Index("idx_ingestion_user", "tenant_id", "user_id"),
        Index("idx_ingestion_status", "status"),
        Index("idx_ingestion_correlation", "correlation_id"),
    )

    id: Mapped[uuid.UUID] = mapped_column(
        UUID,
        primary_key=True,
        server_default=text("uuid_generate_v4()"),
    )
    tenant_id: Mapped[uuid.UUID] = mapped_column(
        UUID,
        nullable=False,
    )
    user_id: Mapped[str] = mapped_column(
        String(200),
        nullable=False,
    )
    game_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID,
        nullable=True,
    )

    # Source information (SmallInteger enum for DB normalization)
    source: Mapped[int] = mapped_column(
        "source",
        SmallInteger,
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

    # Processing status (SmallInteger enum for DB normalization)
    status: Mapped[int] = mapped_column(
        "status",
        SmallInteger,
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
    __table_args__ = (
        UniqueConstraint("ingestion_id", "item_index", name="uq_ingestion_item"),
        Index("idx_ingestion_item_ingestion", "ingestion_id"),
        Index("idx_ingestion_item_status", "status"),
    )

    id: Mapped[uuid.UUID] = mapped_column(
        UUID,
        primary_key=True,
        server_default=text("uuid_generate_v4()"),
    )
    ingestion_id: Mapped[uuid.UUID] = mapped_column(
        UUID,
        nullable=False,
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

    # Resolution result (SmallInteger enum for DB normalization)
    status: Mapped[int] = mapped_column(
        "status",
        SmallInteger,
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

    def __repr__(self) -> str:
        return (
            f"<IngestionItem(id={self.id}, ingestion_id={self.ingestion_id}, "
            f"raw_text={self.raw_text[:20]}..., status={self.status})>"
        )

