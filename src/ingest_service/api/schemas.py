"""Pydantic schemas for Ingest API."""

import uuid
from datetime import datetime
from enum import StrEnum

from pydantic import BaseModel, Field, field_validator


class IngestionSource(StrEnum):
    """Source of card ingestion."""

    SCAN = "scan"
    CSV = "csv"
    IMPORT = "import"
    PASTE = "paste"


class IngestItemRequest(BaseModel):
    """Single item in ingest request."""

    raw_text: str = Field(..., min_length=1, description="Card name or OCR text")
    quantity: int = Field(1, ge=1, le=1000, description="Number of copies")
    metadata: dict | None = Field(None, description="Additional metadata")


class IngestRequest(BaseModel):
    """Request to ingest cards."""

    source: IngestionSource = Field(
        IngestionSource.PASTE, description="Source of the ingestion"
    )
    tcg: str | None = Field(None, pattern="^(mtg|pokemon|yugioh)$", description="TCG type hint")
    items: list[IngestItemRequest] = Field(
        ..., min_length=1, max_length=500, description="Items to ingest"
    )
    idempotency_key: str | None = Field(
        None, max_length=100, description="Idempotency key for deduplication"
    )

    @field_validator("items")
    @classmethod
    def validate_items_not_empty(cls, v: list[IngestItemRequest]) -> list[IngestItemRequest]:
        """Validate items list is not empty."""
        if not v:
            raise ValueError("items must not be empty")
        return v


class IngestResponse(BaseModel):
    """Response from ingest request."""

    batch_id: uuid.UUID = Field(..., description="Unique batch identifier")
    status: str = Field(..., description="Batch status")
    item_count: int = Field(..., description="Number of items in batch")
    message: str = Field(..., description="Response message")


class IngestStatusResponse(BaseModel):
    """Response for ingestion status."""

    batch_id: uuid.UUID = Field(..., description="Batch identifier")
    status: str = Field(..., description="Current status")
    source: str = Field(..., description="Ingestion source")
    total_items: int = Field(..., description="Total items in batch")
    resolved_items: int = Field(..., description="Successfully resolved items")
    failed_items: int = Field(..., description="Failed items")
    created_at: datetime = Field(..., description="When batch was created")
    started_at: datetime | None = Field(None, description="When processing started")
    completed_at: datetime | None = Field(None, description="When processing completed")
    error_message: str | None = Field(None, description="Error message if failed")


class IngestItemListResponse(BaseModel):
    """Response for ingestion list."""

    items: list[IngestStatusResponse] = Field(..., description="List of ingestion batches")
    total: int = Field(..., description="Total count")
    page: int = Field(..., description="Current page")
    limit: int = Field(..., description="Items per page")


class HealthResponse(BaseModel):
    """Health check response."""

    status: str = Field(..., description="Service status")
    service: str = Field(..., description="Service name")
    version: str = Field(..., description="Service version")
