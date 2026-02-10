"""Pydantic schemas for Ingest API."""

import uuid
from datetime import datetime
from enum import StrEnum

from pydantic import BaseModel, Field, computed_field, field_validator


class IngestionSource(StrEnum):
    """Source of card ingestion."""

    SCAN = "scan"
    CSV = "csv"
    IMPORT = "import"
    PASTE = "paste"
    API = "api"


class CardCondition(StrEnum):
    """Card condition values."""

    MINT = "mint"
    NEAR_MINT = "near_mint"
    EXCELLENT = "excellent"
    GOOD = "good"
    PLAYED = "played"
    POOR = "poor"


class IngestItemRequest(BaseModel):
    """Single item in ingest request."""

    raw_text: str = Field(..., min_length=1, description="Card name or OCR text")
    quantity: int = Field(1, ge=1, le=1000, description="Number of copies")
    condition: str | None = Field(None, description="Card condition")
    set_code: str | None = Field(None, min_length=1, max_length=20, description="Set code hint")
    metadata: dict | None = Field(None, description="Additional metadata")

    @field_validator("condition")
    @classmethod
    def validate_condition(cls, v: str | None) -> str | None:
        """Validate condition if provided."""
        if v is not None:
            valid_conditions = {c.value for c in CardCondition}
            if v not in valid_conditions:
                raise ValueError(
                    f"Invalid condition: {v}. Must be one of: {', '.join(sorted(valid_conditions))}"
                )
        return v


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

    # For backward compatibility, expose item_count as items_submitted in JSON
    @computed_field
    @property
    def items_submitted(self) -> int:
        return self.item_count

    model_config = {"populate_by_name": True}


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
    items: list["IngestionItemStatus"] | None = Field(None, description="Items in this batch")

    # For backward compatibility, expose batch_id as id in JSON
    @computed_field
    @property
    def id(self) -> uuid.UUID:
        return self.batch_id

    model_config = {"populate_by_name": True}


class IngestionItemStatus(BaseModel):
    """Status of a single ingestion item."""

    id: uuid.UUID = Field(..., description="Item ID")
    raw_text: str = Field(..., description="Original input text")
    quantity: int = Field(..., description="Number of copies")
    status: str = Field(..., description="Item status")
    catalog_item_id: uuid.UUID | None = Field(None, description="Resolved catalog item ID")
    metadata: dict | None = Field(None, description="Item metadata")
    created_at: datetime = Field(..., description="When item was created")
    resolved_at: datetime | None = Field(None, description="When item was resolved")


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
