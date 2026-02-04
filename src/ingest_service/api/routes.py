"""HTTP API routes for Ingest Service."""

import logging
import uuid
from datetime import datetime, timezone

from fastapi import APIRouter, HTTPException, status

from ingest_service.api.dependencies import DBSession, CorrelationId, TenantId, UserId
from ingest_service.api.schemas import (
    HealthResponse,
    IngestRequest,
    IngestResponse,
    IngestStatusResponse,
    IngestItemListResponse,
)
from ingest_service.config import get_settings
from ingest_service.db.outbox import OutboxRepository
from ingest_service.db.repository import IngestionRepository, IngestionItemInput
from ingest_service.db.models import IngestionStatus

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/ingest", tags=["Ingest"])
health_router = APIRouter(tags=["Health"])


@router.post("", response_model=IngestResponse, status_code=status.HTTP_202_ACCEPTED)
async def submit_ingestion(
    request: IngestRequest,
    session: DBSession,
    tenant_id: TenantId,
    user_id: UserId,
    correlation_id: CorrelationId,
) -> IngestResponse:
    """Submit cards for ingestion.

    Creates a new ingestion batch and publishes evt.ingest.accepted.v1
    for the Catalog Service to process.

    Args:
        request: Ingest request with items
        session: Database session
        tenant_id: Tenant UUID
        user_id: User ID
        correlation_id: Correlation ID for tracing

    Returns:
        IngestResponse with batch_id and status
    """
    # Check for idempotency
    if request.idempotency_key:
        repo = IngestionRepository(session)
        existing = await repo.get_batch_by_idempotency_key(request.idempotency_key)
        if existing:
            # Return existing batch
            return IngestResponse(
                batch_id=existing.id,
                status=existing.status,
                item_count=existing.total_items,
                message="Existing batch returned (idempotent request)",
            )

    # Validate items count
    if len(request.items) > get_settings().max_items_per_batch:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=f"Too many items: maximum {get_settings().max_items_per_batch} per batch",
        )

    # Convert items
    items = [
        IngestionItemInput(
            raw_text=item.raw_text,
            quantity=item.quantity,
            metadata=item.metadata,
        )
        for item in request.items
    ]

    # Create ingestion batch
    repo = IngestionRepository(session)
    batch_id = await repo.create_batch(
        tenant_id=tenant_id,
        user_id=user_id,
        source=request.source.value,
        items=items,
        correlation_id=correlation_id,
        idempotency_key=request.idempotency_key,
    )

    # Publish accepted event
    outbox = OutboxRepository(session)

    # Import event schemas here to avoid circular imports
    from mtcg_events.events.ingest import IngestAcceptedEvent
    from mtcg_events.types import IngestionSource

    event = IngestAcceptedEvent.create(
        event_id=uuid.uuid4(),
        occurred_at=datetime.now(timezone.utc),
        tenant_id=str(tenant_id),
        user_id=user_id,
        correlation_id=correlation_id,
        idempotency_key=request.idempotency_key or str(batch_id),
        batch_id=batch_id,
        source=IngestionSource(request.source.value),
        item_count=len(items),
    )
    await outbox.insert(event)

    await session.commit()

    logger.info(
        f"Created ingestion batch {batch_id} for {tenant_id}:{user_id} "
        f"with {len(items)} items from {request.source.value}"
    )

    return IngestResponse(
        batch_id=batch_id,
        status=IngestionStatus.PENDING.value,
        item_count=len(items),
        message="Ingestion batch accepted for processing",
    )


@router.get("/{batch_id}", response_model=IngestStatusResponse)
async def get_ingestion_status(
    batch_id: uuid.UUID,
    session: DBSession,
    tenant_id: TenantId,
    user_id: UserId,
) -> IngestStatusResponse:
    """Get status of an ingestion batch.

    Args:
        batch_id: Batch UUID
        session: Database session
        tenant_id: Tenant UUID
        user_id: User ID

    Returns:
        IngestStatusResponse with current status
    """
    repo = IngestionRepository(session)
    batch = await repo.get_batch(batch_id)

    if batch is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Batch {batch_id} not found",
        )

    # Verify ownership
    if batch.tenant_id != tenant_id or batch.user_id != user_id:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Access denied to this batch",
        )

    return IngestStatusResponse(
        batch_id=batch.id,
        status=batch.status,
        source=batch.source,
        total_items=batch.total_items,
        resolved_items=batch.resolved_items,
        failed_items=batch.failed_items,
        created_at=batch.created_at,
        started_at=batch.started_at,
        completed_at=batch.completed_at,
        error_message=batch.error_message,
    )


@router.get("", response_model=IngestItemListResponse)
async def list_ingestions(
    session: DBSession,
    tenant_id: TenantId,
    user_id: UserId,
    page: int = 1,
    limit: int = 50,
    status_filter: str | None = None,
) -> IngestItemListResponse:
    """List ingestion batches for a user.

    Args:
        session: Database session
        tenant_id: Tenant UUID
        user_id: User ID
        page: Page number (1-indexed)
        limit: Items per page
        status_filter: Optional status filter

    Returns:
        IngestItemListResponse with batches
    """
    if limit > 100:
        limit = 100

    repo = IngestionRepository(session)
    offset = (page - 1) * limit

    batches = await repo.list_batches(
        tenant_id=tenant_id,
        user_id=user_id,
        status=status_filter,
        limit=limit,
        offset=offset,
    )

    total = await repo.count_batches(
        tenant_id=tenant_id,
        user_id=user_id,
        status=status_filter,
    )

    items = [
        IngestStatusResponse(
            batch_id=batch.id,
            status=batch.status,
            source=batch.source,
            total_items=batch.total_items,
            resolved_items=batch.resolved_items,
            failed_items=batch.failed_items,
            created_at=batch.created_at,
            started_at=batch.started_at,
            completed_at=batch.completed_at,
            error_message=batch.error_message,
        )
        for batch in batches
    ]

    return IngestItemListResponse(items=items, total=total, page=page, limit=limit)


@health_router.get("/health", response_model=HealthResponse)
async def health_check() -> HealthResponse:
    """Health check endpoint.

    Returns:
        HealthResponse with service status
    """
    return HealthResponse(
        status="healthy",
        service="ingest-service",
        version="0.1.0",
    )
