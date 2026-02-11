"""HTTP API routes for Ingest Service."""

import logging
import uuid
from datetime import datetime, timezone

from fastapi import APIRouter, Body, HTTPException, status
from sqlalchemy import delete

from ingest_service.api.dependencies import DBSession, CorrelationId, TenantId, UserId, IdempotencyKey
from ingest_service.api.schemas import (
    HealthResponse,
    IngestRequest,
    IngestResponse,
    IngestStatusResponse,
    IngestItemListResponse,
    IngestionItemStatus as IngestionItemStatusSchema,
)
from ingest_service.config import get_settings
from ingest_service.db.outbox import OutboxRepository
from ingest_service.db.repository import IngestionRepository, IngestionItemInput
from ingest_service.db.models import (
    IngestionItemStatus,
    IngestionStatus,
    IngestionSource,
    IngestionItem,
    ingestion_item_status_to_string,
    ingestion_source_to_string,
    ingestion_status_to_string,
)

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
    idempotency_key_header: IdempotencyKey = None,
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
        idempotency_key_header: Idempotency key from X-Idempotency-Key header

    Returns:
        IngestResponse with batch_id and status
    """
    # Use header idempotency key if provided, otherwise use body
    idempotency_key = idempotency_key_header or request.idempotency_key

    # Check for idempotency
    if idempotency_key:
        repo = IngestionRepository(session)
        existing = await repo.get_batch_by_idempotency_key(idempotency_key)
        if existing:
            # Return existing batch
            return IngestResponse(
                batch_id=existing.id,
                status=ingestion_status_to_string(existing.status),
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
        idempotency_key=idempotency_key,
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
        idempotency_key=idempotency_key or str(batch_id),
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
        status=ingestion_status_to_string(IngestionStatus.PENDING.value),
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
        IngestStatusResponse with current status and items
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

    # Get items for this batch
    items = await repo.get_batch_items(batch_id)

    item_statuses = [
        IngestionItemStatusSchema(
            id=item.id,
            raw_text=item.raw_text,
            quantity=item.quantity,
            status=ingestion_item_status_to_string(item.status),
            catalog_item_id=item.catalog_item_id,
            metadata=item.item_metadata,
            created_at=item.created_at,
            resolved_at=item.resolved_at,
        )
        for item in items
    ]

    # Calculate actual stats from items (more reliable than stored counters)
    # status_enum values: 0=pending, 1=resolved, 2=unresolved, 3=failed
    resolved_count = sum(1 for item in items if item.status == 1)  # RESOLVED
    failed_count = sum(1 for item in items if item.status in [2, 3])  # UNRESOLVED or FAILED
    total_count = len(items)

    return IngestStatusResponse(
        batch_id=batch.id,
        status=ingestion_status_to_string(batch.status),
        source=ingestion_source_to_string(batch.source),
        total_items=total_count,  # Use actual count from items
        resolved_items=resolved_count,  # Calculate dynamically
        failed_items=failed_count,  # Calculate dynamically
        created_at=batch.created_at,
        started_at=batch.started_at,
        completed_at=batch.completed_at,
        error_message=batch.error_message,
        items=item_statuses,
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
    settings = get_settings()
    if limit > settings.api_max_page_size:
        limit = settings.api_max_page_size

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
            status=ingestion_status_to_string(batch.status),
            source=ingestion_source_to_string(batch.source),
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


@router.get("/{batch_id}/items/{item_id}", response_model=IngestionItemStatusSchema)
async def get_ingestion_item(
    batch_id: uuid.UUID,
    item_id: uuid.UUID,
    session: DBSession,
    tenant_id: TenantId,
    user_id: UserId,
) -> IngestionItemStatusSchema:
    """Get details of a specific ingestion item.

    Args:
        batch_id: Batch UUID
        item_id: Item UUID
        session: Database session
        tenant_id: Tenant UUID
        user_id: User ID

    Returns:
        IngestionItemStatus with item details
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

    # Get all items for this batch
    items = await repo.get_batch_items(batch_id)

    # Find the specific item
    for item in items:
        if item.id == item_id:
            return IngestionItemStatusSchema(
                id=item.id,
                raw_text=item.raw_text,
                quantity=item.quantity,
                status=ingestion_item_status_to_string(item.status),
                catalog_item_id=item.catalog_item_id,
                metadata=item.item_metadata,
                created_at=item.created_at,
                resolved_at=item.resolved_at,
            )

    raise HTTPException(
        status_code=status.HTTP_404_NOT_FOUND,
        detail=f"Item {item_id} not found in batch {batch_id}",
    )


@router.put("/{batch_id}/items/{item_id}", response_model=IngestionItemStatusSchema)
async def update_ingestion_item(
    batch_id: uuid.UUID,
    item_id: uuid.UUID,
    session: DBSession,
    tenant_id: TenantId,
    user_id: UserId,
    raw_text: str | None = Body(default=None, description="New raw text"),
    quantity: int | None = Body(default=None, ge=1, le=1000, description="New quantity"),
) -> IngestionItemStatusSchema:
    """Update an ingestion item.

    Args:
        batch_id: Batch UUID
        item_id: Item UUID
        raw_text: New raw text (optional)
        quantity: New quantity (optional)
        session: Database session
        tenant_id: Tenant UUID
        user_id: User ID

    Returns:
        Updated IngestionItemStatus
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

    # Only allow updates if batch is still pending
    if batch.status != IngestionStatus.PENDING.value:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Can only update items in pending batches",
        )

    # Get all items for this batch
    items = await repo.get_batch_items(batch_id)

    # Find the specific item
    for item in items:
        if item.id == item_id:
            # Update fields if provided
            if raw_text is not None:
                item.raw_text = raw_text
            if quantity is not None:
                item.quantity = quantity

            await session.flush()

            return IngestionItemStatusSchema(
                id=item.id,
                raw_text=item.raw_text,
                quantity=item.quantity,
                status=ingestion_item_status_to_string(item.status),
                catalog_item_id=item.catalog_item_id,
                metadata=item.item_metadata,
                created_at=item.created_at,
                resolved_at=item.resolved_at,
            )

    raise HTTPException(
        status_code=status.HTTP_404_NOT_FOUND,
        detail=f"Item {item_id} not found in batch {batch_id}",
    )


@router.delete("/{batch_id}/items/{item_id}", status_code=status.HTTP_204_NO_CONTENT)
async def delete_ingestion_item(
    batch_id: uuid.UUID,
    item_id: uuid.UUID,
    session: DBSession,
    tenant_id: TenantId,
    user_id: UserId,
) -> None:
    """Delete an ingestion item.

    Args:
        batch_id: Batch UUID
        item_id: Item UUID
        session: Database session
        tenant_id: Tenant UUID
        user_id: User ID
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

    # Only allow deletion if batch is still pending
    if batch.status != IngestionStatus.PENDING.value:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Can only delete items from pending batches",
        )

    # Delete the item
    from sqlalchemy import delete

    await session.execute(
        delete(IngestionItem).where(
            IngestionItem.id == item_id,
            IngestionItem.ingestion_id == batch_id,
        )
    )
    await session.commit()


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
