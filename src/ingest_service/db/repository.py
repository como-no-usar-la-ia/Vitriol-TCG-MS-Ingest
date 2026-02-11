"""Repository for ingestion operations."""

import logging
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

from sqlalchemy import and_, desc, select, text, update
from sqlalchemy.ext.asyncio import AsyncSession

from ingest_service.db.models import (
    Ingestion,
    IngestionItem,
    IngestionStatus,
    IngestionItemStatus,
    IngestionSource,
)
from ingest_service.db.models import (
    ingestion_item_status_from_string,
    ingestion_item_status_to_string,
    ingestion_source_from_string,
    ingestion_source_to_string,
    ingestion_status_from_string,
    ingestion_status_to_string,
)

logger = logging.getLogger(__name__)

SERVICE_NAME = "ingest"


@dataclass
class IngestionItemInput:
    """Input for creating an ingestion item."""

    raw_text: str
    quantity: int = 1
    metadata: dict | None = None


@dataclass
class IngestionStats:
    """Statistics for an ingestion batch."""

    total_items: int
    resolved_items: int
    failed_items: int


class IngestionRepository:
    """Repository for ingestion table operations."""

    STATUS_PENDING = IngestionStatus.PENDING
    STATUS_PROCESSING = IngestionStatus.PROCESSING
    STATUS_COMPLETED = IngestionStatus.COMPLETED
    STATUS_FAILED = IngestionStatus.FAILED

    ITEM_STATUS_PENDING = IngestionItemStatus.PENDING
    ITEM_STATUS_RESOLVED = IngestionItemStatus.RESOLVED
    ITEM_STATUS_UNRESOLVED = IngestionItemStatus.UNRESOLVED
    ITEM_STATUS_FAILED = IngestionItemStatus.FAILED

    # Source enum mapping
    SOURCE_MAP = {
        "scan": IngestionSource.SCAN,
        "csv": IngestionSource.CSV,
        "import": IngestionSource.IMPORT,
        "paste": IngestionSource.PASTE,
        "api": IngestionSource.API,
    }

    def __init__(self, session: AsyncSession) -> None:
        """Initialize repository.

        Args:
            session: SQLAlchemy async session
        """
        self._session = session

    async def create_batch(
        self,
        tenant_id: uuid.UUID,
        user_id: str,
        source: str,
        items: list[IngestionItemInput],
        correlation_id: str,
        idempotency_key: str | None = None,
        game_id: uuid.UUID | None = None,
        image_ref: str | None = None,
        raw_payload: dict | None = None,
    ) -> uuid.UUID:
        """Create a new ingestion batch with items.

        Args:
            tenant_id: Tenant UUID
            user_id: User identifier
            source: Source type (scan, csv, import, paste)
            items: List of items to ingest
            correlation_id: Correlation ID for tracing
            idempotency_key: Optional idempotency key
            game_id: Optional game UUID
            image_ref: Optional image reference for scans
            raw_payload: Optional raw payload data

        Returns:
            The batch_id (UUID)
        """
        batch_id = uuid.uuid4()

        # Build raw payload if not provided
        if raw_payload is None:
            raw_payload = {
                "source": source,
                "items": [
                    {
                        "raw_text": item.raw_text,
                        "quantity": item.quantity,
                        "metadata": item.metadata,
                    }
                    for item in items
                ],
            }

        # Create ingestion batch
        ingestion = Ingestion(
            id=batch_id,
            tenant_id=tenant_id,
            user_id=user_id,
            game_id=game_id,
            source=ingestion_source_from_string(source),
            raw_payload=raw_payload,
            image_ref=image_ref,
            status=self.STATUS_PENDING,
            total_items=len(items),
            resolved_items=0,
            failed_items=0,
            correlation_id=correlation_id,
            idempotency_key=idempotency_key,
        )
        self._session.add(ingestion)

        # Create ingestion items
        for idx, item in enumerate(items):
            ingestion_item = IngestionItem(
                id=uuid.uuid4(),
                ingestion_id=batch_id,
                item_index=idx,
                raw_text=item.raw_text,
                quantity=item.quantity,
                item_metadata=item.metadata or {},
                status=self.ITEM_STATUS_PENDING,
            )
            self._session.add(ingestion_item)

        await self._session.flush()
        logger.info(
            f"Created ingestion batch {batch_id} for {tenant_id}:{user_id} "
            f"with {len(items)} items from {source}"
        )
        return batch_id

    async def get_batch(self, batch_id: uuid.UUID) -> Ingestion | None:
        """Get ingestion batch by ID.

        Args:
            batch_id: Batch UUID

        Returns:
            Ingestion instance or None
        """
        result = await self._session.execute(
            select(Ingestion).where(Ingestion.id == batch_id)
        )
        return result.scalar_one_or_none()

    async def get_batch_items(self, batch_id: uuid.UUID) -> list[IngestionItem]:
        """Get all items for an ingestion batch (alias for get_items).

        Args:
            batch_id: Batch UUID

        Returns:
            List of IngestionItem instances
        """
        return await self.get_items(batch_id)

    async def get_batch_by_idempotency_key(
        self, idempotency_key: str
    ) -> Ingestion | None:
        """Get ingestion batch by idempotency key.

        Args:
            idempotency_key: Idempotency key

        Returns:
            Ingestion instance or None
        """
        result = await self._session.execute(
            select(Ingestion).where(Ingestion.idempotency_key == idempotency_key)
        )
        return result.scalar_one_or_none()

    async def get_items(self, ingestion_id: uuid.UUID) -> list[IngestionItem]:
        """Get all items for an ingestion batch.

        Args:
            ingestion_id: Ingestion UUID

        Returns:
            List of IngestionItem instances
        """
        result = await self._session.execute(
            select(IngestionItem)
            .where(IngestionItem.ingestion_id == ingestion_id)
            .order_by(IngestionItem.item_index)
        )
        return list(result.scalars().all())

    async def update_status(
        self,
        batch_id: uuid.UUID,
        status: str,
        error_code: str | None = None,
        error_message: str | None = None,
    ) -> None:
        """Update ingestion batch status.

        Args:
            batch_id: Batch UUID
            status: New status
            error_code: Optional error code
            error_message: Optional error message
        """
        status_int = ingestion_status_from_string(status)
        values: dict[str, Any] = {"status": status_int}

        if status_int == self.STATUS_PROCESSING:
            values["started_at"] = datetime.now(timezone.utc)
        elif status_int in (self.STATUS_COMPLETED, self.STATUS_FAILED):
            values["completed_at"] = datetime.now(timezone.utc)

        if error_code is not None:
            values["error_code"] = error_code
        if error_message is not None:
            values["error_message"] = error_message

        await self._session.execute(
            update(Ingestion)
            .where(Ingestion.id == batch_id)
            .values(**values)
        )
        await self._session.flush()
        logger.debug(f"Updated batch {batch_id} status to {status}")

    async def update_stats(
        self,
        batch_id: uuid.UUID,
        resolved_items: int | None = None,
        failed_items: int | None = None,
    ) -> None:
        """Update ingestion batch stats.

        Args:
            batch_id: Batch UUID
            resolved_items: Optional resolved count
            failed_items: Optional failed count
        """
        values: dict[str, Any] = {}
        if resolved_items is not None:
            values["resolved_items"] = resolved_items
        if failed_items is not None:
            values["failed_items"] = failed_items

        if values:
            await self._session.execute(
                update(Ingestion).where(Ingestion.id == batch_id).values(**values)
            )
            await self._session.flush()

    async def get_stats(self, batch_id: uuid.UUID) -> IngestionStats:
        """Get statistics for an ingestion batch.

        Args:
            batch_id: Batch UUID

        Returns:
            IngestionStats instance
        """
        batch = await self.get_batch(batch_id)
        if batch is None:
            raise ValueError(f"Batch {batch_id} not found")

        return IngestionStats(
            total_items=batch.total_items,
            resolved_items=batch.resolved_items,
            failed_items=batch.failed_items,
        )

    async def list_batches(
        self,
        tenant_id: uuid.UUID,
        user_id: str | None = None,
        status: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> list[Ingestion]:
        """List ingestion batches with filtering.

        Args:
            tenant_id: Tenant UUID
            user_id: Optional user ID filter
            status: Optional status filter
            limit: Max results
            offset: Results offset

        Returns:
            List of Ingestion instances
        """
        conditions = [Ingestion.tenant_id == tenant_id]

        if user_id:
            conditions.append(Ingestion.user_id == user_id)
        if status:
            conditions.append(Ingestion.status == ingestion_status_from_string(status))

        result = await self._session.execute(
            select(Ingestion)
            .where(and_(*conditions))
            .order_by(desc(Ingestion.created_at))
            .limit(limit)
            .offset(offset)
        )
        return list(result.scalars().all())

    async def count_batches(
        self,
        tenant_id: uuid.UUID,
        user_id: str | None = None,
        status: str | None = None,
    ) -> int:
        """Count ingestion batches with filtering.

        Args:
            tenant_id: Tenant UUID
            user_id: Optional user ID filter
            status: Optional status filter

        Returns:
            Count of batches
        """
        conditions = [Ingestion.tenant_id == tenant_id]

        if user_id:
            conditions.append(Ingestion.user_id == user_id)
        if status:
            conditions.append(Ingestion.status == ingestion_status_from_string(status))

        result = await self._session.execute(
            select(text("COUNT(*)"))
            .select_from(select(Ingestion).where(and_(*conditions)).subquery())
        )
        return result.scalar() or 0

    async def update_item_status(
        self,
        item_id: uuid.UUID,
        status: str,
        catalog_item_id: uuid.UUID | None = None,
        candidates: list | None = None,
        resolution_reason: str | None = None,
    ) -> None:
        """Update ingestion item status.

        Args:
            item_id: Item UUID
            status: New status
            catalog_item_id: Optional resolved catalog item ID
            candidates: Optional candidates list
            resolution_reason: Optional resolution reason
        """
        values: dict[str, Any] = {"status": ingestion_item_status_from_string(status)}

        if status in ("resolved", "unresolved", "failed"):
            values["resolved_at"] = datetime.now(timezone.utc)

        if catalog_item_id is not None:
            values["catalog_item_id"] = catalog_item_id
        if candidates is not None:
            values["candidates"] = candidates
        if resolution_reason is not None:
            values["resolution_reason"] = resolution_reason

        await self._session.execute(
            update(IngestionItem).where(IngestionItem.id == item_id).values(**values)
        )
        await self._session.flush()
