"""Tests for IngestionRepository."""

import uuid

import pytest
from sqlalchemy import text

from ingest_service.db.models import IngestionItemStatus, IngestionSource, IngestionStatus
from ingest_service.db.repository import IngestionItemInput, IngestionRepository


class TestIngestionRepository:
    """Tests for IngestionRepository."""

    @pytest.mark.asyncio
    async def test_create_batch(self, db_session, sample_tenant):
        """Test creating an ingestion batch."""
        repo = IngestionRepository(db_session)

        items = [
            IngestionItemInput(raw_text="Lightning Bolt", quantity=4),
            IngestionItemInput(raw_text="Black Lotus", quantity=1),
        ]

        batch_id = await repo.create_batch(
            tenant_id=sample_tenant,
            user_id="test-user",
            source="paste",
            items=items,
            correlation_id="test-correlation",
        )

        assert batch_id is not None

        batch = await repo.get_batch(batch_id)
        assert batch is not None
        assert batch.total_items == 2
        assert batch.source == IngestionSource.PASTE.value
        assert batch.status == IngestionStatus.PENDING.value
        assert batch.tenant_id == sample_tenant
        assert batch.user_id == "test-user"

    @pytest.mark.asyncio
    async def test_get_batch_not_found(self, db_session):
        """Test getting a non-existent batch."""
        repo = IngestionRepository(db_session)
        batch = await repo.get_batch(uuid.uuid4())
        assert batch is None

    @pytest.mark.asyncio
    async def test_get_batch_by_idempotency_key(self, db_session, sample_tenant):
        """Test getting batch by idempotency key."""
        repo = IngestionRepository(db_session)

        items = [IngestionItemInput(raw_text="Lightning Bolt", quantity=4)]

        batch_id = await repo.create_batch(
            tenant_id=sample_tenant,
            user_id="test-user",
            source="paste",
            items=items,
            correlation_id="test-correlation",
            idempotency_key="test-key-123",
        )

        batch = await repo.get_batch_by_idempotency_key("test-key-123")
        assert batch is not None
        assert batch.id == batch_id

    @pytest.mark.asyncio
    async def test_update_status(self, db_session, sample_tenant):
        """Test updating batch status."""
        repo = IngestionRepository(db_session)

        items = [IngestionItemInput(raw_text="Lightning Bolt", quantity=4)]

        batch_id = await repo.create_batch(
            tenant_id=sample_tenant,
            user_id="test-user",
            source="paste",
            items=items,
            correlation_id="test-correlation",
        )

        await repo.update_status(batch_id, IngestionStatus.PROCESSING.value)

        batch = await repo.get_batch(batch_id)
        assert batch.status == IngestionStatus.PROCESSING.value
        assert batch.started_at is not None

    @pytest.mark.asyncio
    async def test_update_status_with_error(self, db_session, sample_tenant):
        """Test updating batch status with error."""
        repo = IngestionRepository(db_session)

        items = [IngestionItemInput(raw_text="Lightning Bolt", quantity=4)]

        batch_id = await repo.create_batch(
            tenant_id=sample_tenant,
            user_id="test-user",
            source="paste",
            items=items,
            correlation_id="test-correlation",
        )

        await repo.update_status(
            batch_id,
            IngestionStatus.FAILED.value,
            error_code="VALIDATION_ERROR",
            error_message="Invalid card format",
        )

        batch = await repo.get_batch(batch_id)
        assert batch.status == IngestionStatus.FAILED.value
        assert batch.error_code == "VALIDATION_ERROR"
        assert batch.error_message == "Invalid card format"
        assert batch.completed_at is not None

    @pytest.mark.asyncio
    async def test_get_items(self, db_session, sample_tenant):
        """Test getting items for a batch."""
        repo = IngestionRepository(db_session)

        items = [
            IngestionItemInput(raw_text="Lightning Bolt", quantity=4),
            IngestionItemInput(raw_text="Black Lotus", quantity=1),
        ]

        batch_id = await repo.create_batch(
            tenant_id=sample_tenant,
            user_id="test-user",
            source="paste",
            items=items,
            correlation_id="test-correlation",
        )

        batch_items = await repo.get_items(batch_id)
        assert len(batch_items) == 2
        assert batch_items[0].raw_text == "Lightning Bolt"
        assert batch_items[0].quantity == 4
        assert batch_items[1].raw_text == "Black Lotus"
        assert batch_items[1].quantity == 1

    @pytest.mark.asyncio
    async def test_update_stats(self, db_session, sample_tenant):
        """Test updating batch stats."""
        repo = IngestionRepository(db_session)

        items = [
            IngestionItemInput(raw_text="Lightning Bolt", quantity=4),
            IngestionItemInput(raw_text="Black Lotus", quantity=1),
        ]

        batch_id = await repo.create_batch(
            tenant_id=sample_tenant,
            user_id="test-user",
            source="paste",
            items=items,
            correlation_id="test-correlation",
        )

        await repo.update_stats(batch_id, resolved_items=1, failed_items=1)

        batch = await repo.get_batch(batch_id)
        assert batch.resolved_items == 1
        assert batch.failed_items == 1

    @pytest.mark.asyncio
    async def test_get_stats(self, db_session, sample_tenant):
        """Test getting batch stats."""
        repo = IngestionRepository(db_session)

        items = [
            IngestionItemInput(raw_text="Lightning Bolt", quantity=4),
            IngestionItemInput(raw_text="Black Lotus", quantity=1),
        ]

        batch_id = await repo.create_batch(
            tenant_id=sample_tenant,
            user_id="test-user",
            source="paste",
            items=items,
            correlation_id="test-correlation",
        )

        await repo.update_stats(batch_id, resolved_items=2)

        stats = await repo.get_stats(batch_id)
        assert stats.total_items == 2
        assert stats.resolved_items == 2
        assert stats.failed_items == 0

    @pytest.mark.asyncio
    async def test_list_batches(self, db_session, sample_tenant):
        """Test listing batches."""
        repo = IngestionRepository(db_session)

        # Create multiple batches
        for i in range(3):
            items = [IngestionItemInput(raw_text=f"Card {i}", quantity=1)]
            await repo.create_batch(
                tenant_id=sample_tenant,
                user_id="test-user",
                source="paste",
                items=items,
                correlation_id=f"test-correlation-{i}",
            )

        batches = await repo.list_batches(
            tenant_id=sample_tenant,
            user_id="test-user",
            limit=10,
        )

        assert len(batches) == 3

    @pytest.mark.asyncio
    async def test_count_batches(self, db_session, sample_tenant):
        """Test counting batches."""
        repo = IngestionRepository(db_session)

        # Create multiple batches
        for i in range(3):
            items = [IngestionItemInput(raw_text=f"Card {i}", quantity=1)]
            await repo.create_batch(
                tenant_id=sample_tenant,
                user_id="test-user",
                source="paste",
                items=items,
                correlation_id=f"test-correlation-{i}",
            )

        count = await repo.count_batches(
            tenant_id=sample_tenant,
            user_id="test-user",
        )

        assert count == 3

    @pytest.mark.asyncio
    async def test_update_item_status(self, db_session, sample_tenant):
        """Test updating item status."""
        repo = IngestionRepository(db_session)

        items = [IngestionItemInput(raw_text="Lightning Bolt", quantity=4)]

        batch_id = await repo.create_batch(
            tenant_id=sample_tenant,
            user_id="test-user",
            source="paste",
            items=items,
            correlation_id="test-correlation",
        )

        batch_items = await repo.get_items(batch_id)
        item_id = batch_items[0].id

        # Create a catalog_item record for FK constraint
        catalog_item_id = uuid.uuid4()
        game_id = uuid.uuid4()
        await db_session.execute(text("""
            INSERT INTO game (id, code, name, is_active, created_at, updated_at)
            VALUES (:gid, :code, :name, true, now(), now())
            ON CONFLICT (id) DO NOTHING
        """), {"gid": str(game_id), "code": "mtg-test", "name": "MTG Test"})
        await db_session.execute(text("""
            INSERT INTO catalog_item (id, game_id, canonical_name, set_code, collector_number,
                                      attributes, is_reprint, is_digital, created_at, updated_at)
            VALUES (:cid, :gid, :name, :set, :num, '{}'::jsonb, false, false, now(), now())
        """), {"cid": str(catalog_item_id), "gid": str(game_id), "name": "Lightning Bolt", "set": "A25", "num": "141"})

        await repo.update_item_status(
            item_id,
            "resolved",
            catalog_item_id=catalog_item_id,
        )

        # Refresh item from DB
        updated_items = await repo.get_items(batch_id)
        assert updated_items[0].status == IngestionItemStatus.RESOLVED.value
        assert updated_items[0].catalog_item_id == catalog_item_id
        assert updated_items[0].resolved_at is not None
