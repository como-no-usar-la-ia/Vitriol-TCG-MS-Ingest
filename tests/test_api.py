"""Tests for Ingest Service HTTP API."""

import uuid

import pytest
from fastapi import status
from httpx import AsyncClient


class TestIngestAPI:
    """Tests for Ingest HTTP endpoints."""

    @pytest.mark.asyncio
    async def test_submit_ingestion(self, http_client: AsyncClient, sample_tenant: uuid.UUID):
        """Test submitting an ingestion batch."""
        response = await http_client.post(
            "/ingest",
            headers={
                "X-Tenant-ID": str(sample_tenant),
                "X-User-ID": "test-user",
                "X-Correlation-ID": "test-correlation-123",
            },
            json={
                "source": "paste",
                "items": [
                    {"raw_text": "Lightning Bolt", "quantity": 4},
                    {"raw_text": "Black Lotus", "quantity": 1},
                ],
            },
        )

        assert response.status_code == status.HTTP_202_ACCEPTED
        data = response.json()
        assert "batch_id" in data
        assert data["status"] == "pending"
        assert data["item_count"] == 2
        assert data["message"] == "Ingestion batch accepted for processing"

    @pytest.mark.asyncio
    async def test_submit_ingestion_with_idempotency(
        self, http_client: AsyncClient, sample_tenant: uuid.UUID
    ):
        """Test idempotent submission."""
        idempotency_key = "__REDACTADO_GENERIC_API_KEY__"

        # First request
        response1 = await http_client.post(
            "/ingest",
            headers={
                "X-Tenant-ID": str(sample_tenant),
                "X-User-ID": "test-user",
                "X-Correlation-ID": "test-correlation-123",
            },
            json={
                "source": "paste",
                "idempotency_key": idempotency_key,
                "items": [{"raw_text": "Lightning Bolt", "quantity": 4}],
            },
        )

        assert response1.status_code == status.HTTP_202_ACCEPTED
        batch_id_1 = response1.json()["batch_id"]

        # Second request with same idempotency key
        response2 = await http_client.post(
            "/ingest",
            headers={
                "X-Tenant-ID": str(sample_tenant),
                "X-User-ID": "test-user",
                "X-Correlation-ID": "test-correlation-456",
            },
            json={
                "source": "paste",
                "idempotency_key": idempotency_key,
                "items": [{"raw_text": "Black Lotus", "quantity": 1}],
            },
        )

        assert response2.status_code == status.HTTP_202_ACCEPTED
        batch_id_2 = response2.json()["batch_id"]

        # Should return the same batch_id
        assert batch_id_1 == batch_id_2

    @pytest.mark.asyncio
    async def test_submit_ingestion_too_many_items(
        self, http_client: AsyncClient, sample_tenant: uuid.UUID
    ):
        """Test submitting too many items (exceeds schema limit of 500)."""
        response = await http_client.post(
            "/ingest",
            headers={
                "X-Tenant-ID": str(sample_tenant),
                "X-User-ID": "test-user",
            },
            json={
                "source": "paste",
                "items": [{"raw_text": f"Card {i}", "quantity": 1} for i in range(501)],
            },
        )

        assert response.status_code == status.HTTP_422_UNPROCESSABLE_CONTENT

    @pytest.mark.asyncio
    async def test_submit_ingestion_invalid_tcg(
        self, http_client: AsyncClient, sample_tenant: uuid.UUID
    ):
        """Test submitting with invalid TCG type."""
        response = await http_client.post(
            "/ingest",
            headers={
                "X-Tenant-ID": str(sample_tenant),
                "X-User-ID": "test-user",
            },
            json={
                "source": "paste",
                "tcg": "invalid-tcg",
                "items": [{"raw_text": "Lightning Bolt", "quantity": 4}],
            },
        )

        assert response.status_code == status.HTTP_422_UNPROCESSABLE_CONTENT

    @pytest.mark.asyncio
    async def test_get_ingestion_status(
        self, http_client: AsyncClient, sample_tenant: uuid.UUID, db_session
    ):
        """Test getting ingestion batch status."""
        # First create a batch
        from ingest_service.db.repository import IngestionItemInput, IngestionRepository

        repo = IngestionRepository(db_session)
        batch_id = await repo.create_batch(
            tenant_id=sample_tenant,
            user_id="test-user",
            source="paste",
            items=[IngestionItemInput(raw_text="Lightning Bolt", quantity=4)],
            correlation_id="test-correlation",
        )
        await db_session.commit()

        # Now get status
        response = await http_client.get(
            f"/ingest/{batch_id}",
            headers={
                "X-Tenant-ID": str(sample_tenant),
                "X-User-ID": "test-user",
            },
        )

        assert response.status_code == status.HTTP_200_OK
        data = response.json()
        assert data["batch_id"] == str(batch_id)
        assert data["status"] == "pending"
        assert data["source"] == "paste"
        assert data["total_items"] == 1

    @pytest.mark.asyncio
    async def test_get_ingestion_status_not_found(
        self, http_client: AsyncClient, sample_tenant: uuid.UUID
    ):
        """Test getting non-existent batch."""
        response = await http_client.get(
            f"/ingest/{uuid.uuid4()}",
            headers={
                "X-Tenant-ID": str(sample_tenant),
                "X-User-ID": "test-user",
            },
        )

        assert response.status_code == status.HTTP_404_NOT_FOUND

    @pytest.mark.asyncio
    async def test_get_ingestion_status_unauthorized(
        self, http_client: AsyncClient, sample_tenant: uuid.UUID, db_session
    ):
        """Test getting batch with wrong user."""
        # Create a batch for user-1
        from ingest_service.db.repository import IngestionItemInput, IngestionRepository

        repo = IngestionRepository(db_session)
        batch_id = await repo.create_batch(
            tenant_id=sample_tenant,
            user_id="user-1",
            source="paste",
            items=[IngestionItemInput(raw_text="Lightning Bolt", quantity=4)],
            correlation_id="test-correlation",
        )
        await db_session.commit()

        # Try to access with user-2
        response = await http_client.get(
            f"/ingest/{batch_id}",
            headers={
                "X-Tenant-ID": str(sample_tenant),
                "X-User-ID": "user-2",
            },
        )

        assert response.status_code == status.HTTP_403_FORBIDDEN

    @pytest.mark.asyncio
    async def test_list_ingestions(
        self, http_client: AsyncClient, sample_tenant: uuid.UUID, db_session
    ):
        """Test listing ingestion batches."""
        # Create some batches
        from ingest_service.db.repository import IngestionItemInput, IngestionRepository

        repo = IngestionRepository(db_session)
        for i in range(3):
            await repo.create_batch(
                tenant_id=sample_tenant,
                user_id="test-user",
                source="paste",
                items=[IngestionItemInput(raw_text=f"Card {i}", quantity=1)],
                correlation_id=f"test-correlation-{i}",
            )
        await db_session.commit()

        # List batches
        response = await http_client.get(
            "/ingest",
            headers={
                "X-Tenant-ID": str(sample_tenant),
                "X-User-ID": "test-user",
            },
        )

        assert response.status_code == status.HTTP_200_OK
        data = response.json()
        assert len(data["items"]) == 3
        assert data["total"] == 3

    @pytest.mark.asyncio
    async def test_list_ingestions_with_pagination(
        self, http_client: AsyncClient, sample_tenant: uuid.UUID, db_session
    ):
        """Test listing with pagination."""
        # Create multiple batches
        from ingest_service.db.repository import IngestionItemInput, IngestionRepository

        repo = IngestionRepository(db_session)
        for i in range(5):
            await repo.create_batch(
                tenant_id=sample_tenant,
                user_id="test-user",
                source="paste",
                items=[IngestionItemInput(raw_text=f"Card {i}", quantity=1)],
                correlation_id=f"test-correlation-{i}",
            )
        await db_session.commit()

        # Get first page
        response = await http_client.get(
            "/ingest?page=1&limit=2",
            headers={
                "X-Tenant-ID": str(sample_tenant),
                "X-User-ID": "test-user",
            },
        )

        assert response.status_code == status.HTTP_200_OK
        data = response.json()
        assert len(data["items"]) == 2
        assert data["total"] == 5
        assert data["page"] == 1
        assert data["limit"] == 2

    @pytest.mark.asyncio
    async def test_health_check(self, http_client: AsyncClient):
        """Test health check endpoint."""
        response = await http_client.get("/health")

        assert response.status_code == status.HTTP_200_OK
        data = response.json()
        assert data["status"] == "healthy"
        assert data["service"] == "ingest-service"


class TestIngestAPIValidation:
    """Tests for request validation."""

    @pytest.mark.asyncio
    async def test_empty_items_list(
        self, http_client: AsyncClient, sample_tenant: uuid.UUID
    ):
        """Test submitting with empty items list."""
        response = await http_client.post(
            "/ingest",
            headers={
                "X-Tenant-ID": str(sample_tenant),
                "X-User-ID": "test-user",
            },
            json={
                "source": "paste",
                "items": [],
            },
        )

        assert response.status_code == status.HTTP_422_UNPROCESSABLE_CONTENT

    @pytest.mark.asyncio
    async def test_invalid_source(
        self, http_client: AsyncClient, sample_tenant: uuid.UUID
    ):
        """Test submitting with invalid source."""
        response = await http_client.post(
            "/ingest",
            headers={
                "X-Tenant-ID": str(sample_tenant),
                "X-User-ID": "test-user",
            },
            json={
                "source": "invalid_source",
                "items": [{"raw_text": "Lightning Bolt", "quantity": 4}],
            },
        )

        assert response.status_code == status.HTTP_422_UNPROCESSABLE_CONTENT

    @pytest.mark.asyncio
    async def test_quantity_too_low(
        self, http_client: AsyncClient, sample_tenant: uuid.UUID
    ):
        """Test submitting with quantity too low."""
        response = await http_client.post(
            "/ingest",
            headers={
                "X-Tenant-ID": str(sample_tenant),
                "X-User-ID": "test-user",
            },
            json={
                "source": "paste",
                "items": [{"raw_text": "Lightning Bolt", "quantity": 0}],
            },
        )

        assert response.status_code == status.HTTP_422_UNPROCESSABLE_CONTENT

    @pytest.mark.asyncio
    async def test_quantity_too_high(
        self, http_client: AsyncClient, sample_tenant: uuid.UUID
    ):
        """Test submitting with quantity too high."""
        response = await http_client.post(
            "/ingest",
            headers={
                "X-Tenant-ID": str(sample_tenant),
                "X-User-ID": "test-user",
            },
            json={
                "source": "paste",
                "items": [{"raw_text": "Lightning Bolt", "quantity": 1001}],
            },
        )

        assert response.status_code == status.HTTP_422_UNPROCESSABLE_CONTENT


class TestGetIngestionItem:
    """Tests for GET /ingest/{batch_id}/items/{item_id}."""

    @pytest.mark.asyncio
    async def test_get_ingestion_item(
        self, http_client: AsyncClient, sample_tenant: uuid.UUID, db_session
    ):
        """Test getting a specific item from a batch."""
        from ingest_service.db.repository import IngestionItemInput, IngestionRepository

        repo = IngestionRepository(db_session)
        batch_id = await repo.create_batch(
            tenant_id=sample_tenant,
            user_id="test-user",
            source="paste",
            items=[
                IngestionItemInput(raw_text="Lightning Bolt", quantity=4),
                IngestionItemInput(raw_text="Black Lotus", quantity=1),
            ],
            correlation_id="test-correlation",
        )
        await db_session.commit()

        items = await repo.get_batch_items(batch_id)
        item_id = items[0].id

        response = await http_client.get(
            f"/ingest/{batch_id}/items/{item_id}",
            headers={
                "X-Tenant-ID": str(sample_tenant),
                "X-User-ID": "test-user",
            },
        )

        assert response.status_code == status.HTTP_200_OK
        data = response.json()
        assert data["id"] == str(item_id)
        assert data["raw_text"] == "Lightning Bolt"
        assert data["quantity"] == 4
        assert data["status"] == "pending"

    @pytest.mark.asyncio
    async def test_get_ingestion_item_not_found(
        self, http_client: AsyncClient, sample_tenant: uuid.UUID, db_session
    ):
        """Test getting a non-existent item from a batch."""
        from ingest_service.db.repository import IngestionItemInput, IngestionRepository

        repo = IngestionRepository(db_session)
        batch_id = await repo.create_batch(
            tenant_id=sample_tenant,
            user_id="test-user",
            source="paste",
            items=[IngestionItemInput(raw_text="Lightning Bolt", quantity=4)],
            correlation_id="test-correlation",
        )
        await db_session.commit()

        response = await http_client.get(
            f"/ingest/{batch_id}/items/{uuid.uuid4()}",
            headers={
                "X-Tenant-ID": str(sample_tenant),
                "X-User-ID": "test-user",
            },
        )

        assert response.status_code == status.HTTP_404_NOT_FOUND

    @pytest.mark.asyncio
    async def test_get_ingestion_item_batch_not_found(
        self, http_client: AsyncClient, sample_tenant: uuid.UUID
    ):
        """Test getting an item from a non-existent batch."""
        response = await http_client.get(
            f"/ingest/{uuid.uuid4()}/items/{uuid.uuid4()}",
            headers={
                "X-Tenant-ID": str(sample_tenant),
                "X-User-ID": "test-user",
            },
        )

        assert response.status_code == status.HTTP_404_NOT_FOUND

    @pytest.mark.asyncio
    async def test_get_ingestion_item_unauthorized(
        self, http_client: AsyncClient, sample_tenant: uuid.UUID, db_session
    ):
        """Test getting an item with wrong user."""
        from ingest_service.db.repository import IngestionItemInput, IngestionRepository

        repo = IngestionRepository(db_session)
        batch_id = await repo.create_batch(
            tenant_id=sample_tenant,
            user_id="user-1",
            source="paste",
            items=[IngestionItemInput(raw_text="Lightning Bolt", quantity=4)],
            correlation_id="test-correlation",
        )
        await db_session.commit()

        items = await repo.get_batch_items(batch_id)
        item_id = items[0].id

        response = await http_client.get(
            f"/ingest/{batch_id}/items/{item_id}",
            headers={
                "X-Tenant-ID": str(sample_tenant),
                "X-User-ID": "user-2",
            },
        )

        assert response.status_code == status.HTTP_403_FORBIDDEN


class TestUpdateIngestionItem:
    """Tests for PUT /ingest/{batch_id}/items/{item_id}."""

    @pytest.mark.asyncio
    async def test_update_ingestion_item_raw_text(
        self, http_client: AsyncClient, sample_tenant: uuid.UUID, db_session
    ):
        """Test updating item raw_text."""
        from ingest_service.db.repository import IngestionItemInput, IngestionRepository

        repo = IngestionRepository(db_session)
        batch_id = await repo.create_batch(
            tenant_id=sample_tenant,
            user_id="test-user",
            source="paste",
            items=[IngestionItemInput(raw_text="Lightning Bolt", quantity=4)],
            correlation_id="test-correlation",
        )
        await db_session.commit()

        items = await repo.get_batch_items(batch_id)
        item_id = items[0].id

        response = await http_client.put(
            f"/ingest/{batch_id}/items/{item_id}",
            headers={
                "X-Tenant-ID": str(sample_tenant),
                "X-User-ID": "test-user",
            },
            json={"raw_text": "Shock"},
        )

        assert response.status_code == status.HTTP_200_OK
        data = response.json()
        assert data["raw_text"] == "Shock"
        assert data["quantity"] == 4  # Sin cambios

    @pytest.mark.asyncio
    async def test_update_ingestion_item_quantity(
        self, http_client: AsyncClient, sample_tenant: uuid.UUID, db_session
    ):
        """Test updating item quantity."""
        from ingest_service.db.repository import IngestionItemInput, IngestionRepository

        repo = IngestionRepository(db_session)
        batch_id = await repo.create_batch(
            tenant_id=sample_tenant,
            user_id="test-user",
            source="paste",
            items=[IngestionItemInput(raw_text="Lightning Bolt", quantity=4)],
            correlation_id="test-correlation",
        )
        await db_session.commit()

        items = await repo.get_batch_items(batch_id)
        item_id = items[0].id

        response = await http_client.put(
            f"/ingest/{batch_id}/items/{item_id}",
            headers={
                "X-Tenant-ID": str(sample_tenant),
                "X-User-ID": "test-user",
            },
            json={"quantity": 2},
        )

        assert response.status_code == status.HTTP_200_OK
        data = response.json()
        assert data["raw_text"] == "Lightning Bolt"  # Sin cambios
        assert data["quantity"] == 2

    @pytest.mark.asyncio
    async def test_update_ingestion_item_batch_not_pending(
        self, http_client: AsyncClient, sample_tenant: uuid.UUID, db_session
    ):
        """Test updating item when batch is not pending."""
        from ingest_service.db.models import IngestionStatus
        from ingest_service.db.repository import IngestionItemInput, IngestionRepository

        repo = IngestionRepository(db_session)
        batch_id = await repo.create_batch(
            tenant_id=sample_tenant,
            user_id="test-user",
            source="paste",
            items=[IngestionItemInput(raw_text="Lightning Bolt", quantity=4)],
            correlation_id="test-correlation",
        )

        # Cambiar estado a PROCESSING
        batch = await repo.get_batch(batch_id)
        batch.status = IngestionStatus.PROCESSING.value
        await db_session.flush()
        await db_session.commit()

        items = await repo.get_batch_items(batch_id)
        item_id = items[0].id

        response = await http_client.put(
            f"/ingest/{batch_id}/items/{item_id}",
            headers={
                "X-Tenant-ID": str(sample_tenant),
                "X-User-ID": "test-user",
            },
            json={"raw_text": "Shock"},
        )

        assert response.status_code == status.HTTP_400_BAD_REQUEST

    @pytest.mark.asyncio
    async def test_update_ingestion_item_not_found(
        self, http_client: AsyncClient, sample_tenant: uuid.UUID, db_session
    ):
        """Test updating a non-existent item."""
        from ingest_service.db.repository import IngestionItemInput, IngestionRepository

        repo = IngestionRepository(db_session)
        batch_id = await repo.create_batch(
            tenant_id=sample_tenant,
            user_id="test-user",
            source="paste",
            items=[IngestionItemInput(raw_text="Lightning Bolt", quantity=4)],
            correlation_id="test-correlation",
        )
        await db_session.commit()

        response = await http_client.put(
            f"/ingest/{batch_id}/items/{uuid.uuid4()}",
            headers={
                "X-Tenant-ID": str(sample_tenant),
                "X-User-ID": "test-user",
            },
            json={"raw_text": "Shock"},
        )

        assert response.status_code == status.HTTP_404_NOT_FOUND

    @pytest.mark.asyncio
    async def test_update_ingestion_item_unauthorized(
        self, http_client: AsyncClient, sample_tenant: uuid.UUID, db_session
    ):
        """Test updating item with wrong user."""
        from ingest_service.db.repository import IngestionItemInput, IngestionRepository

        repo = IngestionRepository(db_session)
        batch_id = await repo.create_batch(
            tenant_id=sample_tenant,
            user_id="user-1",
            source="paste",
            items=[IngestionItemInput(raw_text="Lightning Bolt", quantity=4)],
            correlation_id="test-correlation",
        )
        await db_session.commit()

        items = await repo.get_batch_items(batch_id)
        item_id = items[0].id

        response = await http_client.put(
            f"/ingest/{batch_id}/items/{item_id}",
            headers={
                "X-Tenant-ID": str(sample_tenant),
                "X-User-ID": "user-2",
            },
            json={"raw_text": "Shock"},
        )

        assert response.status_code == status.HTTP_403_FORBIDDEN


class TestDeleteIngestionItem:
    """Tests for DELETE /ingest/{batch_id}/items/{item_id}."""

    @pytest.mark.asyncio
    async def test_delete_ingestion_item(
        self, http_client: AsyncClient, sample_tenant: uuid.UUID, db_session
    ):
        """Test deleting an item from a pending batch."""
        from ingest_service.db.repository import IngestionItemInput, IngestionRepository

        repo = IngestionRepository(db_session)
        batch_id = await repo.create_batch(
            tenant_id=sample_tenant,
            user_id="test-user",
            source="paste",
            items=[
                IngestionItemInput(raw_text="Lightning Bolt", quantity=4),
                IngestionItemInput(raw_text="Black Lotus", quantity=1),
            ],
            correlation_id="test-correlation",
        )
        await db_session.commit()

        items = await repo.get_batch_items(batch_id)
        item_id = items[0].id

        response = await http_client.delete(
            f"/ingest/{batch_id}/items/{item_id}",
            headers={
                "X-Tenant-ID": str(sample_tenant),
                "X-User-ID": "test-user",
            },
        )

        assert response.status_code == status.HTTP_204_NO_CONTENT

        # Verificar que el item fue eliminado
        remaining = await repo.get_batch_items(batch_id)
        assert len(remaining) == 1
        assert remaining[0].raw_text == "Black Lotus"

    @pytest.mark.asyncio
    async def test_delete_ingestion_item_batch_not_pending(
        self, http_client: AsyncClient, sample_tenant: uuid.UUID, db_session
    ):
        """Test deleting item when batch is not pending."""
        from ingest_service.db.models import IngestionStatus
        from ingest_service.db.repository import IngestionItemInput, IngestionRepository

        repo = IngestionRepository(db_session)
        batch_id = await repo.create_batch(
            tenant_id=sample_tenant,
            user_id="test-user",
            source="paste",
            items=[IngestionItemInput(raw_text="Lightning Bolt", quantity=4)],
            correlation_id="test-correlation",
        )

        batch = await repo.get_batch(batch_id)
        batch.status = IngestionStatus.PROCESSING.value
        await db_session.flush()
        await db_session.commit()

        items = await repo.get_batch_items(batch_id)
        item_id = items[0].id

        response = await http_client.delete(
            f"/ingest/{batch_id}/items/{item_id}",
            headers={
                "X-Tenant-ID": str(sample_tenant),
                "X-User-ID": "test-user",
            },
        )

        assert response.status_code == status.HTTP_400_BAD_REQUEST

    @pytest.mark.asyncio
    async def test_delete_ingestion_item_batch_not_found(
        self, http_client: AsyncClient, sample_tenant: uuid.UUID
    ):
        """Test deleting item from non-existent batch."""
        response = await http_client.delete(
            f"/ingest/{uuid.uuid4()}/items/{uuid.uuid4()}",
            headers={
                "X-Tenant-ID": str(sample_tenant),
                "X-User-ID": "test-user",
            },
        )

        assert response.status_code == status.HTTP_404_NOT_FOUND

    @pytest.mark.asyncio
    async def test_delete_ingestion_item_unauthorized(
        self, http_client: AsyncClient, sample_tenant: uuid.UUID, db_session
    ):
        """Test deleting item with wrong user."""
        from ingest_service.db.repository import IngestionItemInput, IngestionRepository

        repo = IngestionRepository(db_session)
        batch_id = await repo.create_batch(
            tenant_id=sample_tenant,
            user_id="user-1",
            source="paste",
            items=[IngestionItemInput(raw_text="Lightning Bolt", quantity=4)],
            correlation_id="test-correlation",
        )
        await db_session.commit()

        items = await repo.get_batch_items(batch_id)
        item_id = items[0].id

        response = await http_client.delete(
            f"/ingest/{batch_id}/items/{item_id}",
            headers={
                "X-Tenant-ID": str(sample_tenant),
                "X-User-ID": "user-2",
            },
        )

        assert response.status_code == status.HTTP_403_FORBIDDEN


class TestHeaderValidation:
    """Tests for header and validation edge cases."""

    @pytest.mark.asyncio
    async def test_missing_tenant_id(self, http_client: AsyncClient):
        """POST sin X-Tenant-ID header → 422."""
        response = await http_client.post(
            "/ingest",
            headers={"X-User-ID": "test-user"},
            json={
                "source": "paste",
                "items": [{"raw_text": "Lightning Bolt", "quantity": 4}],
            },
        )

        assert response.status_code == status.HTTP_422_UNPROCESSABLE_CONTENT

    @pytest.mark.asyncio
    async def test_missing_user_id(
        self, http_client: AsyncClient, sample_tenant: uuid.UUID
    ):
        """POST sin X-User-ID header → 401."""
        response = await http_client.post(
            "/ingest",
            headers={"X-Tenant-ID": str(sample_tenant)},
            json={
                "source": "paste",
                "items": [{"raw_text": "Lightning Bolt", "quantity": 4}],
            },
        )

        assert response.status_code == status.HTTP_401_UNAUTHORIZED

    @pytest.mark.asyncio
    async def test_invalid_tenant_id(self, http_client: AsyncClient):
        """POST con X-Tenant-ID no-UUID → 400."""
        response = await http_client.post(
            "/ingest",
            headers={
                "X-Tenant-ID": "not-a-uuid",
                "X-User-ID": "test-user",
            },
            json={
                "source": "paste",
                "items": [{"raw_text": "Lightning Bolt", "quantity": 4}],
            },
        )

        assert response.status_code == status.HTTP_400_BAD_REQUEST

    @pytest.mark.asyncio
    async def test_invalid_condition(
        self, http_client: AsyncClient, sample_tenant: uuid.UUID
    ):
        """POST con condition inválida → 422."""
        response = await http_client.post(
            "/ingest",
            headers={
                "X-Tenant-ID": str(sample_tenant),
                "X-User-ID": "test-user",
            },
            json={
                "source": "paste",
                "items": [
                    {"raw_text": "Lightning Bolt", "quantity": 4, "condition": "invalid"}
                ],
            },
        )

        assert response.status_code == status.HTTP_422_UNPROCESSABLE_CONTENT

    @pytest.mark.asyncio
    async def test_settings_max_items_per_batch(
        self, http_client: AsyncClient, sample_tenant: uuid.UUID
    ):
        """POST con 101 items (pasa schema max 500, falla settings max 100) → 400."""
        response = await http_client.post(
            "/ingest",
            headers={
                "X-Tenant-ID": str(sample_tenant),
                "X-User-ID": "test-user",
            },
            json={
                "source": "paste",
                "items": [{"raw_text": f"Card {i}", "quantity": 1} for i in range(101)],
            },
        )

        assert response.status_code == status.HTTP_400_BAD_REQUEST

    @pytest.mark.asyncio
    async def test_list_ingestions_limit_capped(
        self, http_client: AsyncClient, sample_tenant: uuid.UUID
    ):
        """GET /ingest con limit > api_max_page_size → se capea silenciosamente."""
        response = await http_client.get(
            "/ingest?limit=101",
            headers={
                "X-Tenant-ID": str(sample_tenant),
                "X-User-ID": "test-user",
            },
        )

        assert response.status_code == status.HTTP_200_OK

    @pytest.mark.asyncio
    async def test_update_ingestion_item_batch_not_found(
        self, http_client: AsyncClient, sample_tenant: uuid.UUID
    ):
        """PUT con batch inexistente → 404."""
        response = await http_client.put(
            f"/ingest/{uuid.uuid4()}/items/{uuid.uuid4()}",
            headers={
                "X-Tenant-ID": str(sample_tenant),
                "X-User-ID": "test-user",
            },
            json={"raw_text": "Shock"},
        )

        assert response.status_code == status.HTTP_404_NOT_FOUND
