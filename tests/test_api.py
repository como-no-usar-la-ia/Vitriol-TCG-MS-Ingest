"""Tests for Ingest Service HTTP API."""

import uuid
import pytest
from httpx import ASGITransport, AsyncClient
from fastapi import status

from ingest_service.api.schemas import IngestionSource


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
        from ingest_service.db.repository import IngestionRepository, IngestionItemInput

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
        from ingest_service.db.repository import IngestionRepository, IngestionItemInput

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
        from ingest_service.db.repository import IngestionRepository, IngestionItemInput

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
        from ingest_service.db.repository import IngestionRepository, IngestionItemInput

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
