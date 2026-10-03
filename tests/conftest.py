"""Pytest configuration and fixtures for Ingest Service tests."""

import asyncio
import os
import uuid
from collections.abc import AsyncGenerator, Generator
from datetime import UTC, datetime
from typing import Any
from unittest.mock import patch

import pytest
import pytest_asyncio
from httpx import ASGITransport, AsyncClient
from mtcg_common.db.models import Base
from nats.aio.client import Client as NATSClient
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.pool import NullPool

from ingest_service.config import Settings
from ingest_service.db.models import Ingestion, IngestionItem
from ingest_service.main import app

# Test database URL
TEST_DATABASE_URL = os.environ.get(
    "TEST_DATABASE_URL",
    "postgresql+asyncpg://__REDACTADO_URL_CON_CREDENCIAL_DE_MICROSERVICES_SEAR__@localhost:5432/mtcg_test"
)
TEST_NATS_URL = os.environ.get("TEST_NATS_URL", "__REDACTADO_NATS_USER_PASS__//localhost:4223")


@pytest.fixture(scope="session")
def event_loop() -> Generator[asyncio.AbstractEventLoop, None, None]:
    """Create event loop for async tests."""
    loop = asyncio.new_event_loop()
    yield loop
    loop.close()


@pytest.fixture(scope="session")
def test_settings() -> Settings:
    """Get test settings."""
    return Settings(
        database_url=TEST_DATABASE_URL,
        nats_url=TEST_NATS_URL,
        nats_client_id="test-ingest-service",
        api_host="127.0.0.1",
        api_port=8003,
        log_level="WARNING",  # Reduce noise in tests
        max_items_per_batch=100,  # Lower for tests
        outbox_relay_interval_seconds=0.1,  # Más rápido para tests
        outbox_relay_batch_size=10,
        consumer_fetch_size=5,
        consumer_timeout_ms=100,
    )


@pytest_asyncio.fixture(scope="session")
async def test_engine(test_settings: Settings):
    """Create test database engine."""
    engine = create_async_engine(
        test_settings.database_url,
        echo=False,
        poolclass=NullPool,
    )

    # Schema is managed by Alembic migrations, not by tests
    # The test database (mtcg_test) should be synchronized via: make alembic-upgrade-test

    yield engine

    # Don't drop tables - schema is managed by SQL migrations
    # Just dispose the engine connection pool
    await engine.dispose()


@pytest_asyncio.fixture(scope="session", autouse=True)
async def setup_schema(test_settings: Settings):
    """Crea el schema una vez por sesión si falta.

    El job test de CI crea mtcg_test vacía (sin migraciones Alembic); los
    ambientes con migraciones aplicadas son no-op (checkfirst). Mismo patrón
    que auth/search/social."""
    engine = create_async_engine(
        test_settings.database_url,
        echo=False,
        poolclass=NullPool,
    )
    async with engine.begin() as conn:
        await conn.execute(text('CREATE EXTENSION IF NOT EXISTS "uuid-ossp"'))
        await conn.run_sync(Base.metadata.create_all)
    yield
    await engine.dispose()


@pytest_asyncio.fixture()
async def db_session(test_engine) -> AsyncGenerator[AsyncSession, None]:
    """Create database session for tests."""
    async_session = async_sessionmaker(
        test_engine,
        class_=AsyncSession,
        expire_on_commit=False,
    )

    async with async_session() as session:
        yield session
        # Clean up all data after each test
        await session.rollback()
        from ingest_service.db.models import OutboxEvent, ProcessedEvent

        await session.execute(IngestionItem.__table__.delete())
        await session.execute(Ingestion.__table__.delete())
        await session.execute(OutboxEvent.__table__.delete())
        await session.execute(ProcessedEvent.__table__.delete())
        await session.commit()


@pytest_asyncio.fixture()
async def sample_tenant(db_session: AsyncSession) -> uuid.UUID:
    """Create a sample tenant for tests.

    Returns the tenant UUID.
    """
    tenant_id = uuid.uuid4()
    # settings/created_at/updated_at son NOT NULL sin server_default en el modelo:
    # el INSERT raw debe proveerlos para las DB creadas con create_all (CI)
    await db_session.execute(text("""
        INSERT INTO tenant (id, code, name, is_active, settings, created_at, updated_at)
        VALUES (:tid, :code, :name, true, '{}', now(), now())
        ON CONFLICT (id) DO NOTHING
    """), {"tid": str(tenant_id), "code": f"test-{tenant_id.hex[:8]}", "name": "Test Tenant"})

    return tenant_id


@pytest_asyncio.fixture()
async def http_client(db_session: AsyncSession) -> AsyncGenerator[AsyncClient, None]:
    """Create HTTP test client with DB session override."""
    from ingest_service.api.dependencies import get_db_session

    # Override the DB session dependency for tests
    async def override_get_db_session():
        yield db_session

    app.dependency_overrides[get_db_session] = override_get_db_session

    try:
        transport = ASGITransport(app=app)
        async with AsyncClient(
            transport=transport,
            base_url="http://test",
        ) as client:
            yield client
    finally:
        # Clean up override
        app.dependency_overrides.clear()


@pytest.fixture
def sample_ingest_submit_command(sample_tenant: uuid.UUID) -> dict[str, Any]:
    """Sample ingest submit command data.

    Args:
        sample_tenant: The test tenant ID from the fixture

    Returns:
        Dictionary with command data
    """
    return {
        "event_id": str(uuid.uuid4()),
        "event_type": "cmd.ingest.submit.v1",
        "schema_version": 1,
        "occurred_at": datetime.now(UTC).isoformat(),
        "producer": "bff-service",
        "tenant_id": str(sample_tenant),
        "user_id": "test-user",
        "correlation_id": str(uuid.uuid4()),
        "idempotency_key": str(uuid.uuid4()),
        "payload": {
            "batch_id": str(uuid.uuid4()),
            "source": "paste",
            "tcg": "mtg",
            "items": [
                {
                    "raw_text": "Lightning Bolt",
                    "quantity": 4,
                    "metadata": None,
                },
                {
                    "raw_text": "Black Lotus",
                    "quantity": 1,
                    "metadata": None,
                },
            ],
        },
    }




# Patch settings globalmente
@pytest.fixture(autouse=True)
def patch_settings(test_settings: Settings):
    """Patch settings para todos los tests con Settings real (no Mock)."""
    with patch("ingest_service.config.get_settings", return_value=test_settings), \
         patch("ingest_service.api.routes.get_settings", return_value=test_settings), \
         patch("ingest_service.nats.handlers.get_settings", return_value=test_settings):
        yield


# ================================================================================
# Integration Test Fixtures
# ================================================================================

@pytest.fixture
def integration_tenant_id(integration_tenant: uuid.UUID) -> str:
    """Return the fixed integration test tenant ID."""
    return str(integration_tenant)


@pytest.fixture
def integration_user_id() -> str:
    """Generate a unique integration test user ID."""
    return f"integration-user-{uuid.uuid4()}"


@pytest.fixture
def integration_batch_id() -> uuid.UUID:
    """Generate a unique integration test batch ID."""
    return uuid.uuid4()


@pytest_asyncio.fixture(scope="function")
async def cleanup_integration_tenant(test_engine):
    """Limpiar tenant de integración antes de cada test de integración."""
    from sqlalchemy import text

    async_session_maker = async_sessionmaker(
        test_engine,
        class_=AsyncSession,
        expire_on_commit=False,
    )

    # Limpiar residuo de test anterior
    async with async_session_maker() as session:
        await session.execute(text("DELETE FROM tenant WHERE code = 'ingest-integration-test'"))
        await session.commit()


@pytest_asyncio.fixture(scope="session")
async def verify_nats():
    """Verify NATS is running before starting integration tests."""
    try:
        nc = NATSClient()
        await nc.connect(servers=[TEST_NATS_URL], connect_timeout=2)
        await nc.close()
    except Exception as e:
        pytest.skip(f"NATS not available: {e}")


@pytest_asyncio.fixture(scope="session")
async def nats_streams(verify_nats):
    """Ensure NATS streams are created."""
    nc = NATSClient()
    await nc.connect(servers=[TEST_NATS_URL])
    js = nc.jetstream()

    # Create S_EVT stream if not exists
    try:
        await js.add_stream(name="S_EVT", subjects=["evt.>"], retention="limits")
    except Exception:  # noqa: S110
        pass

    # Create S_CMD stream if not exists
    try:
        await js.add_stream(name="S_CMD", subjects=["cmd.>"], retention="work")
    except Exception:  # noqa: S110
        pass

    # Create S_DLQ stream if not exists
    try:
        await js.add_stream(name="S_DLQ", subjects=["dlq.>"], retention="limits")
    except Exception:  # noqa: S110
        pass

    await nc.close()


@pytest_asyncio.fixture(scope="function")
async def nats_client(nats_streams):
    """Create NATS client for each test."""
    nc = NATSClient()
    await nc.connect(servers=[TEST_NATS_URL])
    yield nc
    await nc.close()


@pytest_asyncio.fixture(scope="function")
async def nats_js(nats_client):
    """Get JetStream context."""
    yield nats_client.jetstream()


@pytest_asyncio.fixture(scope="function")
async def integration_tenant(cleanup_integration_tenant, test_engine):
    """Create integration test tenant for each test."""
    tenant_id = uuid.UUID("01234567-89ab-cdef-0123-456789abcdef")

    async_session = async_sessionmaker(
        test_engine,
        class_=AsyncSession,
        expire_on_commit=False,
    )

    async with async_session() as session:
        await session.execute(text("""
            INSERT INTO tenant (id, code, name, is_active, settings, created_at, updated_at)
            VALUES (:tid, :code, :name, true, '{}', now(), now())
            ON CONFLICT (id) DO NOTHING
        """), {"tid": str(tenant_id), "code": "ingest-integration-test", "name": "Ingest Integration Test Tenant"})
        await session.commit()

    yield tenant_id


@pytest_asyncio.fixture(scope="function")
async def integration_db_session(test_engine):
    """Create database session for integration tests."""

    async_session = async_sessionmaker(
        test_engine,
        class_=AsyncSession,
        expire_on_commit=False,
    )

    async with async_session() as session:
        yield session

        # Clean up all data after each test (including tenant)
        from ingest_service.db.models import OutboxEvent, ProcessedEvent

        await session.execute(IngestionItem.__table__.delete())
        await session.execute(Ingestion.__table__.delete())
        await session.execute(OutboxEvent.__table__.delete())
        await session.execute(ProcessedEvent.__table__.delete())
        await session.execute(text("DELETE FROM tenant WHERE code = 'ingest-integration-test'"))
        await session.commit()


@pytest_asyncio.fixture(scope="function")
async def clean_streams(nats_js, integration_tenant_id):
    """Clean up test data after each test."""
    from mtcg_common_tests import purge_stream

    yield

    # Purge test messages from streams
    try:
        await purge_stream(nats_js, "S_EVT")
        await purge_stream(nats_js, "S_CMD")
        await purge_stream(nats_js, "S_DLQ")
    except Exception:  # noqa: S110
        pass
