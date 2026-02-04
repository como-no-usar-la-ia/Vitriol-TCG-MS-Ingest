"""Pytest configuration and fixtures for Ingest Service tests."""

import asyncio
import uuid
from collections.abc import AsyncGenerator, Generator
from datetime import UTC, datetime
from typing import Any
from unittest.mock import AsyncMock, Mock, patch

import pytest
import pytest_asyncio
from httpx import AsyncClient, ASGITransport
from sqlalchemy.pool import NullPool
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy import text

from ingest_service.config import Settings, get_settings
from ingest_service.main import app
from ingest_service.db.models import Base, Ingestion, IngestionItem


# Test database URL
TEST_DATABASE_URL = "postgresql+asyncpg://__REDACTADO_URL_CON_CREDENCIAL_DE_MICROSERVICES_SEAR__@localhost:5432/mtcg_test"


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
        nats_url="__REDACTADO_NATS_USER_PASS__//localhost:4222",
        nats_client_id="test-ingest-service",
        api_host="127.0.0.1",
        api_port=8003,
        log_level="WARNING",  # Reduce noise in tests
        max_items_per_batch=100,  # Lower for tests
    )


@pytest_asyncio.fixture(scope="session")
async def test_engine(test_settings: Settings):
    """Create test database engine."""
    engine = create_async_engine(
        test_settings.database_url,
        echo=False,
        poolclass=NullPool,
    )

    # Create tables
    async with engine.begin() as conn:
        # Enable uuid-ossp extension for uuid_generate_v4()
        await conn.execute(text("CREATE EXTENSION IF NOT EXISTS \"uuid-ossp\""))

        # Create tenant table (needed by ingestion)
        await conn.execute(text("""
            CREATE TABLE IF NOT EXISTS tenant (
                id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
                code VARCHAR(50) NOT NULL UNIQUE,
                name VARCHAR(200) NOT NULL,
                is_active BOOLEAN DEFAULT true,
                settings JSONB DEFAULT '{}',
                created_at TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
                updated_at TIMESTAMP WITH TIME ZONE DEFAULT NOW()
            )
        """))

        # Create game table (optional reference)
        await conn.execute(text("""
            CREATE TABLE IF NOT EXISTS game (
                id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
                code VARCHAR(50) NOT NULL UNIQUE,
                name VARCHAR(255) NOT NULL,
                is_active BOOLEAN DEFAULT true,
                created_at TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
                updated_at TIMESTAMP WITH TIME ZONE DEFAULT NOW()
            )
        """))

        await conn.run_sync(Base.metadata.create_all)

    yield engine

    # Drop tables
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.drop_all)
        await conn.execute(text("DROP TABLE IF EXISTS game CASCADE"))
        await conn.execute(text("DROP TABLE IF EXISTS tenant CASCADE"))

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
        await session.execute(text("DELETE FROM tenant"))
        await session.execute(OutboxEvent.__table__.delete())
        await session.execute(ProcessedEvent.__table__.delete())
        await session.commit()


@pytest_asyncio.fixture()
async def sample_tenant(db_session: AsyncSession) -> uuid.UUID:
    """Create a sample tenant for tests.

    Returns the tenant UUID.
    """
    tenant_id = uuid.uuid4()
    await db_session.execute(text("""
        INSERT INTO tenant (id, code, name)
        VALUES (:tid, :code, :name)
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
def mock_nats() -> Mock:
    """Create mock NATS client."""
    mock = Mock()
    mock.js = Mock()
    mock.jetstream = Mock(return_value=mock.js)
    mock.is_connected = True
    return mock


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


@pytest.fixture
def mock_settings(test_settings: Settings) -> Mock:
    """Mock settings for tests."""
    mock = Mock(spec=Settings)
    mock.database_url = test_settings.database_url
    mock.nats_url = test_settings.nats_url
    mock.nats_client_id = test_settings.nats_client_id
    mock.api_host = test_settings.api_host
    mock.api_port = test_settings.api_port
    mock.log_level = test_settings.log_level
    mock.outbox_relay_interval_seconds = 0.1  # Faster for tests
    mock.outbox_relay_batch_size = 10
    mock.consumer_fetch_size = 5
    mock.consumer_timeout_ms = 100
    mock.max_items_per_batch = 100
    mock.default_tenant_id = test_settings.default_tenant_id
    return mock


# Patch settings globally
@pytest.fixture(autouse=True)
def patch_settings(mock_settings: Mock):
    """Patch settings for all tests."""
    with patch("ingest_service.config.get_settings", return_value=mock_settings), \
         patch("ingest_service.api.routes.get_settings", return_value=mock_settings), \
         patch("ingest_service.nats.handlers.get_settings", return_value=mock_settings):
        yield
