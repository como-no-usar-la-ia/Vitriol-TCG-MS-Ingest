"""Database connection and session management for Ingest Service."""

import asyncio
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager

from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)

from ingest_service.config import get_settings


def create_engine() -> AsyncEngine:
    """Create async SQLAlchemy engine."""
    settings = get_settings()
    engine = create_async_engine(
        settings.database_url,
        echo=settings.log_level == "DEBUG",
        pool_pre_ping=True,
        pool_size=settings.db_pool_size,
        max_overflow=settings.db_max_overflow,
        # Explicitly use asyncpg pool to avoid psycopg2 conflict
        connect_args={
            "server_settings": {"jit": "off"},
            "prepared_statement_cache_size": 0,
        },
    )
    return engine


_engine: AsyncEngine | None = None
_session_factory: async_sessionmaker[AsyncSession] | None = None


def get_engine() -> AsyncEngine:
    """Get or create the database engine."""
    global _engine
    if _engine is None:
        _engine = create_engine()
    return _engine


def get_session_factory() -> async_sessionmaker[AsyncSession]:
    """Get or create the session factory."""
    global _session_factory
    if _session_factory is None:
        _session_factory = async_sessionmaker(
            bind=get_engine(),
            class_=AsyncSession,
            expire_on_commit=False,
        )
    return _session_factory


async def get_session() -> AsyncGenerator[AsyncSession, None]:
    """Get a database session for dependency injection."""
    async with get_session_factory()() as session:
        try:
            yield session
        except Exception:
            await session.rollback()
            raise


@asynccontextmanager
async def get_db_context() -> AsyncGenerator[AsyncSession, None]:
    """Get a database session for use in scripts/background tasks."""
    session_factory = get_session_factory()
    async with session_factory() as session:
        try:
            yield session
        except Exception:
            await session.rollback()
            raise


async def close_db() -> None:
    """Close database connections."""
    global _engine, _session_factory
    if _engine is not None:
        await _engine.dispose()
        _engine = None
        _session_factory = None


# noqa: ASYNC109 — timeout/interval son parámetros del loop de retry, no de una única await
async def wait_for_db(timeout: float | None = None, interval: float | None = None) -> None:  # noqa: ASYNC109
    """Wait for database to be ready.

    Args:
        timeout: Maximum wait time in seconds (defaults to DB_WAIT_TIMEOUT from config)
        interval: Retry interval in seconds (defaults to DB_WAIT_INTERVAL from config)
    """
    from sqlalchemy import text

    settings = get_settings()
    if timeout is None:
        timeout = settings.db_wait_timeout
    if interval is None:
        interval = settings.db_wait_interval

    engine = get_engine()
    start_time = asyncio.get_event_loop().time()

    while True:
        try:
            async with engine.connect() as conn:
                await conn.execute(text("SELECT 1"))
            return
        except Exception:
            elapsed = asyncio.get_event_loop().time() - start_time
            if elapsed >= timeout:
                raise
            await asyncio.sleep(interval)
