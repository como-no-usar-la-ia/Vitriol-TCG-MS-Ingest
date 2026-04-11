"""FastAPI dependencies for Ingest Service."""

import uuid
from typing import Annotated

from fastapi import Depends, Header, HTTPException, status
from sqlalchemy.ext.asyncio import AsyncSession

from ingest_service.config import get_settings
from ingest_service.database import get_session

settings = get_settings()


async def validate_internal_token(
    x_internal_token: Annotated[
        str | None, Header(alias="X-Internal-Token", description="Internal API token")
    ] = None,
) -> None:
    """Validar que el request provenga del BFF (internal token)."""
    if not settings.internal_api_secret:
        return  # Dev mode: sin validación
    if x_internal_token != settings.internal_api_secret:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Invalid internal token",
        )


async def get_db_session() -> AsyncSession:
    """Get database session for dependency injection.

    Returns:
        Database session
    """
    async for session in get_session():
        yield session


async def get_tenant_id(
    x_tenant_id: Annotated[
        str | None, Header(alias="X-Tenant-ID", description="Tenant ID")
    ] = None,
    _internal: None = Depends(validate_internal_token),
) -> uuid.UUID:
    """Get and validate tenant ID from headers.

    Args:
        x_tenant_id: Tenant ID from header

    Returns:
        Tenant UUID

    Raises:
        HTTPException: If tenant ID is missing or invalid
    """
    if x_tenant_id is None:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            detail="Missing X-Tenant-ID header",
        )

    try:
        return uuid.UUID(x_tenant_id)
    except ValueError:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=f"Invalid tenant ID: {x_tenant_id}",
        )


async def get_user_id(
    x_user_id: Annotated[
        str | None, Header(alias="X-User-ID", description="User ID")
    ] = None,
) -> str:
    """Get and validate user ID from headers.

    Args:
        x_user_id: User ID from header

    Returns:
        User ID string

    Raises:
        HTTPException: If user ID is missing
    """
    if x_user_id is None:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Missing user identification",
        )

    return x_user_id


async def get_correlation_id(
    x_correlation_id: Annotated[
        str | None, Header(alias="X-Correlation-ID", description="Correlation ID")
    ] = None,
) -> str:
    """Get or generate correlation ID from headers.

    Args:
        x_correlation_id: Correlation ID from header

    Returns:
        Correlation ID string
    """
    return x_correlation_id or uuid.uuid4().hex


async def get_idempotency_key(
    x_idempotency_key: Annotated[
        str | None, Header(alias="X-Idempotency-Key", description="Idempotency Key")
    ] = None,
) -> str | None:
    """Get idempotency key from headers.

    Args:
        x_idempotency_key: Idempotency key from header

    Returns:
        Idempotency key string or None
    """
    return x_idempotency_key


# Type aliases for dependency injection
DBSession = Annotated[AsyncSession, Depends(get_db_session)]
TenantId = Annotated[uuid.UUID, Depends(get_tenant_id)]
UserId = Annotated[str, Depends(get_user_id)]
CorrelationId = Annotated[str, Depends(get_correlation_id)]
IdempotencyKey = Annotated[str | None, Depends(get_idempotency_key)]
