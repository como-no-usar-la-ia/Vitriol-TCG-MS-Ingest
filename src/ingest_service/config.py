"""Configuration for Ingest Service using pydantic-settings."""

import os
from functools import lru_cache
from typing import Literal

from pydantic import Field
from pydantic_settings import SettingsConfigDict

from mtcg_common.config import BaseServiceSettings


class Settings(BaseServiceSettings):
    """Ingest Service settings.

    Extends BaseServiceSettings with Ingest-specific configuration.
    """

    model_config = SettingsConfigDict(
        env_prefix="",
        env_file=".env",
        env_file_encoding="utf-8",
        case_sensitive=False,
        extra="ignore",
    )

    # Database - reads from DATABASE_URL env var
    database_url: str = Field(
        default_factory=lambda: os.environ.get(
            "DATABASE_URL",
            "postgresql+asyncpg://__REDACTADO_URL_CON_CREDENCIAL_DE_MICROSERVICES_SEAR__@localhost:5432/mtcg"
        ),
        description="PostgreSQL connection URL with async driver",
    )

    # NATS JetStream Settings - reads from INGEST_NATS_* env vars
    nats_max_deliver: int = Field(
        default_factory=lambda: int(os.environ.get("INGEST_NATS_MAX_DELIVER", "10")),
        description="Maximum delivery attempts for messages",
    )
    nats_backoff_period: float = Field(
        default_factory=lambda: float(os.environ.get("INGEST_NATS_BACKOFF_PERIOD", "1.0")),
        description="Backoff period in seconds for retries",
    )

    # Outbox Relay - reads from INGEST_OUTBOX_RELAY_* env vars
    outbox_relay_interval_seconds: float = Field(
        default_factory=lambda: float(os.environ.get("INGEST_OUTBOX_RELAY_INTERVAL_SECONDS", "5.0")),
        description="Interval between outbox relay polls",
    )
    outbox_relay_batch_size: int = Field(
        default_factory=lambda: int(os.environ.get("INGEST_OUTBOX_RELAY_BATCH_SIZE", "50")),
        description="Maximum events to publish per batch",
    )
    outbox_relay_max_retries: int = Field(
        default_factory=lambda: int(os.environ.get("INGEST_OUTBOX_RELAY_MAX_RETRIES", "3")),
        description="Maximum retry attempts for failed publishing",
    )
    outbox_max_retry_count: int = Field(
        default_factory=lambda: int(os.environ.get("INGEST_OUTBOX_MAX_RETRY_COUNT", "5")),
        description="Maximum retry count before moving message to poison table",
    )

    # Consumer - reads from INGEST_CONSUMER_* env vars
    consumer_fetch_size: int = Field(
        default_factory=lambda: int(os.environ.get("INGEST_CONSUMER_FETCH_SIZE", "10")),
        description="Number of messages to fetch per batch",
    )
    consumer_timeout_ms: int = Field(
        default_factory=lambda: int(os.environ.get("INGEST_CONSUMER_TIMEOUT_MS", "5000")),
        description="Timeout for consumer fetch in milliseconds",
    )

    # DLQ Consumer - reads from INGEST_DLQ_* env vars
    dlq_consumer_fetch_size: int = Field(
        default_factory=lambda: int(os.environ.get("INGEST_DLQ_CONSUMER_FETCH_SIZE", "10")),
        description="Number of DLQ messages to fetch per batch",
    )
    dlq_monitor_interval_seconds: float = Field(
        default_factory=lambda: float(os.environ.get("INGEST_DLQ_MONITOR_INTERVAL_SECONDS", "60.0")),
        description="Interval between DLQ monitoring checks",
    )
    dlq_poison_message_limit: int = Field(
        default_factory=lambda: int(os.environ.get("INGEST_DLQ_POISON_MESSAGE_LIMIT", "100")),
        description="Maximum poison messages to move at once",
    )

    # Ingestion limits - reads from INGEST_* env vars
    max_items_per_batch: int = Field(
        default_factory=lambda: int(os.environ.get("INGEST_MAX_ITEMS_PER_BATCH", "500")),
        description="Maximum items per ingestion batch",
    )
    max_file_size_mb: int = Field(
        default_factory=lambda: int(os.environ.get("INGEST_MAX_FILE_SIZE_MB", "10")),
        description="Maximum file size for uploads in MB",
    )
    allowed_image_types: list[str] = Field(
        default_factory=lambda: os.environ.get(
            "INGEST_ALLOWED_IMAGE_TYPES",
            "image/jpeg,image/png,image/webp"
        ).split(","),
        description="Allowed image types for scan uploads (comma-separated)",
    )

    # API override - reads from API_PORT and API_WORKERS env vars
    api_port: int = Field(
        default_factory=lambda: int(os.environ.get("INGEST_API_PORT", os.environ.get("API_PORT", "8003"))),
        description="Ingest service API port",
    )
    api_workers: int = Field(
        default_factory=lambda: int(os.environ.get("INGEST_API_WORKERS", "1")),
        description="Number of API workers",
    )

    # Logging - reads from INGEST_LOG_FORMAT and ENVIRONMENT env vars
    log_format: Literal["json", "text"] = Field(
        default_factory=lambda: os.environ.get("INGEST_LOG_FORMAT", "json"),  # type: ignore
        description="Log format (json or text)",
    )
    environment: str = Field(
        default_factory=lambda: os.environ.get("ENVIRONMENT", "development"),
        description="Environment (development, staging, production)",
    )

    # Multi-tenancy - reads from INGEST_DEFAULT_TENANT_ID env var
    default_tenant_id: str = Field(
        default_factory=lambda: os.environ.get("INGEST_DEFAULT_TENANT_ID", "default"),
        description="Default tenant ID",
    )

    # API limits - reads from INGEST_API_* env vars
    api_max_page_size: int = Field(
        default_factory=lambda: int(os.environ.get("INGEST_API_MAX_PAGE_SIZE", "100")),
        description="Maximum items per page for list endpoints",
    )

    def get_nats_client_id(self) -> str:
        """Get NATS client ID, generating if not set."""
        return super().get_nats_client_id(service_name="ingest")


@lru_cache
def get_settings() -> Settings:
    """Get cached settings instance."""
    return Settings()
