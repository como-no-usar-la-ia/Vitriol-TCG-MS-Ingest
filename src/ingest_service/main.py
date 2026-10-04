"""CLI entry point for Ingest Service."""

import asyncio
import signal
import sys
from contextlib import asynccontextmanager
from datetime import datetime, timezone

import click
import uvicorn
from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware

from ingest_service.api.routes import router, health_router
from ingest_service.config import get_settings
from ingest_service.database import close_db, wait_for_db
from ingest_service.nats import NatsServiceManager
from ingest_service.nats.consumer import IngestCommandConsumer
from ingest_service.nats.publisher import IngestOutboxRelay
from mtcg_common.logging import configure_logging, get_logger
from mtcg_common.metrics import (
    PrometheusASGIMiddleware,
    init_metrics,
    metrics_endpoint,
)
from mtcg_common.security.url_redaction import redact_url

settings = get_settings()

# Configure structured logging
configure_logging(
    service_name="ingest-service",
    environment=settings.environment if hasattr(settings, "environment") else "development",
    log_level=settings.log_level,
    json_format=True,
)

logger = get_logger(__name__)


# Lifespan management
@asynccontextmanager
async def lifespan(app: FastAPI):
    """Manage application lifespan."""
    # Startup
    logger.info("Starting Ingest Service...")
    await wait_for_db()
    logger.info("Database ready")

    # Initialize metrics
    init_metrics(
        service_name="ingest-service",
        service_version="0.1.0",
        environment=settings.environment if hasattr(settings, "environment") else "development",
    )

    yield

    # Shutdown
    logger.info("Shutting down Ingest Service...")
    await close_db()
    logger.info("Database connections closed")


# FastAPI app
app = FastAPI(
    title="Ingest Service",
    description="Card ingestion processing service for Multi-TCG",
    version="0.1.0",
    lifespan=lifespan,
)

# Prometheus metrics middleware (must be first)
app.add_middleware(PrometheusASGIMiddleware, app_name="ingest-service")

# CORS middleware
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# Include routes
app.include_router(router)
app.include_router(health_router)


@app.get("/health")
async def health_check():
    """Health check endpoint with detailed status."""
    return {
        "status": "healthy",
        "service": "ingest-service",
        "version": "0.1.0",
        "timestamp": datetime.now(timezone.utc).isoformat(),
    }


@app.get("/metrics")
async def metrics():
    """Metrics endpoint for observability."""
    return await metrics_endpoint()


# CLI
@click.group()
@click.version_option(version="0.1.0")
def cli() -> None:
    """Ingest Service CLI."""
    pass


@cli.command()
@click.option("--host", default="0.0.0.0", help="Host to bind to")
@click.option("--port", default=8003, help="Port to bind to")
def serve(host: str, port: int) -> None:
    """Start the HTTP API server."""

    def signal_handler(sig, frame):
        logger.info("Received shutdown signal")
        sys.exit(0)

    signal.signal(signal.SIGINT, signal_handler)
    signal.signal(signal.SIGTERM, signal_handler)

    logger.info(
        "Starting Ingest Service HTTP server",
        host=host or settings.api_host,
        port=port or settings.api_port,
    )

    uvicorn.run(
        "ingest_service.main:app",
        host=host or settings.api_host,
        port=port or settings.api_port,
        workers=settings.api_workers,
        log_level=settings.log_level.lower(),
    )


@cli.command()
@click.option("--max-reconnect", default=None, type=int, help="Max reconnection attempts")
def consumer(max_reconnect: int | None) -> None:
    """Start NATS consumer for ingest commands."""

    async def run_consumer() -> None:
        """Run consumer with shutdown handling."""
        manager = NatsServiceManager(max_reconnect_attempts=max_reconnect)

        async def signal_handler():
            logger.info("Received shutdown signal, stopping consumer...")
            await manager.close()

        loop = asyncio.get_event_loop()
        loop.add_signal_handler(signal.SIGINT, lambda: asyncio.create_task(signal_handler()))
        loop.add_signal_handler(signal.SIGTERM, lambda: asyncio.create_task(signal_handler()))

        try:
            async with manager:
                consumer = IngestCommandConsumer(manager=manager)
                await consumer.start()
        except Exception as e:
            logger.error("Consumer error", error=str(e), exc_info=True)
            sys.exit(1)

    asyncio.run(run_consumer())


@cli.command()
@click.option("--max-reconnect", default=None, type=int, help="Max reconnection attempts")
def outbox_relay(max_reconnect: int | None) -> None:
    """Start outbox relay to publish pending events."""

    async def run_relay() -> None:
        """Run relay with shutdown handling."""
        from ingest_service.nats import get_nats_service, close_nats_service
        from ingest_service.nats.publisher import IngestOutboxRelay

        # Initialize NATS
        nats_service = await get_nats_service()

        # Create and start relay
        relay = IngestOutboxRelay(
            js=nats_service.jetstream,
        )

        def signal_handler(sig, frame):
            logger.info("Received shutdown signal")
            sys.exit(0)

        signal.signal(signal.SIGINT, signal_handler)
        signal.signal(signal.SIGTERM, signal_handler)

        try:
            await relay.start()
        except KeyboardInterrupt:
            logger.info("Received interrupt, shutting down...")
            await relay.stop()
            await close_nats_service()

    asyncio.run(run_relay())


@cli.command()
def health() -> None:
    """Check service health (__REDACTADO_PASSWORDS__ check)."""
    click.echo("Ingest Service v0.1.0")
    click.echo(f"Database: {redact_url(settings.database_url)}")
    click.echo(f"NATS: {redact_url(settings.nats_url)}")
    click.echo("Status: OK")


if __name__ == "__main__":
    cli()
