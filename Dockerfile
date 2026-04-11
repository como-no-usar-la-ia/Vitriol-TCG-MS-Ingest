# Multi-stage build for Ingest Service
FROM python:3.11-slim

# Defaults: docker-compose (context: project root). CI: --build-arg SVC=. --build-arg PKGS=vendor
ARG SVC=microservices/ingest
ARG PKGS=packages

WORKDIR /app

# Install runtime dependencies and build tools
RUN apt-get update && apt-get install -y --no-install-recommends \
    gcc \
    && rm -rf /var/lib/apt/lists/*

# Copy shared packages source
COPY ${PKGS}/mtcg-common/src/mtcg_common /app/mtcg_common/
COPY ${PKGS}/events/src/mtcg_events /app/mtcg_events/
COPY ${PKGS}/mtcg-nats-common/src/mtcg_nats_common /app/mtcg_nats_common/

# Copy service source
COPY ${SVC}/src/ingest_service /app/ingest_service/

# Copy pyproject.toml for dependencies
COPY ${SVC}/pyproject.toml /tmp/pyproject.toml

# Install external dependencies only
RUN pip install --no-cache-dir fastapi uvicorn sqlalchemy asyncpg nats-py pydantic pydantic-settings click httpx python-multipart prometheus-client structlog

# Set PYTHONPATH
ENV PYTHONPATH=/app

# Create non-root user
RUN useradd -m -u 1000 ingest && \
    chown -R ingest:ingest /app

USER ingest

# Health check
HEALTHCHECK --interval=30s --timeout=10s --start-period=5s --retries=3 \
    CMD python -c "import urllib.request; urllib.request.urlopen('http://localhost:8003/health')"

# Default command
CMD ["python", "-m", "ingest_service.main", "serve"]
