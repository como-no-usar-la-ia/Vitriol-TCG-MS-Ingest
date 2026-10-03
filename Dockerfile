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

# Copy shared packages (full repos: pip resolves deps from each pyproject.toml)
COPY ${PKGS}/mtcg-common /app/packages/mtcg-common/
COPY ${PKGS}/events /app/packages/events/
COPY ${PKGS}/mtcg-nats-common /app/packages/mtcg-nats-common/

# Copy service source + pyproject.toml (fuente única de verdad para deps)
COPY ${SVC}/pyproject.toml ${SVC}/README.md /app/
COPY ${SVC}/src /app/src/

# Instalar desde pyproject.toml — sin lista manual de pip (lección VIT-63:
# la lista divergente omitía extras críticos como uvicorn[standard])
RUN pip install --no-cache-dir \
    /app/packages/mtcg-common \
    /app/packages/events \
    /app/packages/mtcg-nats-common \
    && pip install --no-cache-dir -e .

# Set PYTHONPATH (mismo patrón que ocr)
ENV PYTHONPATH=/app/src

# Create non-root user
RUN useradd -m -u 1000 ingest && \
    chown -R ingest:ingest /app

USER ingest

# Health check (start-period generoso: el lifespan espera a PostgreSQL con retry)
HEALTHCHECK --interval=30s --timeout=10s --start-period=30s --retries=3 \
    CMD python -c "import urllib.request; urllib.request.urlopen('http://localhost:8003/health')"

# Default command
CMD ["python", "-m", "ingest_service.main", "serve"]
