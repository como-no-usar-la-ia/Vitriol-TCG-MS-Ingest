# ⚠️ Archivo educativo — no usar en producción

Este repositorio se publica **tal como quedó**, como parte de la colección
[«Cómo NO usar la IA»](https://github.com/como-no-usar-la-ia): un museo de
anti-patrones sobre lo que ocurre cuando un sistema grande queda en manos de
agentes de IA sin los controles adecuados.

- **No lo uses en producción.** Credenciales, hosts y datos personales fueron
  reemplazados por placeholders, así que lo más probable es que no funcione.
- **Sin soporte ni mantenimiento.** Las ramas y el historial se conservan a propósito.
- Licencia: [AGPL-3.0](LICENSE). Las marcas y los materiales de terceros
  pertenecen a sus dueños.

---

# Ingest Service

Card ingestion processing service for Multi-TCG.

## Overview

The Ingest Service is the entry point for card ingestion (scan, CSV, import, paste). It validates submissions, persists evidence, and emits `evt.ingest.accepted.v1` events for the Catalog Service to process.

## Features

- HTTP API for card submission
- NATS command consumer for `cmd.ingest.submit.v1`
- Outbox pattern for reliable event publishing
- Idempotency support via idempotency keys
- Multi-tenant data isolation

## Installation

```bash
cd /home/desarrollador/ProyectoMagicTCG/microservices/ingest
python3 -m venv .venv
source .venv/bin/activate
pip install -e ".[dev]"
```

## Configuration

Environment variables (see `.env`):

```bash
# Database
DATABASE_URL=postgresql+asyncpg://__REDACTADO_URL_CON_CREDENCIAL_DE_MICROSERVICES_SEAR__@localhost:5432/mtcg

# NATS
NATS_URL=__REDACTADO_NATS_USER_PASS__//localhost:4222
NATS_CLIENT_ID=ingest-service

# API
API_PORT=8003

# Ingestion limits
MAX_ITEMS_PER_BATCH=500
MAX_FILE_SIZE_MB=10

# Logging
LOG_LEVEL=INFO
```

## CLI Commands

```bash
# Start HTTP API server
ingest-service serve

# Start NATS command consumer
ingest-service consumer

# Start outbox relay
ingest-service outbox-relay

# Health check
ingest-service health
```

## HTTP API

### Submit Ingestion

```bash
curl -X POST http://localhost:8003/ingest \
  -H "Content-Type: application/json" \
  -H "X-Tenant-ID: 00000000-0000-0000-0000-000000000001" \
  -H "X-User-ID: test-user" \
  -d '{
    "source": "paste",
    "items": [
      {"raw_text": "Lightning Bolt", "quantity": 4},
      {"raw_text": "Black Lotus", "quantity": 1}
    ]
  }'
```

### Get Status

```bash
curl http://localhost:8003/ingest/{batch_id} \
  -H "X-Tenant-ID: 00000000-0000-0000-0000-000000000001" \
  -H "X-User-ID: test-user"
```

### List Batches

```bash
curl http://localhost:8003/ingest?page=1&limit=50 \
  -H "X-Tenant-ID: 00000000-0000-0000-0000-000000000001" \
  -H "X-User-ID: test-user"
```

## Architecture

```
Client (BFF)                 Ingest Service                    Catalog Service
     │                              │                                 │
     │ POST /ingest                 │                                 │
     │─────────────────────────────>│                                 │
     │                              │                                 │
     │                              │ 1. Validate request             │
     │                              │ 2. Persist to DB (outbox)       │
     │                              │ 3. Publish evt.ingest.accepted  │
     │                              │─────────────────────────────────>│
     │                              │                                 │
     │ {batch_id, status}           │                                 │
     │<─────────────────────────────│                                 │
```

## Database Models

- `ingestion` - Batch metadata (source, status, stats, timestamps)
- `ingestion_item` - Individual cards (raw_text, quantity, resolution status)
- `outbox_event_unified` - Outbox for reliable event publishing
- `processed_event_unified` - Idempotency tracking

## Events

### Consumes

- `cmd.ingest.submit.v1` - Submit cards for ingestion

### Produces

- `evt.ingest.accepted.v1` - Batch accepted for processing
- `evt.ingest.failed.v1` - Batch failed validation

## Tests

```bash
# Run all tests
pytest tests/ -v

# Run specific test file
pytest tests/test_repository.py -v

# Run with coverage
pytest tests/ --cov=src/ingest_service --cov-report=html
```

## Development

### Project Structure

```
src/ingest_service/
├── __init__.py
├── config.py           # Configuration
├── database.py         # DB connection
├── main.py             # CLI + FastAPI app
├── api/
│   ├── __init__.py
│   ├── routes.py       # HTTP endpoints
│   ├── dependencies.py # FastAPI deps
│   └── schemas.py      # Pydantic models
├── db/
│   ├── __init__.py
│   ├── models.py       # SQLAlchemy models
│   ├── repository.py   # Ingestion repository
│   ├── outbox.py       # Outbox repository
│   └── processed.py    # Processed events
└── nats/
    ├── __init__.py
    ├── consumer.py     # Command consumer
    ├── publisher.py    # Event publisher
    ├── handlers.py     # Event handlers
    └── manager.py      # Service manager
```

## Tests

**Status:** 56/56 passing ✅ (actualizado 2026-02-20 - ver [SESSION_2026-02-20.md](../../../docs/SESSION_2026-02-20.md))

```bash
# Run all tests
pytest tests/ -v

# Run integration tests with isolated NATS
make test-integration  # from infra/

# Run specific test file
pytest tests/test_repository.py -v

# Run with coverage
pytest tests/ --cov=src/ingest_service --cov-report=html
```

## Documentation

- Overview: `docs/01_OVERVIEW.md`
- API documentation: `docs/02_API.md`
- NATS integration: `docs/03_NATS.md`
- Testing guide: `docs/04_TESTS.md`

---

**Last Updated:** 2026-02-13
