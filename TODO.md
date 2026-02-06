# TODO - Ingest Service

## Pendiente (Próxima Sesión)

### Features
- [ ] Soporte para subida de imágenes (scan)
- [ ] Validación de tipos de imagen (JPEG, PNG, WebP)
- [ ] Límite de tamaño de archivo (configurable)
- [ ] Endpoint para cancelar batch en estado pending
- [ ] Endpoint para reintentar batch fallido
- [ ] Exportar batch a CSV
- [ ] Estadísticas de ingestión por usuario

### Tests
- [ ] Tests de integración con Catalog Service
- [ ] Tests de límite de tamaño de archivo
- [ ] Tests de validación de imágenes
- [ ] Tests de concurrencia (idempotency)
- [ ] Tests de carga (100+ items simultáneos)
- [ ] Tests de DLQ handling

### Observabilidad
- [ ] Métricas de ingestión por source
- [ ] Métricas de tiempos de resolución
- [ ] Span分布式 tracing con OpenTelemetry
- [ ] Dashboard de estadísticas

### Optimización
- [ ] Batch insert de items (actualmente uno por uno)
- [ ] Cache de tenant validation
- [ ] Validación asíncrona de items
- [ ] Compresión de raw_payload

## Completado ✅

- [x] Project structure (pyproject.toml, src/, tests/)
- [x] Configuration (Settings, get_settings)
- [x] Database connection (database.py, get_session)
- [x] SQLAlchemy models (Ingestion, IngestionItem, OutboxEvent, ProcessedEvent)
- [x] IngestionRepository (CRUD operations)
- [x] OutboxRepository (usando mtcg-nats-common)
- [x] ProcessedEvent tracking (usando mtcg-nats-common)
- [x] HTTP API (POST, GET batch, GET list)
- [x] Pydantic schemas (IngestRequest, IngestResponse, etc.)
- [x] FastAPI dependencies (tenant_id, user_id, correlation_id)
- [x] NATS command consumer (cmd.ingest.submit.v1)
- [x] NATS event publisher (evt.ingest.accepted/failed)
- [x] CLI commands (serve, consumer, outbox-relay, health)
- [x] Tests (32/32 passing)
- [x] Documentation (docs/)

## Problemas Conocidos

Ninguno por el momento.

## Notas de Implementación

### Batch ID
El `batch_id` del comando es ignorado. El Ingest Service genera su propio batch_id como source of truth. Esto es consistente con el patrón de que el servicio que crea el recurso asigna el ID.

### Idempotencia
La idempotencia se implementa a dos niveles:
1. **HTTP API**: Usando `idempotency_key` único
2. **NATS Consumer**: Usando `event_id` + `consumer_name`

### Metadata Field
El campo `metadata` es reservado por SQLAlchemy, por lo que se usa `item_metadata` en el modelo pero la columna en la BD sigue siendo `metadata`.

### Outbox Pattern
Los eventos se almacenan en `outbox_event_unified` con:
- `service_name='ingest'` para filtrado
- `published=False` inicialmente
- `topic = event_type` para routing

## Configuración

Variables de entorno:

```bash
# Database
DATABASE_URL=postgresql+asyncpg://__REDACTADO_URL_CON_CREDENCIAL_DE_MICROSERVICES_SEAR__@localhost:5432/mtcg

# NATS
NATS_URL=__REDACTADO_NATS_USER_PASS__//localhost:4222
NATS_CLIENT_ID=ingest-service

# API
API_PORT=8003
API_HOST=0.0.0.0

# Ingestión
MAX_ITEMS_PER_BATCH=500
MAX_FILE_SIZE_MB=10
ALLOWED_IMAGE_TYPES=image/jpeg,image/png,image/webp

# Logging
LOG_LEVEL=INFO
LOG_FORMAT=json

# Multi-tenancy
DEFAULT_TENANT_ID=default
```
