# Ingest Service - Overview

## Descripción

El **Ingest Service** es el punto de entrada para la ingesta de cartas (scan, CSV, import, paste). Valida los envíos, persiste la evidencia y emite eventos `evt.ingest.accepted.v1` para que el Catalog Service los procese.

## Responsabilidades

- **Validación**: Verificar que las solicitudes de ingestión sean válidas
- **Persistencia**: Guardar batches de ingestión y sus items en la base de datos
- **Eventos**: Publicar eventos de aceptación/rechazo para otros servicios
- **Idempotencia**: Soportar reintentos mediante idempotency keys

## Arquitectura

```
Cliente (BFF)           Ingest Service              Catalog Service
     │                         │                           │
     │ POST /ingest           │                           │
     │────────────────────────>│                           │
     │                         │ 1. Validar request         │
     │                         │ 2. Persistir en DB         │
     │                         │ 3. Publicar evt.ingest... │
     │                         │──────────────────────────>│
     │                         │                           │
     │ {batch_id, status}      │                           │
     │<────────────────────────│                           │
```

## Stack Tecnológico

- **Lenguaje**: Python 3.11+
- **Framework**: FastAPI
- **Base de datos**: PostgreSQL con SQLAlchemy (async)
- **Mensajería**: NATS JetStream
- **Validación**: Pydantic v2

## Endpoints HTTP

| Método | Endpoint | Descripción |
|--------|----------|-------------|
| POST | `/ingest` | Crear nuevo batch de ingestión |
| GET | `/ingest/{batch_id}` | Obtener estado de un batch |
| GET | `/ingest` | Listar batches del usuario |
| GET | `/health` | Health check |

## Eventos NATS

### Consume (Consumer)

- `cmd.ingest.submit.v1` - Comando para enviar cartas a ingest

### Produce (Outbox Relay)

- `evt.ingest.accepted.v1` - Batch aceptado para procesamiento
- `evt.ingest.failed.v1` - Batch falló validación

## Modelos de Datos

### ingestion
- **id**: UUID del batch
- **tenant_id**: UUID del tenant
- **user_id**: ID del usuario
- **source**: Tipo de fuente (scan, csv, import, paste)
- **status**: Estado del batch (pending, processing, completed, failed)
- **total_items**: Total de items
- **resolved_items**: Items resueltos exitosamente
- **failed_items**: Items que fallaron
- **correlation_id**: ID de correlación
- **idempotency_key**: Clave única para idempotencia

### ingestion_item
- **id**: UUID del item
- **ingestion_id**: UUID del batch padre
- **item_index**: Índice secuencial
- **raw_text**: Texto crudo de la carta
- **quantity**: Cantidad de copias
- **item_metadata**: Metadatos adicionales
- **status**: Estado (pending, resolved, unresolved, failed)
- **catalog_item_id**: Referencia a catalog_item (resuelto)
