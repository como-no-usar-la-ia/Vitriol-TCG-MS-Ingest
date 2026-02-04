# Ingest Service - Integración NATS

## Overview

El Ingest Service se integra con NATS JetStream para:

1. **Consumir comandos** de ingestión (`cmd.ingest.submit.v1`)
2. **Publicar eventos** de aceptación/rechazo (Outbox pattern)
3. **Garantizar idempotencia** mediante `processed_event_unified`

## Arquitectura de Mensajes

```
┌─────────────┐         ┌──────────────┐         ┌─────────────┐
│   BFF/API   │         │ Ingest Svc   │         │ Catalog Svc │
└──────┬──────┘         └──────┬───────┘         └──────┬──────┘
       │                      │                         │
       │ POST /ingest        │                         │
       │─────────────────────>│                         │
       │                      │                         │
       │     {batch_id}       │                         │
       │<─────────────────────│                         │
       │                      │                         │
       │                      │ evt.ingest.accepted     │
       │                      │─────────────────────────>│
       │                      │                         │
```

## Comandos (S_CMD)

### cmd.ingest.submit.v1

Comando para enviar cartas a ingestión.

**Subject:** `cmd.ingest.submit.v1`

**Payload:**
```json
{
  "batch_id": "uuid",
  "source": "paste",
  "tcg": "mtg",
  "items": [
    {
      "raw_text": "Lightning Bolt",
      "quantity": 4,
      "metadata": null
    }
  ]
}
```

**Envelope:**
```json
{
  "event_id": "uuid",
  "event_type": "cmd.ingest.submit.v1",
  "schema_version": 1,
  "occurred_at": "2024-01-29T12:00:00Z",
  "producer": "bff-service",
  "tenant_id": "uuid",
  "user_id": "user123",
  "correlation_id": "uuid",
  "idempotency_key": "uuid",
  "payload": { ... }
}
```

## Eventos (S_EVT)

### evt.ingest.accepted.v1

Evento emitido cuando un batch es aceptado.

**Subject:** `evt.ingest.accepted.v1`

**Payload:**
```json
{
  "batch_id": "uuid",
  "source": "paste",
  "item_count": 2,
  "accepted_at": "2024-01-29T12:00:00Z"
}
```

**Consumido por:** Catalog Service

---

### evt.ingest.failed.v1

Evento emitido cuando falla la validación.

**Subject:** `evt.ingest.failed.v1`

**Payload:**
```json
{
  "batch_id": "uuid",
  "source": "paste",
  "error_code": "VALIDATION_ERROR",
  "error_message": "Invalid card format",
  "failed_at": "2024-01-29T12:00:00Z"
}
```

**Consumido por:** BFF (para notificar al usuario)

## Componentes NATS

### 1. IngestCommandConsumer

Consumidor de comandos desde `S_CMD`.

**Archivo:** `src/ingest_service/nats/consumer.py`

**Configuración:**
- Durable name: `ingest-service-cmd`
- Stream: `S_CMD`
- Filter subject: `cmd.ingest.>`
- Max deliveries: 10
- Ack policy: Explicit

**Uso:**
```bash
ingest-service consumer
```

### 2. IngestOutboxRelay

Relay de outbox para publicar eventos pendientes.

**Archivo:** `src/ingest_service/nats/publisher.py`

**Configuración:**
- Poll interval: 5 segundos
- Batch size: 50 eventos
- Max retries: 3

**Uso:**
```bash
ingest-service outbox-relay
```

## Outbox Pattern

El Ingest Service usa el patrón Outbox para garantizar la publicación confiable de eventos:

1. **Transacción DB:** Evento insertado en `outbox_event_unified` junto con cambios de negocio
2. **Outbox Relay:** Procesa periódicamente eventos no publicados
3. **Publicación:** Evento publicado a NATS JetStream
4. **Confirmación:** Evento marcado como publicado

### Flujo

```python
async def handle_submit(envelope: CommandEnvelope):
    async with session.begin():
        # 1. Validar y crear batch
        batch_id = await repo.create_batch(...)

        # 2. Insertar evento en outbox (misma transacción)
        await outbox_repo.insert(event)

    # 3. Outbox Relay publicará el evento después del commit
```

## Idempotencia

El servicio rastrea eventos procesados en `processed_event_unified`:

```python
# Antes de procesar
if await processed_repo.is_processed(event_id, CONSUMER_NAME):
    logger.debug("Event already processed, skipping")
    return

# Procesar evento
await handler.handle(envelope)

# Marcar como procesado
await processed_repo.mark_processed(event_id, CONSUMER_NAME)
```

## DLQ (Dead Letter Queue)

Mensajes que fallan después de `max_deliver` intentos se mueven a `S_DLQ`.

**Monitoreo:**
```bash
# Ver mensajes en DLQ
curl http://localhost:8222

# Subject DLQ: dlq.cmd.ingest.submit.v1
```

## Testing

### Publicar comando manual

```bash
# Usar NATS CLI
nats pub cmd.ingest.submit.v1 '{
  "event_id": "...",
  "event_type": "cmd.ingest.submit.v1",
  "schema_version": 1,
  "occurred_at": "2024-01-29T12:00:00Z",
  "producer": "test",
  "tenant_id": "...",
  "user_id": "test-user",
  "correlation_id": "...",
  "idempotency_key": "...",
  "payload": {
    "batch_id": "...",
    "source": "paste",
    "items": [{"raw_text": "Lightning Bolt", "quantity": 4}]
  }
}'
```

### Ver eventos publicados

```bash
# Suscribir a eventos de ingest
nats sub "evt.ingest.>"

# Ver en NATS Monitor
# http://localhost:8222
```

## Troubleshooting

### Consumer no recibe mensajes

```bash
# Verificar stream existe
curl http://localhost:8222/streamz/S_CMD

# Verificar consumidor
curl http://localhost:8222/consumers/S_CMD/ingest-service-cmd
```

### Outbox Relay no publica

```bash
# Verificar eventos pendientes
psql -c "SELECT * FROM outbox_event_unified WHERE service_name='ingest' AND published=FALSE;"

# Ver logs del relay
tail -f /var/log/ingest-service/outbox-relay.log
```

### Idempotency no funciona

```bash
# Verificar eventos procesados
psql -c "SELECT * FROM processed_event_unified WHERE service_name='ingest';"
```
