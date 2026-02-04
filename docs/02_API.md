# Ingest Service - API Documentation

## Base URL

```
http://localhost:8003
```

## Headers __REDACTADO_AUTH__s

Todos los endpoints requieren:

```
X-Tenant-ID: UUID del tenant
X-User-ID: ID del usuario
X-Correlation-ID: UUID para tracing (opcional)
```

## Endpoints

### 1. Crear Batch de Ingestión

**POST** `/ingest`

Crea un nuevo batch de ingestión y publica `evt.ingest.accepted.v1`.

**Request Body:**
```json
{
  "source": "paste",
  "tcg": "mtg",
  "items": [
    {
      "raw_text": "Lightning Bolt",
      "quantity": 4,
      "metadata": null
    },
    {
      "raw_text": "Black Lotus",
      "quantity": 1,
      "metadata": {"set_code": "LEA"}
    }
  ],
  "idempotency_key": "optional-unique-key"
}
```

**Campos:**

| Campo | Tipo | Descripción |
|-------|------|-------------|
| `source` | string | Fuente: `scan`, `csv`, `import`, `paste` |
| `tcg` | string opcional | Hint de TCG: `mtg`, `pokemon`, `yugioh` |
| `items` | array | Lista de items (1-500) |
| `items[].raw_text` | string | Nombre de carta o texto OCR |
| `items[].quantity` | integer | Cantidad (1-1000) |
| `items[].metadata` | object opcional | Metadatos adicionales |
| `idempotency_key` | string opcional | Clave única para idempotencia |

**Response:** `202 Accepted`

```json
{
  "batch_id": "uuid",
  "status": "pending",
  "item_count": 2,
  "message": "Ingestion batch accepted for processing"
}
```

**Idempotencia:** Si se envía el mismo `idempotency_key`, se retorna el batch existente.

---

### 2. Obtener Estado de Batch

**GET** `/ingest/{batch_id}`

Obtiene el estado actual de un batch de ingestión.

**Parámetros:**

| Parámetro | Tipo | Descripción |
|-----------|------|-------------|
| `batch_id` | UUID | ID del batch |

**Response:** `200 OK`

```json
{
  "batch_id": "uuid",
  "status": "completed",
  "source": "paste",
  "total_items": 2,
  "resolved_items": 2,
  "failed_items": 0,
  "created_at": "2024-01-29T12:00:00Z",
  "started_at": "2024-01-29T12:00:01Z",
  "completed_at": "2024-01-29T12:00:05Z",
  "error_message": null
}
```

**Errores:**
- `404 Not Found` - Batch no existe
- `403 Forbidden` - No tienes acceso a este batch

---

### 3. Listar Batches

**GET** `/ingest`

Lista los batches de ingestión del usuario actual.

**Query Parameters:**

| Parámetro | Tipo | Descripción |
|-----------|------|-------------|
| `page` | integer | Número de página (default: 1) |
| `limit` | integer | Items por página (default: 50, max: 100) |
| `status` | string opcional | Filtrar por estado |

**Response:** `200 OK`

```json
{
  "items": [...],
  "total": 42,
  "page": 1,
  "limit": 50
}
```

---

### 4. Health Check

**GET** `/health`

Verifica el estado del servicio.

**Response:** `200 OK`

```json
{
  "status": "healthy",
  "service": "ingest-service",
  "version": "0.1.0",
  "timestamp": "2024-01-29T12:00:00Z"
}
```

## Códigos de Error

| Código | Descripción |
|--------|-------------|
| `400 Bad Request` | Request inválido (items > 500, quantity > 1000) |
| `403 Forbidden` | Acceso denegado (batch de otro usuario) |
| `404 Not Found` | Batch no encontrado |
| `422 Unprocessable Entity` | Error de validación (schema) |

## Ejemplos

### cURL

```bash
# Crear batch
curl -X POST http://localhost:8003/ingest \
  -H "Content-Type: application/json" \
  -H "X-Tenant-ID: 00000000-0000-0000-0000-000000000001" \
  -H "X-User-ID: user123" \
  -d '{
    "source": "paste",
    "items": [
      {"raw_text": "Lightning Bolt", "quantity": 4}
    ]
  }'

# Consultar estado
curl http://localhost:8003/ingest/{batch_id} \
  -H "X-Tenant-ID: 00000000-0000-0000-0000-000000000001" \
  -H "X-User-ID: user123"

# Listar batches
curl "http://localhost:8003/ingest?page=1&limit=10" \
  -H "X-Tenant-ID: 00000000-0000-0000-0000-000000000001" \
  -H "X-User-ID: user123"
```

### Python

```python
import httpx

async def submit_ingestion(tenant_id: str, user_id: str, cards: list[dict]):
    async with httpx.AsyncClient() as client:
        response = await client.post(
            "http://localhost:8003/ingest",
            headers={
                "X-Tenant-ID": tenant_id,
                "X-User-ID": user_id,
            },
            json={
                "source": "paste",
                "items": cards,
            }
        )
        return response.json()
```
