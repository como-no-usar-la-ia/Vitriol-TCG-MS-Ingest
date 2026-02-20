# Ingest Service - Guía de Tests

## Ejecutar Tests

```bash
cd /home/desarrollador/ProyectoMagicTCG/microservices/ingest

# Todos los tests
/home/desarrollador/ProyectoMagicTCG/.venv/bin/pytest tests/ -v

# Con coverage
/home/desarrollador/ProyectoMagicTCG/.venv/bin/pytest tests/ --cov=src/ingest_service --cov-report=html

# Solo un archivo
/home/desarrollador/ProyectoMagicTCG/.venv/bin/pytest tests/test_repository.py -v

# Solo una clase de tests
/home/desarrollador/ProyectoMagicTCG/.venv/bin/pytest tests/test_api.py::TestIngestAPI -v

# Solo un test específico
/home/desarrollador/ProyectoMagicTCG/.venv/bin/pytest tests/test_api.py::TestIngestAPI::test_submit_ingestion -v
```

## Estructura de Tests

```
tests/
├── conftest.py              # Fixtures compartidos
├── test_repository.py        # Tests de repositorio (13)
├── test_api.py              # Tests de HTTP API (15)
└── test_handlers.py         # Tests de handlers NATS (6)
```

## Fixtures

### db_session

Sesión de base de datos aislada con cleanup automático.

```python
async def test_example(db_session: AsyncSession):
    # Usar db_session
    repo = IngestionRepository(db_session)
    batch_id = await repo.create_batch(...)
    await db_session.commit()
    # Cleanup automático después del test
```

### sample_tenant

Tenant creado automáticamente para tests.

```python
async def test_example(sample_tenant: uuid.UUID):
    # Usar sample_tenant
    tenant_id = sample_tenant  # UUID determinista
```

### http_client

Cliente HTTP FastAPI con sesión override.

```python
async def test_example(http_client: AsyncClient):
    response = await http_client.post(
        "/ingest",
        headers={"X-Tenant-ID": "...', "X-User-ID": "test"},
        json={"source": "paste", "items": [...]}
    )
```

## Configuración de Tests

### Base de datos

**URL:** `postgresql+asyncpg://__REDACTADO_URL_CON_CREDENCIAL_DE_MICROSERVICES_SEAR__@localhost:5432/mtcg_test`

La base de datos se crea y dropa automáticamente en cada sesión de tests.

### Settings Mock

Los tests usan un mock de settings configurado en `conftest.py`:

```python
@pytest.fixture(scope="session")
def test_settings() -> Settings:
    return Settings(
        database_url=TEST_DATABASE_URL,
        max_items_per_batch=100,  # Límite reducido para tests
        ...
    )
```

### Patch de Settings

El settings se patchea automáticamente para todos los tests:

```python
@pytest.fixture(autouse=True)
def patch_settings(mock_settings: Mock):
    with patch("ingest_service.config.get_settings", return_value=mock_settings), \
         patch("ingest_service.api.routes.get_settings", return_value=mock_settings), \
         patch("ingest_service.nats.handlers.get_settings", return_value=mock_settings):
        yield
```

## Tests por Categoría

### 1. Repository Tests (13 tests)

**Archivo:** `tests/test_repository.py`

Prueban las operaciones CRUD del `IngestionRepository`:

- `test_create_batch` - Crear batch con items
- `test_get_batch_not_found` - Buscar batch inexistente
- `test_get_batch_by_idempotency_key` - Idempotencia por key
- `test_update_status` - Actualizar estado de batch
- `test_update_status_with_error` - Actualizar con error
- `test_get_items` - Obtener items de un batch
- `test_update_stats` - Actualizar estadísticas
- `test_get_stats` - Obtener estadísticas
- `test_list_batches` - Listar batches paginados
- `test_count_batches` - Contar batches con filtros
- `test_update_item_status` - Actualizar estado de item

**Ejecutar:**
```bash
pytest tests/test_repository.py -v
```

### 2. API Tests (15 tests)

**Archivo:** `tests/test_api.py`

Prueban los endpoints HTTP:

**TestIngestAPI:**
- `test_submit_ingestion` - Crear batch exitosamente
- `test_submit_ingestion_with_idempotency` - Reintentar con misma key
- `test_submit_ingestion_too_many_items` - Rechazar >500 items
- `test_submit_ingestion_invalid_tcg` - Rechazar TCG inválido
- `test_get_ingestion_status` - Obtener estado
- `test_get_ingestion_status_not_found` - 404 si no existe
- `test_get_ingestion_status_unauthorized` - 403 si no es dueño
- `test_list_ingestions` - Listar batches
- `test_list_ingestions_with_pagination` - Paginación
- `test_health_check` - Health check

**TestIngestAPIValidation:**
- `test_empty_items_list` - Rechazar items vacíos
- `test_invalid_source` - Rechazar source inválido
- `test_quantity_too_low` - Rechazar quantity < 1
- `test_quantity_too_high` - Rechazar quantity > 1000

**Ejecutar:**
```bash
pytest tests/test_api.py -v
```

### 3. Handler Tests (6 tests)

**Archivo:** `tests/test_handlers.py`

Prueban el procesamiento de comandos NATS:

- `test_handle_submit_new_batch` - Procesar comando exitosamente
- `test_handle_submit_idempotent` - Idempotencia de comandos
- `test_handle_submit_invalid_items_count` - Rechazar >100 items
- `test_handle_submit_invalid_source` - Rechazar source inválido
- `test_already_processed` - Saltar eventos ya procesados
- `test_publish_accepted` - Publicar evt.ingest.accepted.v1
- `test_publish_failed` - Publicar evt.ingest.failed.v1

**Ejecutar:**
```bash
pytest tests/test_handlers.py -v
```

## Debug de Tests

### Ver SQL queries

```bash
# Ejecutar con echo de SQL
SQLALCHEMY_ECHO=1 pytest tests/test_repository.py::test_create_batch -v
```

### Ver logs

```bash
# Con debug logging
pytest tests/ -v --log-cli-level=DEBUG
```

### Entrar en debugger

```python
def test_example(db_session):
    import pdb; pdb.set_trace()
    # ...
```

## Troubleshooting

### Tests fallan con "relation does not exist"

```bash
# Asegurar que la DB de tests existe
psql -c "CREATE DATABASE mtcg_test;"

# O recrear el schema
psql -d mtcg_test -f /home/desarrollador/ProyectoMagicTCG/infra/postgres/init/05_schema_ingestion.sql
```

### Tests fallan con "import error"

```bash
# Asegurar que los packages estén instalados
/home/desarrollador/ProyectoMagicTCG/.venv/bin/pip install -e /home/desarrollador/ProyectoMagicTCG/packages/mtcg-common
/home/desarrollador/ProyectoMagicTCG/.venv/bin/pip install -e /home/desarrollador/ProyectoMagicTCG/packages/events
/home/desarrollador/ProyectoMagicTCG/.venv/bin/pip install -e /home/desarrollador/ProyectoMagicTCG/packages/mtcg-nats-common
```

### Tests lentos

```bash
# Usar tests más rápidos (sin DB real)
pytest tests/ -v -m "not slow"

# O con paralelización
pytest tests/ -v -n auto
```

## Cobertura

```bash
# Generar reporte HTML
pytest tests/ --cov=src/ingest_service --cov-report=html

# Ver reporte
firefox htmlcov/index.html
```

## Resultados Actuales

**Última actualización:** 2026-02-20

```
======================== 56/56 passed in X.XXs ========================

test_api.py ........... 15 passed
test_handlers.py ....... 7 passed
test_repository.py ........... 13 passed
test_nats_integration.py ... 21 passed
```

> **Nota:** El test `test_publish_failed` que antes era flaky ahora pasa consistentemente
> después de las correcciones de aislamiento con NATS separado para tests (puerto 4223).
> Ver [SESSION_2026-02-20.md](../../../../docs/SESSION_2026-02-20.md) para detalles.

### Tests de Integración NATS (21 tests)

**Archivo:** `tests/test_nats_integration.py`

Tests end-to-end con NATS JetStream real:

- `test_outbox_relay_publishes_event` - Outbox → NATS publishing
- `test_consumer_processes_command` - NATS → Command handling
- `test_full_flow_http_to_nats` - HTTP → Outbox → NATS
- Tests de reconexión y error handling

## Próximos Tests a Implementar

1. ~~Tests de integración end-to-end con Catalog Service~~ ✅ Completado
2. Tests de carga (stress test) para límites de items
3. Tests de concurrencia para idempotencia
4. Tests de DLQ handling
