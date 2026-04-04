"""Tests for IngestCommandConsumer.process_message()."""

import json
import uuid
from datetime import UTC, datetime
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from ingest_service.nats.consumer import IngestCommandConsumer


def _make_mock_msg(data: dict | bytes, subject: str = "cmd.ingest.submit.v1") -> MagicMock:
    """Crea un mock de mensaje NATS."""
    msg = MagicMock()
    msg.data = json.dumps(data).encode() if isinstance(data, dict) else data
    msg.subject = subject
    return msg


class TestProcessMessage:
    """Tests para IngestCommandConsumer.process_message()."""

    @pytest.mark.asyncio
    async def test_malformed_json_no_crash(self):
        """JSON malformado → log error, sin excepción."""
        consumer = IngestCommandConsumer(manager=None)

        msg = MagicMock()
        msg.data = b"not valid json{{{"
        msg.subject = "cmd.ingest.submit.v1"

        # No debe lanzar excepción
        await consumer.process_message(msg)

    @pytest.mark.asyncio
    async def test_empty_data_no_crash(self):
        """Datos vacíos → log error, sin excepción."""
        consumer = IngestCommandConsumer(manager=None)

        msg = MagicMock()
        msg.data = b""
        msg.subject = "cmd.ingest.submit.v1"

        await consumer.process_message(msg)

    @pytest.mark.asyncio
    async def test_unknown_command_type_no_crash(self):
        """Tipo de comando desconocido → log warning, sin excepción."""
        consumer = IngestCommandConsumer(manager=None)

        command = {
            "event_id": str(uuid.uuid4()),
            "event_type": "cmd.unknown.command.v1",
            "schema_version": 1,
            "occurred_at": datetime.now(UTC).isoformat(),
            "producer": "test",
            "tenant_id": str(uuid.uuid4()),
            "user_id": "test-user",
            "correlation_id": str(uuid.uuid4()),
            "idempotency_key": str(uuid.uuid4()),
            "payload": {},
        }

        msg = _make_mock_msg(command)
        await consumer.process_message(msg)

    @pytest.mark.asyncio
    async def test_valid_command_routes_to_handler(self):
        """Comando válido → rutea a IngestCommandHandler.handle_submit."""
        consumer = IngestCommandConsumer(manager=None)

        batch_id = uuid.uuid4()
        command = {
            "event_id": str(uuid.uuid4()),
            "event_type": "cmd.ingest.submit.v1",
            "schema_version": 1,
            "occurred_at": datetime.now(UTC).isoformat(),
            "producer": "test",
            "tenant_id": str(uuid.uuid4()),
            "user_id": "test-user",
            "correlation_id": str(uuid.uuid4()),
            "idempotency_key": str(uuid.uuid4()),
            "payload": {
                "batch_id": str(batch_id),
                "source": "paste",
                "items": [{"item_index": 0, "raw_text": "Lightning Bolt", "quantity": 4}],
            },
        }

        msg = _make_mock_msg(command)

        mock_session = AsyncMock()
        mock_handler = AsyncMock()

        with patch(
            "ingest_service.nats.consumer.get_db_context"
        ) as mock_db_ctx, patch(
            "ingest_service.nats.consumer.IngestCommandHandler",
            return_value=mock_handler,
        ):
            mock_db_ctx.return_value.__aenter__ = AsyncMock(return_value=mock_session)
            mock_db_ctx.return_value.__aexit__ = AsyncMock(return_value=False)

            await consumer.process_message(msg)

            mock_handler.handle_submit.assert_called_once()
            mock_session.commit.assert_called_once()
