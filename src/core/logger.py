import json
import logging
import os
import sys
from contextvars import ContextVar
from datetime import datetime, timezone
from typing import Any

# Contexto assíncrono propagado para logs estruturados e métricas SQL.
trace_id_var: ContextVar[str] = ContextVar('trace_id', default='')
span_id_var: ContextVar[str] = ContextVar('span_id', default='')
db_query_source_var: ContextVar[str] = ContextVar('db_query_source', default='system')

_W3C_TRACEPARENT_PARTS = 4
_TRACE_ID_LEN = 32
_SPAN_ID_LEN = 16


def extract_w3c_traceparent(headers: dict[str, Any] | None) -> tuple[str, str]:
    """Extrai (trace_id, span_id) do header W3C traceparent sem alterar o payload."""
    if not headers:
        return '', ''
    raw = headers.get('traceparent') or headers.get('Traceparent')
    if not isinstance(raw, str):
        return '', ''
    parts = raw.strip().split('-')
    if len(parts) != _W3C_TRACEPARENT_PARTS:
        return '', ''
    _, trace_id, span_id, _ = parts
    if len(trace_id) == _TRACE_ID_LEN and len(span_id) == _SPAN_ID_LEN:
        return trace_id.lower(), span_id.lower()
    return '', ''


class JsonLogFormatter(logging.Formatter):
    """Formato JSON de uma linha compatível com Loki/Tempo (spec §5.1)."""

    def format(self, record: logging.LogRecord) -> str:
        payload: dict[str, Any] = {
            'timestamp': datetime.fromtimestamp(
                record.created, tz=timezone.utc
            ).isoformat(timespec='milliseconds'),
            'level': record.levelname,
            'service.name': os.getenv('OTEL_SERVICE_NAME', 'atelie-logs'),
            'deployment.environment': os.getenv('ENVIRONMENT', 'dev'),
            'logger': record.name,
            'message': record.getMessage(),
        }
        trace_id = trace_id_var.get()
        span_id = span_id_var.get()
        if trace_id:
            payload['trace_id'] = trace_id
        if span_id:
            payload['span_id'] = span_id

        extra_fields = getattr(record, 'obs_fields', None)
        if isinstance(extra_fields, dict):
            payload.update(extra_fields)

        if record.exc_info:
            payload['exception'] = self.formatException(record.exc_info)

        return json.dumps(payload, ensure_ascii=False)


formatter = JsonLogFormatter()


def setup_trigger_logger(name: str = 'db.logs') -> logging.Logger:
    logger = logging.getLogger(name)
    logger.propagate = False
    logger.setLevel(logging.INFO)

    if not logger.handlers:
        handler = logging.StreamHandler(sys.stdout)
        handler.setLevel(logging.INFO)
        handler.setFormatter(formatter)
        logger.addHandler(handler)

    return logger
