"""Métricas Prometheus e instrumentação SQL do serviço de auditoria (atelie-logs).

Expostas em /metrics na porta de gerenciamento (ver server.py) e raspadas pelo
Prometheus da stack atelie-observability (job services-generic).

Regra de cardinalidade (spec de observabilidade §6.2): labels só com valores
de domínio fechado. Nunca usar log_id, user_id, entity_id, resource_id ou SQL bruto.
"""

import time
from functools import cache
from typing import Any, Iterator

from prometheus_client import (
    REGISTRY,
    Counter,
    Gauge,
    Histogram,
    disable_created_metrics,
)
from prometheus_client.core import GaugeMetricFamily
from prometheus_client.registry import Collector
from sqlalchemy import event
from sqlalchemy.engine import Engine
from sqlalchemy.ext.asyncio import AsyncEngine

from src.core.config import settings
from src.core.logger import db_query_source_var, setup_trigger_logger

# Séries *_created não são usadas pelos dashboards e só aumentam a cardinalidade.
disable_created_metrics()

logger = setup_trigger_logger('db.observability')

# Tamanho máximo do label microservice (mesmo limite da coluna service_source).
_MAX_LABEL_LENGTH = 50
_KNOWN_ACTIONS = frozenset({'INSERT', 'UPDATE', 'SELECT', 'DELETE'})
_KNOWN_SOURCES = frozenset({
    'consumer_main',
    'consumer_dlq',
    'admin',
    'health',
    'system',
})

INGESTED = Counter(
    'atelie_audit_ingested',
    'Logs de auditoria confirmados no banco (stored = gravado, duplicate = já existia)',
    ['microservice', 'outcome'],
)

REJECTED = Counter(
    'atelie_audit_rejected',
    'Logs de auditoria que falharam ao gravar no banco ou na validação',
    ['microservice', 'outcome'],
)

MESSAGES_PROCESSED = Counter(
    'atelie_audit_messages',
    'Mensagens de auditoria processadas por fila, microsserviço, ação e resultado',
    ['queue', 'microservice', 'action', 'outcome'],
)

INFLIGHT_MESSAGES = Gauge(
    'atelie_audit_inflight_messages',
    'Mensagens de auditoria em processamento simultâneo por fila',
    ['queue'],
)

EVENT_LAG_SECONDS = Histogram(
    'atelie_audit_event_lag_seconds',
    'Atraso entre o timestamp do evento no produtor e a gravação no banco',
    ['microservice'],
    buckets=(0.01, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 15.0, 60.0, 300.0, 900.0),
)

PAYLOAD_BYTES = Histogram(
    'atelie_audit_payload_bytes',
    'Tamanho em bytes do payload de auditoria (delta JSON + reason) por microsserviço',
    ['microservice'],
    buckets=(64, 128, 256, 512, 1024, 2048, 4096, 8192, 16384, 65536),
)

DB_WRITE_DURATION = Histogram(
    'atelie_audit_db_write_duration_seconds',
    'Duração da gravação de um log de auditoria no banco (insert + commit)',
    ['queue', 'outcome'],
    buckets=(0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0),
)

DB_QUERIES_TOTAL = Counter(
    'atelie_audit_db_queries',
    'Consultas SQL executadas pelo serviço por operação, origem e status',
    ['operation', 'source', 'status'],
)

DB_QUERY_DURATION = Histogram(
    'atelie_audit_db_query_duration_seconds',
    'Duração de execução de consultas SQL no PostgreSQL por operação e origem',
    ['operation', 'source'],
    buckets=(
        0.001,
        0.0025,
        0.005,
        0.01,
        0.025,
        0.05,
        0.1,
        0.25,
        0.5,
        1.0,
        2.5,
        5.0,
        15.0,
    ),
)

DB_SLOW_QUERIES_TOTAL = Counter(
    'atelie_audit_db_slow_queries',
    'Consultas SQL que excederam DB_SLOW_QUERY_THRESHOLD_SECONDS',
    ['operation', 'source'],
)

DB_ERRORS_TOTAL = Counter(
    'atelie_audit_db_errors',
    'Erros SQL classificados por operação, origem e classe SQLSTATE',
    ['operation', 'source', 'error_class'],
)

DB_TRANSACTIONS_TOTAL = Counter(
    'atelie_audit_db_transactions',
    'Transações finalizadas pela aplicação por origem e desfecho (commit/rollback)',
    ['source', 'outcome'],
)

DB_POOL_CHECKOUT_DURATION = Histogram(
    'atelie_audit_db_pool_checkout_duration_seconds',
    'Tempo aguardando checkout de conexão no pool do SQLAlchemy',
    buckets=(
        0.0005,
        0.001,
        0.0025,
        0.005,
        0.01,
        0.025,
        0.05,
        0.1,
        0.25,
        1.0,
        5.0,
        30.0,
    ),
)

DB_POOL_EVENTS_TOTAL = Counter(
    'atelie_audit_db_pool_events',
    'Eventos do ciclo de vida do pool de conexões do SQLAlchemy',
    ['event'],
)

ADMIN_REQUESTS_TOTAL = Counter(
    'atelie_audit_admin_requests',
    'Requisições HTTP atendidas pelo painel administrativo de auditoria (/audit)',
    ['method', 'route', 'status_class'],
)

ADMIN_REQUEST_DURATION = Histogram(
    'atelie_audit_admin_request_duration_seconds',
    'Duração das requisições HTTP do painel administrativo de auditoria (/audit)',
    ['method', 'route'],
    buckets=(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 15.0, 30.0),
)

DB_UP = Gauge(
    'atelie_audit_db_up',
    'Resultado da última verificação de conexão com o banco (1 = ok, 0 = falha)',
)

DB_PING_DURATION = Gauge(
    'atelie_audit_db_ping_duration_seconds',
    'Duração da última verificação de conexão com o banco (SELECT 1)',
)

DB_LAST_CHECK = Gauge(
    'atelie_audit_db_last_check_timestamp_seconds',
    'Instante (epoch) da última verificação de conexão com o banco',
)


def microservice_label(value: str | None) -> str:
    """Normaliza o serviço de origem para uso como label."""
    if not value:
        return 'unknown'
    cleaned = value.strip().lower()[:_MAX_LABEL_LENGTH]
    return cleaned or 'unknown'


def action_label(value: str | None) -> str:
    """Normaliza a ação auditada em domínio fechado."""
    if not value:
        return 'OTHER'
    upper = value.strip().upper()
    return upper if upper in _KNOWN_ACTIONS else 'OTHER'


def current_query_source() -> str:
    src = db_query_source_var.get()
    return src if src in _KNOWN_SOURCES else 'system'


_OP_MAP = {
    'SELECT': 'select',
    'WITH': 'select',
    'INSERT': 'insert',
    'UPDATE': 'update',
    'DELETE': 'delete',
}


def classify_sql_operation(statement: str | None) -> str:
    """Extrai a operação SQL principal sem reter texto ou parâmetros da query."""
    if not statement:
        return 'other'
    upper_prefix = statement.lstrip()[:24].upper()
    if upper_prefix.startswith('SELECT 1'):
        return 'ping'
    first_token = upper_prefix.split(None, 1)[0] if upper_prefix else ''
    return _OP_MAP.get(first_token, 'other')


_SQLSTATE_EXACT = {
    '23505': 'unique_violation',
    '23503': 'foreign_key_violation',
    '23514': 'check_violation',
    '23502': 'not_null_violation',
    '22001': 'string_truncation',
    '40P01': 'deadlock',
    '40001': 'serialization_failure',
    '57014': 'query_canceled',
}
_SQLSTATE_PREFIX = {
    '22': 'data_error',
    '23': 'integrity_error',
    '08': 'connection_error',
    '53': 'insufficient_resources',
    '57': 'operator_intervention',
}


def classify_sql_error(exc: BaseException | None) -> str:
    """Classifica erros DBAPI/SQLAlchemy em categorias fechadas por SQLSTATE."""
    if exc is None:
        return 'other'
    orig = getattr(exc, 'orig', None)
    sqlstate = (
        getattr(exc, 'sqlstate', None)
        or getattr(orig, 'sqlstate', None)
        or getattr(orig, 'pgcode', None)
    )
    if isinstance(sqlstate, str):
        mapped = _SQLSTATE_EXACT.get(sqlstate) or _SQLSTATE_PREFIX.get(sqlstate[:2])
        if mapped:
            return mapped
    name = type(exc).__name__.lower()
    for needle, label in (
        ('timeout', 'query_canceled'),
        ('operational', 'connection_error'),
        ('interface', 'connection_error'),
        ('dataerror', 'data_error'),
        ('integrity', 'integrity_error'),
    ):
        if needle in name:
            return label
    return 'other'


class DatabasePoolCollector(Collector):
    """Lê o estado do pool de conexões do SQLAlchemy a cada scrape."""

    def __init__(self, engine: AsyncEngine) -> None:
        self._engine = engine
        self._extra_engines: list[AsyncEngine] = []

    def add_engine(self, engine: AsyncEngine) -> None:
        if engine is not self._engine and engine not in self._extra_engines:
            self._extra_engines.append(engine)

    def _active_pool(self) -> Any:
        # Prioriza o último engine registrado com conexões ativas/abertas (ex.: testes).
        for eng in reversed(self._extra_engines):
            pool = eng.sync_engine.pool
            checkedin = getattr(pool, 'checkedin', None)
            checkedout = getattr(pool, 'checkedout', None)
            if (checkedin and checkedin() > 0) or (checkedout and checkedout() > 0):
                return pool
        return self._engine.sync_engine.pool

    def collect(self) -> Iterator[GaugeMetricFamily]:
        pool = self._active_pool()
        stats = {
            'size': ('Conexões permanentes configuradas no pool', 'size'),
            'checked_out': ('Conexões em uso pela aplicação', 'checkedout'),
            'checked_in': ('Conexões ociosas abertas no pool', 'checkedin'),
            'overflow': (
                'Conexões extras abertas além do tamanho base do pool',
                'overflow',
            ),
        }
        for name, (doc, method) in stats.items():
            reader = getattr(pool, method, None)
            if reader is None:
                continue
            # QueuePool.overflow() começa em -size; só o excedente interessa.
            value = max(float(reader()), 0.0)
            yield GaugeMetricFamily(f'atelie_audit_db_pool_{name}', doc, value=value)

        size = getattr(pool, 'size', None)
        max_overflow = getattr(pool, '_max_overflow', None)
        if size is not None and max_overflow is not None:
            # max_overflow == -1 significa ilimitado; reporta size nesse caso.
            eff_overflow = max(int(max_overflow), 0)
            yield GaugeMetricFamily(
                'atelie_audit_db_pool_max',
                'Máximo de conexões que o pool pode abrir (size + max_overflow)',
                value=float(size() + eff_overflow),
            )


def _attach_sqlalchemy_listeners(sync_engine: Engine) -> None:
    if getattr(sync_engine, '_atelie_obs_attached', False):
        return
    setattr(sync_engine, '_atelie_obs_attached', True)

    @event.listens_for(sync_engine, 'before_cursor_execute')
    def _before_cursor_execute(  # noqa: PLR0913
        conn: Any,
        cursor: Any,
        statement: str,
        parameters: Any,
        context: Any,
        executemany: bool,
    ) -> None:
        if context is not None:
            context._atelie_obs_start = time.perf_counter()
            context._atelie_obs_op = classify_sql_operation(statement)

    @event.listens_for(sync_engine, 'after_cursor_execute')
    def _after_cursor_execute(  # noqa: PLR0913
        conn: Any,
        cursor: Any,
        statement: str,
        parameters: Any,
        context: Any,
        executemany: bool,
    ) -> None:
        start = getattr(context, '_atelie_obs_start', None)
        operation = getattr(context, '_atelie_obs_op', None) or classify_sql_operation(
            statement
        )
        source = current_query_source()
        DB_QUERIES_TOTAL.labels(operation=operation, source=source, status='ok').inc()
        if start is not None:
            duration = time.perf_counter() - start
            DB_QUERY_DURATION.labels(operation=operation, source=source).observe(
                duration
            )
            if duration >= settings.DB_SLOW_QUERY_THRESHOLD_SECONDS:
                DB_SLOW_QUERIES_TOTAL.labels(operation=operation, source=source).inc()
                logger.warning(
                    'Consulta SQL lenta detectada no banco de auditoria',
                    extra={
                        'obs_fields': {
                            'event.domain': 'audit.db',
                            'operation': operation,
                            'source': source,
                            'duration_ms': round(duration * 1000, 2),
                        }
                    },
                )

    @event.listens_for(sync_engine, 'handle_error')
    def _handle_error(exception_context: Any) -> None:
        operation = classify_sql_operation(
            getattr(exception_context, 'statement', None)
        )
        source = current_query_source()
        err = getattr(exception_context, 'original_exception', None) or getattr(
            exception_context, 'sqlalchemy_exception', None
        )
        err_class = classify_sql_error(err)
        DB_QUERIES_TOTAL.labels(
            operation=operation, source=source, status='error'
        ).inc()
        DB_ERRORS_TOTAL.labels(
            operation=operation, source=source, error_class=err_class
        ).inc()

    @event.listens_for(sync_engine, 'commit')
    def _on_commit(conn: Any) -> None:
        DB_TRANSACTIONS_TOTAL.labels(
            source=current_query_source(), outcome='commit'
        ).inc()

    @event.listens_for(sync_engine, 'rollback')
    def _on_rollback(conn: Any) -> None:
        DB_TRANSACTIONS_TOTAL.labels(
            source=current_query_source(), outcome='rollback'
        ).inc()

    pool = sync_engine.pool
    if not getattr(pool, '_atelie_obs_pool_attached', False):
        setattr(pool, '_atelie_obs_pool_attached', True)
        pool_event_map = {
            'connect': 'connect',
            'checkout': 'checkout',
            'checkin': 'checkin',
            'reset': 'reset',
            'close': 'close',
            'soft_invalidate': 'invalidate_soft',
            'invalidate': 'invalidate_hard',
        }
        for sa_event, metric_event in pool_event_map.items():

            def _make_handler(ev_name: str):
                def _handler(*_args: Any, **_kwargs: Any) -> None:
                    DB_POOL_EVENTS_TOTAL.labels(event=ev_name).inc()

                return _handler

            event.listens_for(pool, sa_event)(_make_handler(metric_event))


@cache
def _singleton_pool_collector(primary_engine: AsyncEngine) -> DatabasePoolCollector:
    collector = DatabasePoolCollector(primary_engine)
    REGISTRY.register(collector)
    return collector


_primary_collector: DatabasePoolCollector | None = None


def register_pool_collector(engine: AsyncEngine) -> DatabasePoolCollector:
    """Registra o coletor do pool no REGISTRY (uma única vez) e anexa listeners SQL."""
    global _primary_collector  # noqa: PLW0603
    _attach_sqlalchemy_listeners(engine.sync_engine)
    if _primary_collector is None:
        _primary_collector = _singleton_pool_collector(engine)
    else:
        _primary_collector.add_engine(engine)
    return _primary_collector
