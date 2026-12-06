"""Métricas Prometheus do serviço de auditoria (atelie-logs).

Expostas em /metrics na porta de gerenciamento (ver server.py) e raspadas pelo
Prometheus da stack atelie-observability (job services-generic).

Regra de cardinalidade (spec de observabilidade §6.2): labels só com valores
de domínio fechado. Nunca usar log_id, user_id, entity_id ou resource_id.
"""

from functools import cache
from typing import Iterator

from prometheus_client import (
    REGISTRY,
    Counter,
    Gauge,
    Histogram,
    disable_created_metrics,
)
from prometheus_client.core import GaugeMetricFamily
from prometheus_client.registry import Collector
from sqlalchemy.ext.asyncio import AsyncEngine

# Séries *_created não são usadas pelos dashboards e só aumentam a cardinalidade.
disable_created_metrics()

# Tamanho máximo do label microservice (mesmo limite da coluna service_source).
_MAX_LABEL_LENGTH = 50

INGESTED = Counter(
    'atelie_audit_ingested',
    'Logs de auditoria confirmados no banco (stored = gravado, duplicate = já existia)',
    ['microservice', 'outcome'],
)

REJECTED = Counter(
    'atelie_audit_rejected',
    'Logs de auditoria que falharam ao gravar no banco',
    ['microservice', 'outcome'],
)

DB_WRITE_DURATION = Histogram(
    'atelie_audit_db_write_duration_seconds',
    'Duração da gravação de um log de auditoria no banco (insert + commit)',
    ['queue', 'outcome'],
    buckets=(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0),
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
    return value.strip().lower()[:_MAX_LABEL_LENGTH] or 'unknown'


class DatabasePoolCollector(Collector):
    """Lê o estado do pool de conexões do SQLAlchemy a cada scrape."""

    def __init__(self, engine: AsyncEngine) -> None:
        self._engine = engine

    def collect(self) -> Iterator[GaugeMetricFamily]:
        pool = self._engine.sync_engine.pool
        stats = {
            'size': ('Conexões permanentes configuradas no pool', 'size'),
            'checked_out': ('Conexões em uso pela aplicação', 'checkedout'),
            'checked_in': ('Conexões ociosas no pool', 'checkedin'),
            'overflow': ('Conexões extras abertas além do tamanho do pool', 'overflow'),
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
            yield GaugeMetricFamily(
                'atelie_audit_db_pool_max',
                'Máximo de conexões que o pool pode abrir (size + max_overflow)',
                value=float(size() + max(max_overflow, 0)),
            )


@cache
def register_pool_collector(engine: AsyncEngine) -> DatabasePoolCollector:
    """Registra o coletor do pool uma única vez por engine (idempotente)."""
    collector = DatabasePoolCollector(engine)
    REGISTRY.register(collector)
    return collector
