"""Script completo de teste do banco de dados com foco em observabilidade.

Valida conectividade, migrações, índices, views e funções de observabilidade
(obs_audit_*), privilégios mínimos do usuário obs_monitor (LGPD), métricas
Prometheus da aplicação (health, pool, queries SQL, erros SQLSTATE, lag e
ingestão/rejeição) e endpoints HTTP de gerenciamento (/health/*, /metrics).

Por padrão executa as inserções sintéticas dentro de uma transação com SAVEPOINT
e faz ROLLBACK ao final, sem executar DELETE em audit_log (preservando n_tup_del = 0
e evitando falsos positivos no alerta P1 de adulteração da trilha append-only).

Uso:
    uv run python scripts/observability/test_db_observability.py
    uv run python scripts/observability/test_db_observability.py --keep-data
    uv run python scripts/observability/test_db_observability.py \
        --database-url postgresql+psycopg://user:pass@localhost:5433/atelie
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import socket
import sys
import time
import urllib.error
import urllib.request
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from http import HTTPStatus
from pathlib import Path
from typing import Any
from urllib.parse import urlparse, urlunparse
from uuid import uuid4

ROOT_DIR = Path(__file__).resolve().parents[2]
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

import httpx  # noqa: E402
from prometheus_client import REGISTRY, generate_latest  # noqa: E402
from sqlalchemy import text  # noqa: E402
from sqlalchemy.ext.asyncio import (  # noqa: E402
    AsyncConnection,
    AsyncEngine,
    AsyncSession,
    create_async_engine,
)

from src.core.config import settings  # noqa: E402
from src.infra.messaging import broker as _broker  # noqa: E402, F401
from src.infra.messaging.events.payload import (  # noqa: E402
    ActorSchema,
    AuditLogPayload,
)
from src.infra.messaging.handlers.audit import (  # noqa: E402
    WriteOutcome,
    persist_audit_log,
)
from src.infra.observability.health import check_database  # noqa: E402
from src.infra.observability.metrics import (  # noqa: E402
    microservice_label,
    register_pool_collector,
)
from src.infra.observability.server import create_management_app  # noqa: E402

EXPECTED_ALEMBIC_HEAD = 'e8f9a0b1c2d3'
EXPECTED_INDEXES = {
    'ix_audit_log_event_id',
    'ix_audit_log_ingested_at',
    'ix_audit_log_event_timestamp',
    'ix_audit_logs_user_entity',
    'ix_audit_logs_time_service',
}
EXPECTED_VIEWS = (
    'obs_audit_freshness',
    'obs_audit_ingestion_5m',
    'obs_audit_ingestion_lag_5m',
    'obs_audit_window_summary',
    'obs_audit_breakdown_24h',
)
EXPECTED_FUNCTIONS = (
    'obs_audit_historical_distribution',
    'obs_audit_column_profile',
    'obs_audit_statement_stats',
)

SYNTHETIC_CATALOG_COUNT = 2.0
SYNTHETIC_ORDERS_COUNT = 1.0
SYNTHETIC_ACCOUNTS_SELECT_COUNT = 1.0
SYNTHETIC_TOTAL_COUNT = 4.0
MIN_EXPECTED_MAX_LAG_SECONDS = 3.0
MIN_EXPECTED_BREAKDOWN_GROUPS = 3


@dataclass
class CheckResult:
    suite: str
    name: str
    status: str  # PASS | WARN | FAIL
    detail: str


class TestRunner:
    def __init__(self) -> None:
        self.results: list[CheckResult] = []

    def record(self, suite: str, name: str, status: str, detail: str) -> None:
        self.results.append(
            CheckResult(suite=suite, name=name, status=status, detail=detail)
        )
        icon = {'PASS': '[PASS]', 'WARN': '[WARN]', 'FAIL': '[FAIL]'}[status]
        print(f'  {icon} {name}: {detail}')

    def ok(self, suite: str, name: str, detail: str) -> None:
        self.record(suite, name, 'PASS', detail)

    def warn(self, suite: str, name: str, detail: str) -> None:
        self.record(suite, name, 'WARN', detail)

    def fail(self, suite: str, name: str, detail: str) -> None:
        self.record(suite, name, 'FAIL', detail)

    def summary(self) -> int:
        passed = sum(1 for r in self.results if r.status == 'PASS')
        warned = sum(1 for r in self.results if r.status == 'WARN')
        failed = sum(1 for r in self.results if r.status == 'FAIL')
        print('\n' + '=' * 72)
        print(
            f'RESUMO: {passed} PASS | {warned} WARN | {failed} FAIL '
            f'(total: {len(self.results)})'
        )
        print('=' * 72)
        return 1 if failed > 0 else 0


def resolve_database_url(explicit_url: str | None) -> tuple[str, str]:
    """Retorna (url_efetiva, nota_resolucao) sem expor credenciais."""
    raw_url = explicit_url or settings.DATABASE_URL
    parsed = urlparse(raw_url)
    host = parsed.hostname or 'localhost'
    port = parsed.port or 5432

    try:
        socket.getaddrinfo(host, port)
        return raw_url, f'{host}:{port}/{parsed.path.lstrip("/")}'
    except OSError:
        for fallback_port in (5433, 5432):
            with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
                sock.settimeout(0.5)
                if sock.connect_ex(('127.0.0.1', fallback_port)) == 0:
                    userinfo = ''
                    if parsed.username:
                        userinfo = parsed.username
                        if parsed.password:
                            userinfo += f':{parsed.password}'
                        userinfo += '@'
                    new_netloc = f'{userinfo}127.0.0.1:{fallback_port}'
                    resolved = urlunparse(parsed._replace(netloc=new_netloc))
                    return (
                        resolved,
                        f'127.0.0.1:{fallback_port}/{parsed.path.lstrip("/")} '
                        f'(fallback de {host}:{port})',
                    )
        return raw_url, f'{host}:{port}/{parsed.path.lstrip("/")} (não resolvido)'


def metric_value(name: str, labels: dict[str, str] | None = None) -> float:
    val = REGISTRY.get_sample_value(name, labels or {})
    return float(val) if val is not None else 0.0


async def test_connectivity_and_schema(
    runner: TestRunner, engine: AsyncEngine, schema: str
) -> bool:
    print('\n[1/5] Conectividade, Schema, Migrações e Índices')
    suite = 'schema'
    try:
        async with engine.connect() as conn:
            ver = (await conn.execute(text('SELECT version()'))).scalar_one()
            runner.ok(suite, 'Conexão PostgreSQL', ver.split(',')[0])

            schema_exists = (
                await conn.execute(
                    text(
                        'SELECT EXISTS(SELECT 1 FROM information_schema.schemata '
                        'WHERE schema_name = :schema)'
                    ),
                    {'schema': schema},
                )
            ).scalar_one()
            if not schema_exists:
                runner.fail(
                    suite, 'Schema de auditoria', f'Schema {schema!r} não existe'
                )
                return False
            runner.ok(suite, 'Schema de auditoria', f'Schema {schema!r} presente')

            alembic_exists = (
                await conn.execute(
                    text('SELECT to_regclass(:tbl) IS NOT NULL'),
                    {'tbl': f'{schema}.alembic_version'},
                )
            ).scalar_one()
            if not alembic_exists:
                runner.fail(
                    suite,
                    'Migração Alembic',
                    f'Tabela {schema}.alembic_version não encontrada',
                )
                return False

            alembic_ver = (
                await conn.execute(
                    text(f'SELECT version_num FROM "{schema}".alembic_version LIMIT 1')
                )
            ).scalar_one_or_none()
            if alembic_ver == EXPECTED_ALEMBIC_HEAD:
                runner.ok(suite, 'Migração Alembic', f'Head atual: {alembic_ver}')
            elif alembic_ver:
                runner.warn(
                    suite,
                    'Migração Alembic',
                    f'Versão {alembic_ver} (esperado {EXPECTED_ALEMBIC_HEAD})',
                )
            else:
                runner.fail(suite, 'Migração Alembic', 'Tabela alembic_version vazia')

            invalid_idx = (
                (
                    await conn.execute(
                        text(
                            'SELECT ci.relname '
                            'FROM pg_index i '
                            'JOIN pg_class ct ON ct.oid = i.indrelid '
                            'JOIN pg_class ci ON ci.oid = i.indexrelid '
                            'JOIN pg_namespace n ON n.oid = ct.relnamespace '
                            'WHERE n.nspname = :schema AND ct.relname = :table '
                            '  AND NOT i.indisvalid'
                        ),
                        {'schema': schema, 'table': 'audit_log'},
                    )
                )
                .scalars()
                .all()
            )
            if invalid_idx:
                runner.fail(
                    suite,
                    'Validade dos índices',
                    f'Índices INVALID detectados: {invalid_idx}',
                )
            else:
                runner.ok(
                    suite, 'Validade dos índices', 'Todos os índices indisvalid=true'
                )

            indexes = set(
                (
                    await conn.execute(
                        text(
                            'SELECT indexname FROM pg_indexes '
                            'WHERE schemaname = :schema AND tablename = :table'
                        ),
                        {'schema': schema, 'table': 'audit_log'},
                    )
                )
                .scalars()
                .all()
            )
            missing_idx = EXPECTED_INDEXES - indexes
            if missing_idx:
                runner.fail(
                    suite,
                    'Índices de audit_log',
                    f'Ausentes: {sorted(missing_idx)}',
                )
            else:
                runner.ok(
                    suite,
                    'Índices de audit_log',
                    f'{len(indexes)} índices ({len(EXPECTED_INDEXES)} obrigatórios)',
                )
        return True
    except Exception as exc:
        runner.fail(suite, 'Conexão PostgreSQL', f'{type(exc).__name__}: {exc}')
        return False


async def _verify_views_and_functions_exist(
    runner: TestRunner, engine: AsyncEngine, schema: str
) -> bool:
    async with engine.connect() as conn:
        existing_views = set(
            (
                await conn.execute(
                    text(
                        'SELECT table_name FROM information_schema.views '
                        'WHERE table_schema = :schema'
                    ),
                    {'schema': schema},
                )
            )
            .scalars()
            .all()
        )
        existing_funcs = set(
            (
                await conn.execute(
                    text(
                        'SELECT p.proname FROM pg_proc p '
                        'JOIN pg_namespace n ON n.oid = p.pronamespace '
                        'WHERE n.nspname = :schema'
                    ),
                    {'schema': schema},
                )
            )
            .scalars()
            .all()
        )
    for view in EXPECTED_VIEWS:
        if view in existing_views:
            runner.ok('views', f'View {view}', 'Presente')
        else:
            runner.fail('views', f'View {view}', 'Não encontrada')
    for fn in EXPECTED_FUNCTIONS:
        if fn in existing_funcs:
            runner.ok('views', f'Função {fn}()', 'Presente')
        else:
            runner.fail('views', f'Função {fn}()', 'Não encontrada')
    return set(EXPECTED_VIEWS).issubset(existing_views) and set(
        EXPECTED_FUNCTIONS
    ).issubset(existing_funcs)


async def _run_synthetic_ingestion(  # noqa: PLR0912
    runner: TestRunner, session: AsyncSession, run_id: str
) -> None:
    suite = 'metrics'
    svc_catalog = microservice_label('obs-test-catalog')
    svc_orders = microservice_label('obs-test-orders')
    base_stored = metric_value(
        'atelie_audit_ingested_total',
        {'microservice': svc_catalog, 'outcome': WriteOutcome.STORED},
    )
    base_dup = metric_value(
        'atelie_audit_ingested_total',
        {'microservice': svc_catalog, 'outcome': WriteOutcome.DUPLICATE},
    )
    base_rejected = metric_value(
        'atelie_audit_rejected_total',
        {'microservice': svc_orders, 'outcome': WriteOutcome.DATA_ERROR},
    )
    base_hist = metric_value(
        'atelie_audit_db_write_duration_seconds_count',
        {'queue': 'main', 'outcome': WriteOutcome.STORED},
    )
    base_sql_err = metric_value(
        'atelie_audit_db_errors_total',
        {
            'operation': 'insert',
            'source': 'consumer_main',
            'error_class': 'string_truncation',
        },
    )

    now = datetime.now(timezone.utc)
    synthetic_events = [
        AuditLogPayload(
            log_id=f'{run_id}-1',
            timestamp=now - timedelta(seconds=0.2),
            microservice='obs-test-catalog',
            actor=ActorSchema(user_id='obs-user-1'),
            action='UPDATE',
            resource='ProductVariation',
            resource_id=uuid4(),
            changes={'stock': {'old': 10, 'new': 9}},
            reason='Teste de observabilidade (lag baixo)',
        ),
        AuditLogPayload(
            log_id=f'{run_id}-2',
            timestamp=now - timedelta(seconds=1.5),
            microservice='obs-test-catalog',
            actor=ActorSchema(user_id='obs-user-2'),
            action='UPDATE',
            resource='ProductVariation',
            resource_id=uuid4(),
            changes={'price': {'old': 50.0, 'new': 55.0}},
            reason='Teste de observabilidade (lag médio)',
        ),
        AuditLogPayload(
            log_id=f'{run_id}-3',
            timestamp=now - timedelta(seconds=3.2),
            microservice='obs-test-orders',
            actor=ActorSchema(user_id='obs-user-3'),
            action='INSERT',
            resource='Order',
            resource_id=uuid4(),
            changes={'status': 'PENDING'},
            reason='Teste de observabilidade (lag alto)',
        ),
        AuditLogPayload(
            log_id=f'{run_id}-4',
            timestamp=now - timedelta(seconds=0.5),
            microservice='obs-test-accounts',
            actor=ActorSchema(user_id='obs-user-4'),
            action='SELECT',
            resource='Wallet',
            resource_id=uuid4(),
            changes={'accessed': True},
            reason='Teste de auditoria de leitura sensível',
        ),
    ]

    for payload in synthetic_events:
        outcome = await persist_audit_log(payload, session, queue='main')
        if outcome != WriteOutcome.STORED:
            runner.fail(
                suite,
                f'Ingestão {payload.log_id}',
                f'Esperado stored, obtido {outcome}',
            )

    dup_outcome = await persist_audit_log(synthetic_events[0], session, queue='main')
    if dup_outcome == WriteOutcome.DUPLICATE:
        runner.ok(
            suite,
            'Detecção de duplicidade',
            f'{synthetic_events[0].log_id} -> outcome=duplicate',
        )
    else:
        runner.fail(
            suite,
            'Detecção de duplicidade',
            f'Esperado duplicate, obtido {dup_outcome}',
        )

    bad_payload = AuditLogPayload(
        log_id=f'{run_id}-err',
        timestamp=now,
        microservice='obs-test-orders',
        actor=ActorSchema(user_id='obs-user-err'),
        action='ACTION_LONGER_THAN_TWENTY_CHARS',
        resource='Order',
        resource_id=uuid4(),
        changes={'test': True},
        reason='Teste de métrica de rejeição',
    )
    err_outcome = await persist_audit_log(bad_payload, session, queue='main')
    if err_outcome == WriteOutcome.DATA_ERROR:
        runner.ok(
            suite,
            'Classificação de erro SQL (DataError)',
            'Payload truncado contabilizado como outcome=data_error',
        )
    else:
        runner.fail(
            suite,
            'Classificação de erro SQL (DataError)',
            f'Esperado data_error, obtido {err_outcome}',
        )

    delta_stored = (
        metric_value(
            'atelie_audit_ingested_total',
            {'microservice': svc_catalog, 'outcome': WriteOutcome.STORED},
        )
        - base_stored
    )
    delta_dup = (
        metric_value(
            'atelie_audit_ingested_total',
            {'microservice': svc_catalog, 'outcome': WriteOutcome.DUPLICATE},
        )
        - base_dup
    )
    if delta_stored == SYNTHETIC_CATALOG_COUNT and delta_dup == 1.0:
        runner.ok(
            suite,
            'Métrica atelie_audit_ingested_total',
            'stored=+2, duplicate=+1 (catalog)',
        )
    else:
        runner.fail(
            suite,
            'Métrica atelie_audit_ingested_total',
            f'Delta inesperado: stored={delta_stored}, dup={delta_dup}',
        )

    delta_rejected = (
        metric_value(
            'atelie_audit_rejected_total',
            {'microservice': svc_orders, 'outcome': WriteOutcome.DATA_ERROR},
        )
        - base_rejected
    )
    if delta_rejected == SYNTHETIC_ORDERS_COUNT:
        runner.ok(
            suite,
            'Métrica atelie_audit_rejected_total',
            'data_error=+1 na fila principal (orders)',
        )
    else:
        runner.fail(
            suite,
            'Métrica atelie_audit_rejected_total',
            f'Delta inesperado: {delta_rejected}',
        )

    delta_sql_err = (
        metric_value(
            'atelie_audit_db_errors_total',
            {
                'operation': 'insert',
                'source': 'consumer_main',
                'error_class': 'string_truncation',
            },
        )
        - base_sql_err
    )
    if delta_sql_err >= 1.0:
        runner.ok(
            suite,
            'Métrica SQLSTATE atelie_audit_db_errors_total',
            f'string_truncation=+{int(delta_sql_err)}',
        )
    else:
        runner.fail(
            suite,
            'Métrica SQLSTATE atelie_audit_db_errors_total',
            f'Delta inesperado: {delta_sql_err}',
        )

    delta_hist = (
        metric_value(
            'atelie_audit_db_write_duration_seconds_count',
            {'queue': 'main', 'outcome': WriteOutcome.STORED},
        )
        - base_hist
    )
    if delta_hist == SYNTHETIC_TOTAL_COUNT:
        runner.ok(
            suite,
            'Histograma atelie_audit_db_write_duration_seconds',
            f'count=+{int(SYNTHETIC_TOTAL_COUNT)} gravações medidas',
        )
    else:
        runner.fail(
            suite,
            'Histograma atelie_audit_db_write_duration_seconds',
            f'Delta inesperado: {delta_hist}',
        )


async def _verify_view_queries(runner: TestRunner, conn: AsyncConnection) -> None:
    suite = 'views'
    fresh = (
        (await conn.execute(text('SELECT * FROM obs_audit_freshness'))).mappings().one()
    )
    if (
        fresh['last_ingested_at_seconds'] > 0
        and fresh['first_ingested_at_seconds'] > 0
        and fresh['last_log_id'] > 0
    ):
        runner.ok(
            suite,
            'Consulta obs_audit_freshness',
            f'last_ingested={fresh["last_ingested_at_seconds"]:.2f}, '
            f'last_log_id={int(fresh["last_log_id"])}',
        )
    else:
        runner.fail(
            suite,
            'Consulta obs_audit_freshness',
            f'Valores inválidos após inserção: {dict(fresh)}',
        )

    ing_rows = (
        (
            await conn.execute(
                text(
                    'SELECT service_source, action, events '
                    'FROM obs_audit_ingestion_5m '
                    "WHERE service_source LIKE 'obs-test-%' "
                    'ORDER BY service_source, action'
                )
            )
        )
        .mappings()
        .all()
    )
    counts = {(r['service_source'], r['action']): r['events'] for r in ing_rows}
    if (
        counts.get(('obs-test-catalog', 'UPDATE'), 0) >= SYNTHETIC_CATALOG_COUNT
        and counts.get(('obs-test-orders', 'INSERT'), 0) >= SYNTHETIC_ORDERS_COUNT
        and counts.get(('obs-test-accounts', 'SELECT'), 0)
        >= SYNTHETIC_ACCOUNTS_SELECT_COUNT
    ):
        runner.ok(
            suite,
            'Consulta obs_audit_ingestion_5m',
            f'Agregação 5m OK: {dict(counts)}',
        )
    else:
        runner.fail(
            suite,
            'Consulta obs_audit_ingestion_5m',
            f'Contagens inesperadas: {dict(counts)}',
        )

    lag = (
        (await conn.execute(text('SELECT * FROM obs_audit_ingestion_lag_5m')))
        .mappings()
        .one()
    )
    ordered_pct = (
        lag['min_seconds']
        <= lag['p50_seconds']
        <= lag['p95_seconds']
        <= lag['p99_seconds']
        <= lag['max_seconds']
    )
    if (
        lag['events'] >= SYNTHETIC_TOTAL_COUNT
        and ordered_pct
        and lag['max_seconds'] >= MIN_EXPECTED_MAX_LAG_SECONDS
    ):
        runner.ok(
            suite,
            'Consulta obs_audit_ingestion_lag_5m',
            f'events={int(lag["events"])}, p50={lag["p50_seconds"]:.3f}s, '
            f'p95={lag["p95_seconds"]:.3f}s, max={lag["max_seconds"]:.3f}s',
        )
    else:
        runner.fail(
            suite,
            'Consulta obs_audit_ingestion_lag_5m',
            f'Percentis inválidos: {dict(lag)}',
        )

    win = (
        (await conn.execute(text('SELECT * FROM obs_audit_window_summary')))
        .mappings()
        .one()
    )
    if (
        win['events_24h'] >= SYNTHETIC_TOTAL_COUNT
        and win['sensitive_select_24h'] >= SYNTHETIC_ACCOUNTS_SELECT_COUNT
        and win['avg_delta_bytes_1h'] > 0
    ):
        runner.ok(
            suite,
            'Consulta obs_audit_window_summary',
            f'events_24h={int(win["events_24h"])}, '
            f'select_24h={int(win["sensitive_select_24h"])}, '
            f'avg_delta={win["avg_delta_bytes_1h"]:.1f}B',
        )
    else:
        runner.fail(
            suite,
            'Consulta obs_audit_window_summary',
            f'Resumo inesperado: {dict(win)}',
        )

    bdown = (
        (
            await conn.execute(
                text(
                    'SELECT service_source, entity_type, action, events_24h '
                    'FROM obs_audit_breakdown_24h '
                    "WHERE service_source LIKE 'obs-test-%'"
                )
            )
        )
        .mappings()
        .all()
    )
    if len(bdown) >= MIN_EXPECTED_BREAKDOWN_GROUPS:
        runner.ok(
            suite,
            'Consulta obs_audit_breakdown_24h',
            f'{len(bdown)} combinações (service_source, entity_type, action) listadas',
        )
    else:
        runner.fail(
            suite,
            'Consulta obs_audit_breakdown_24h',
            f'Esperado >=3 linhas, obtido {len(bdown)}',
        )

    hist = (
        (await conn.execute(text('SELECT * FROM obs_audit_historical_distribution()')))
        .mappings()
        .all()
    )
    if len(hist) > 0:
        runner.ok(
            suite,
            'Função obs_audit_historical_distribution()',
            f'{len(hist)} buckets históricos retornados',
        )
    else:
        runner.fail(
            suite,
            'Função obs_audit_historical_distribution()',
            'Nenhum bucket retornado com linhas presentes',
        )

    await conn.execute(text('SELECT * FROM obs_audit_column_profile()'))
    await conn.execute(text('SELECT * FROM obs_audit_statement_stats()'))
    runner.ok(
        suite,
        'Funções obs_audit_column_profile() e obs_audit_statement_stats()',
        'Executadas sem erro',
    )

    plan_raw = (
        await conn.execute(
            text('EXPLAIN (FORMAT JSON) SELECT * FROM obs_audit_freshness')
        )
    ).scalar_one()
    runner.ok(
        suite,
        'Plano de execução obs_audit_freshness',
        f'EXPLAIN gerado ({len(json.dumps(plan_raw))} bytes)',
    )


async def test_observability_views_and_metrics(
    runner: TestRunner,
    engine: AsyncEngine,
    schema: str,
    run_id: str,
    keep_data: bool,
) -> None:
    print('\n[2/5] Views, Funções de Observabilidade e Métricas de Ingestão')
    if not await _verify_views_and_functions_exist(runner, engine, schema):
        return

    register_pool_collector(engine)

    if keep_data:
        async with engine.connect() as conn:
            async with AsyncSession(bind=conn, expire_on_commit=False) as session:
                await _run_synthetic_ingestion(runner, session, run_id)
                await _verify_view_queries(runner, conn)
        print(f'  [KEEP] Registros sintéticos mantidos ({run_id}-*)')
        return

    # Transação externa revertida ao final: usa SAVEPOINT em cada commit de
    # persist_audit_log para nunca executar DELETE em audit_log (n_tup_del = 0).
    async with engine.connect() as conn:
        outer_tx = await conn.begin()
        try:
            async with AsyncSession(
                bind=conn,
                expire_on_commit=False,
                join_transaction_mode='create_savepoint',
            ) as session:
                await _run_synthetic_ingestion(runner, session, run_id)
                await _verify_view_queries(runner, conn)
        finally:
            await outer_tx.rollback()
            print(
                f'  [CLEANUP] Rollback de transação concluído sem DELETE ({run_id}-*)'
            )


async def test_obs_monitor_privileges(  # noqa: PLR0912, PLR0915
    runner: TestRunner,
    engine: AsyncEngine,
    db_url: str,
    schema: str,
    obs_password: str | None,
) -> None:
    print('\n[3/5] Segurança e Privilégios do Papel obs_monitor')
    suite = 'obs_monitor'

    async with engine.connect() as conn:
        role_exists = (
            await conn.execute(
                text(
                    'SELECT EXISTS('
                    "SELECT 1 FROM pg_roles WHERE rolname = 'obs_monitor')"
                )
            )
        ).scalar_one()

        if not role_exists:
            runner.warn(
                suite,
                'Papel obs_monitor',
                'Não existe (rode scripts/observability/setup-obs-monitor.sql)',
            )
            return

        runner.ok(suite, 'Papel obs_monitor', 'Papel encontrado no cluster')

        has_pg_monitor = (
            await conn.execute(
                text("SELECT pg_has_role('obs_monitor', 'pg_monitor', 'MEMBER')")
            )
        ).scalar_one()
        if has_pg_monitor:
            runner.ok(suite, 'Role pg_monitor', 'obs_monitor é membro de pg_monitor')
        else:
            runner.fail(suite, 'Role pg_monitor', 'obs_monitor NÃO tem pg_monitor')

        can_read_audit_log = (
            await conn.execute(
                text("SELECT has_table_privilege('obs_monitor', :tbl, 'SELECT')"),
                {'tbl': f'{schema}.audit_log'},
            )
        ).scalar_one()
        if not can_read_audit_log:
            runner.ok(
                suite,
                'Bloqueio em audit_log',
                'obs_monitor NÃO pode ler dados sensíveis (audit_log)',
            )
        else:
            runner.fail(
                suite,
                'Bloqueio em audit_log',
                'FALHA DE SEGURANÇA: obs_monitor tem SELECT em audit_log!',
            )

        for rel in (*EXPECTED_VIEWS, 'alembic_version'):
            exists = (
                await conn.execute(
                    text('SELECT to_regclass(:rel) IS NOT NULL'),
                    {'rel': f'{schema}.{rel}'},
                )
            ).scalar_one()
            if not exists:
                runner.fail(suite, f'SELECT em {rel}', 'Relação ausente no schema')
                continue
            can_read = (
                await conn.execute(
                    text("SELECT has_table_privilege('obs_monitor', :rel, 'SELECT')"),
                    {'rel': f'{schema}.{rel}'},
                )
            ).scalar_one()
            if can_read:
                runner.ok(suite, f'SELECT em {rel}', 'Permitido para obs_monitor')
            else:
                runner.fail(suite, f'SELECT em {rel}', 'Negado para obs_monitor')

        can_read_seq = (
            await conn.execute(
                text("SELECT has_sequence_privilege('obs_monitor', :seq, 'SELECT')"),
                {'seq': f'{schema}.audit_log_log_id_seq'},
            )
        ).scalar_one()
        if can_read_seq:
            runner.ok(
                suite,
                'SELECT em audit_log_log_id_seq',
                'Permitido para monitorar exaustão de int4',
            )
        else:
            runner.fail(
                suite, 'SELECT em audit_log_log_id_seq', 'Negado para obs_monitor'
            )

        for fn in EXPECTED_FUNCTIONS:
            can_exec = (
                await conn.execute(
                    text(
                        "SELECT has_function_privilege('obs_monitor', :sig, 'EXECUTE')"
                    ),
                    {'sig': f'{schema}.{fn}()'},
                )
            ).scalar_one()
            if can_exec:
                runner.ok(suite, f'EXECUTE em {fn}()', 'Permitido para obs_monitor')
            else:
                runner.fail(suite, f'EXECUTE em {fn}()', 'Negado para obs_monitor')

    if obs_password:
        parsed = urlparse(db_url)
        host = parsed.hostname or '127.0.0.1'
        port = parsed.port or 5432
        db_name = parsed.path.lstrip('/')
        mon_url = (
            f'postgresql+psycopg://obs_monitor:{obs_password}@{host}:{port}/{db_name}'
        )
        mon_engine = create_async_engine(mon_url)
        try:
            async with mon_engine.connect() as mconn:
                await mconn.execute(text('SELECT * FROM obs_audit_freshness'))
                await mconn.execute(text('SELECT * FROM obs_audit_window_summary'))
                await mconn.execute(
                    text('SELECT * FROM obs_audit_historical_distribution()')
                )
                runner.ok(
                    suite,
                    'Conexão real obs_monitor',
                    'Leitura de views e funções via search_path bem-sucedida',
                )
                try:
                    await mconn.execute(
                        text(f'SELECT 1 FROM "{schema}".audit_log LIMIT 1')
                    )
                    runner.fail(
                        suite,
                        'Teste negativo audit_log',
                        'obs_monitor conseguiu consultar audit_log!',
                    )
                except Exception as exc:
                    runner.ok(
                        suite,
                        'Teste negativo audit_log',
                        f'Bloqueado como esperado ({type(exc).__name__})',
                    )
        finally:
            await mon_engine.dispose()


async def test_health_and_pool_metrics(runner: TestRunner, engine: AsyncEngine) -> None:
    print('\n[4/5] Healthcheck, Pool SQLAlchemy e Endpoints HTTP (/metrics)')
    suite = 'app_obs'

    register_pool_collector(engine)
    check = await check_database(engine, timeout=settings.HEALTH_DB_TIMEOUT_SECONDS)
    if check.ok:
        runner.ok(
            suite,
            'check_database (SELECT 1)',
            f'UP em {check.duration_seconds * 1000:.2f} ms',
        )
    else:
        runner.fail(suite, 'check_database (SELECT 1)', f'DOWN: {check.error}')

    db_up = metric_value('atelie_audit_db_up')
    db_ping = metric_value('atelie_audit_db_ping_duration_seconds')
    db_last = metric_value('atelie_audit_db_last_check_timestamp_seconds')
    if db_up == 1.0 and db_ping > 0 and db_last > 0:
        runner.ok(
            suite,
            'Gauges atelie_audit_db_*',
            f'up={db_up}, ping={db_ping * 1000:.2f}ms',
        )
    else:
        runner.fail(
            suite,
            'Gauges atelie_audit_db_*',
            f'Valores inválidos: up={db_up}, ping={db_ping}, last={db_last}',
        )

    payload_text = generate_latest().decode('utf-8')
    required_metrics = [
        'atelie_audit_db_pool_size',
        'atelie_audit_db_pool_checked_out',
        'atelie_audit_db_pool_checked_in',
        'atelie_audit_db_pool_overflow',
        'atelie_audit_db_pool_max',
        'atelie_audit_db_pool_checkout_duration_seconds',
        'atelie_audit_db_pool_events_total',
        'atelie_audit_db_queries_total',
        'atelie_audit_db_query_duration_seconds',
        'atelie_audit_db_transactions_total',
        'atelie_audit_messages_total',
        'atelie_audit_event_lag_seconds',
        'atelie_audit_payload_bytes',
    ]
    missing = [m for m in required_metrics if m not in payload_text]
    if not missing:
        runner.ok(
            suite,
            'Catálogo de métricas Prometheus',
            f'Todas as {len(required_metrics)} famílias de métricas exportadas',
        )
    else:
        runner.fail(
            suite,
            'Catálogo de métricas Prometheus',
            f'Ausentes: {missing}',
        )

    app = create_management_app(engine)
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(
        transport=transport, base_url='http://testserver'
    ) as client:
        live = await client.get('/health/liveness')
        if live.status_code == HTTPStatus.OK and live.json().get('status') == 'UP':
            runner.ok(suite, 'GET /health/liveness', '200 {"status": "UP"}')
        else:
            runner.fail(
                suite, 'GET /health/liveness', f'{live.status_code} {live.text}'
            )

        ready = await client.get('/health/readiness')
        if ready.status_code == HTTPStatus.OK and ready.json().get('status') == 'UP':
            duration_ms = ready.json()['components']['database']['duration_ms']
            runner.ok(suite, 'GET /health/readiness', f'200 UP ({duration_ms} ms)')
        else:
            runner.fail(
                suite, 'GET /health/readiness', f'{ready.status_code} {ready.text}'
            )

        metrics_resp = await client.get('/metrics')
        if (
            metrics_resp.status_code == HTTPStatus.OK
            and 'atelie_audit_db_up' in metrics_resp.text
            and 'atelie_audit_db_query_duration_seconds' in metrics_resp.text
        ):
            runner.ok(
                suite,
                'GET /metrics',
                f'200 OK ({len(metrics_resp.text)} bytes Prometheus)',
            )
        else:
            runner.fail(suite, 'GET /metrics', f'Status {metrics_resp.status_code}')


def check_local_prometheus(runner: TestRunner) -> None:
    print('\n[5/5] Integração com Prometheus local (se ativo)')
    suite = 'prometheus'
    url = 'http://127.0.0.1:9090/api/v1/targets'
    try:
        with urllib.request.urlopen(url, timeout=2.0) as resp:
            data: dict[str, Any] = json.loads(resp.read().decode('utf-8'))
        targets = data.get('data', {}).get('activeTargets', [])
        audit_targets = [
            t
            for t in targets
            if 'audit' in json.dumps(t.get('labels', {})).lower()
            or 'atelie-logs' in json.dumps(t.get('labels', {})).lower()
        ]
        if not audit_targets:
            runner.warn(
                suite,
                'Targets de auditoria no Prometheus',
                f'Prometheus ativo ({len(targets)} targets), mas nenhum target '
                'de auditoria/atelie-logs ativo no momento',
            )
            return
        for t in audit_targets:
            job = t.get('labels', {}).get('job', '?')
            health = t.get('health', '?')
            if health == 'up':
                runner.ok(suite, f'Target Prometheus ({job})', f'health={health}')
            else:
                runner.warn(
                    suite,
                    f'Target Prometheus ({job})',
                    f'health={health} ({t.get("lastError", "")})',
                )
    except (urllib.error.URLError, TimeoutError, OSError) as exc:
        runner.warn(
            suite,
            'Prometheus local (127.0.0.1:9090)',
            f'Indisponível para consulta: {exc}',
        )


async def async_main(args: argparse.Namespace) -> int:
    db_url, db_label = resolve_database_url(args.database_url)
    schema = args.schema or settings.DATABASE_SCHEMA
    run_id = f'obs-test-{int(time.time())}-{uuid4().hex[:6]}'

    print('=' * 72)
    print('TESTE DE BANCO DE DADOS - FOCO EM OBSERVABILIDADE')
    print(f'Alvo:   {db_label}')
    print(f'Schema: {schema}')
    print(f'Run ID: {run_id}')
    print('=' * 72)

    engine = create_async_engine(
        db_url,
        connect_args={
            'application_name': 'atelie-logs-obs-test',
            'options': f'-c search_path={schema}',
        },
    )
    runner = TestRunner()
    try:
        connected = await test_connectivity_and_schema(runner, engine, schema)
        if connected:
            await test_observability_views_and_metrics(
                runner, engine, schema, run_id, args.keep_data
            )
            await test_obs_monitor_privileges(
                runner,
                engine,
                db_url,
                schema,
                args.obs_password or os.environ.get('OBS_MONITOR_PASSWORD'),
            )
            await test_health_and_pool_metrics(runner, engine)
        check_local_prometheus(runner)
    finally:
        await engine.dispose()

    return runner.summary()


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description='Testa banco de dados e observabilidade do serviço de auditoria.'
    )
    parser.add_argument('--database-url', help='Sobrescreve DATABASE_URL do .env')
    parser.add_argument('--schema', help='Sobrescreve DATABASE_SCHEMA do .env')
    parser.add_argument(
        '--obs-password',
        help=(
            'Senha do usuário obs_monitor para testar conexão real '
            '(ou use OBS_MONITOR_PASSWORD)'
        ),
    )
    parser.add_argument(
        '--keep-data',
        action='store_true',
        help='Mantém os registros sintéticos inseridos no banco após o teste',
    )
    return parser.parse_args()


if __name__ == '__main__':
    raise SystemExit(asyncio.run(async_main(parse_args())))
