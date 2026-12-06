"""Provisiona/atualiza de forma idempotente o papel obs_monitor no PostgreSQL.

Equivalente em Python de scripts/observability/setup-obs-monitor.sql para ambientes
onde o cliente `psql` não está instalado (ex.: imagem slim do container).

Uso:
    OBS_MONITOR_PASSWORD=change-me uv run python \\
        scripts/observability/setup_obs_monitor.py
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

ROOT_DIR = Path(__file__).resolve().parents[2]
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

import psycopg  # noqa: E402
from psycopg import sql  # noqa: E402

from src.core.config import settings  # noqa: E402
from src.core.logger import setup_trigger_logger  # noqa: E402

logger = setup_trigger_logger('db.setup_obs_monitor')


def _to_psycopg_conninfo(db_url: str) -> str:
    return (
        db_url
        .replace('postgresql+psycopg_async://', 'postgresql://')
        .replace('postgresql+psycopg://', 'postgresql://')
        .replace('postgresql+asyncpg://', 'postgresql://')
    )


def ensure_obs_monitor(
    database_url: str,
    schema: str,
    password: str,
    update_password: bool = False,
) -> None:
    conninfo = _to_psycopg_conninfo(database_url)
    with psycopg.connect(conninfo, autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute('SELECT current_database()')
            db_row = cur.fetchone()
            db_name = db_row[0] if db_row else 'atelie'

            cur.execute("SELECT 1 FROM pg_roles WHERE rolname = 'obs_monitor'")
            if cur.fetchone() is None:
                cur.execute(
                    sql.SQL('CREATE ROLE obs_monitor WITH LOGIN PASSWORD {}').format(
                        sql.Literal(password)
                    )
                )
            elif update_password:
                cur.execute(
                    sql.SQL('ALTER ROLE obs_monitor WITH LOGIN PASSWORD {}').format(
                        sql.Literal(password)
                    )
                )

            cur.execute('GRANT pg_monitor TO obs_monitor')
            cur.execute(
                sql.SQL('GRANT CONNECT ON DATABASE {} TO obs_monitor').format(
                    sql.Identifier(db_name)
                )
            )
            cur.execute(
                sql.SQL('GRANT USAGE ON SCHEMA {} TO obs_monitor').format(
                    sql.Identifier(schema)
                )
            )
            cur.execute(
                sql.SQL('REVOKE ALL ON TABLE {}.audit_log FROM obs_monitor').format(
                    sql.Identifier(schema)
                )
            )

            for view_name in (
                'obs_audit_freshness',
                'obs_audit_ingestion_5m',
                'obs_audit_ingestion_lag_5m',
                'obs_audit_window_summary',
                'obs_audit_breakdown_24h',
                'alembic_version',
            ):
                cur.execute(
                    sql.SQL('GRANT SELECT ON {}.{} TO obs_monitor').format(
                        sql.Identifier(schema), sql.Identifier(view_name)
                    )
                )

            cur.execute(
                sql.SQL(
                    'GRANT SELECT ON SEQUENCE {}.audit_log_log_id_seq TO obs_monitor'
                ).format(sql.Identifier(schema))
            )

            for fn_name in (
                'obs_audit_historical_distribution',
                'obs_audit_column_profile',
                'obs_audit_statement_stats',
            ):
                cur.execute(
                    sql.SQL('REVOKE ALL ON FUNCTION {}.{}() FROM PUBLIC').format(
                        sql.Identifier(schema), sql.Identifier(fn_name)
                    )
                )
                cur.execute(
                    sql.SQL('GRANT EXECUTE ON FUNCTION {}.{}() TO obs_monitor').format(
                        sql.Identifier(schema), sql.Identifier(fn_name)
                    )
                )

            cur.execute(
                sql.SQL(
                    'ALTER ROLE obs_monitor IN DATABASE {} SET search_path = {}, public'
                ).format(sql.Identifier(db_name), sql.Identifier(schema))
            )

            cur.execute(sql.SQL('ANALYZE {}.audit_log').format(sql.Identifier(schema)))

    logger.info(
        'Papel obs_monitor e privilégios das views de observabilidade configurados',
        extra={'obs_fields': {'schema': schema}},
    )


def main() -> int:
    parser = argparse.ArgumentParser(
        description='Configura o papel obs_monitor no banco de auditoria.'
    )
    parser.add_argument('--database-url', default=settings.DATABASE_URL)
    parser.add_argument('--schema', default=settings.DATABASE_SCHEMA)
    parser.add_argument('--password', default=settings.OBS_MONITOR_PASSWORD)
    parser.add_argument(
        '--update-password',
        action='store_true',
        help='Atualiza a senha caso obs_monitor já exista no cluster.',
    )
    args = parser.parse_args()

    if not args.password:
        logger.info('OBS_MONITOR_PASSWORD vazio; provisionamento automático ignorado.')
        return 0

    try:
        ensure_obs_monitor(
            database_url=args.database_url,
            schema=args.schema,
            password=args.password,
            update_password=args.update_password,
        )
    except Exception as exc:
        logger.warning(
            f'Não foi possível provisionar obs_monitor automaticamente '
            f'({type(exc).__name__}); execute setup-obs-monitor.sql como superusuário.'
        )
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
