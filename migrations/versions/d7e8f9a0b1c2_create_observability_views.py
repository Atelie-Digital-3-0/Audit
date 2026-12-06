"""create observability views

Views agregadas consumidas pelo postgres-exporter da stack de observabilidade
(dashboard "Saúde do banco de auditoria"). O usuário de monitoramento recebe
SELECT apenas nestas views, nunca em audit_log: assim ele não lê payloads
(delta), user_id nem entity_id, só contagens e tempos.

As views rodam com os privilégios do dono (o usuário das migrações), por isso
o monitor não precisa de acesso à tabela. Todas as janelas filtram por
ingested_at (índice ix_audit_log_ingested_at) ou usam max() sobre colunas
indexadas, para não varrer a tabela a cada scrape.

- obs_audit_freshness: instante (epoch) do último log gravado e do último
  evento recebido; 0 quando a tabela está vazia.
- obs_audit_ingestion_5m: logs gravados nos últimos 5 minutos por serviço de
  origem e ação (labels de baixa cardinalidade).
- obs_audit_ingestion_lag_5m: atraso entre o evento (event_timestamp) e a
  gravação (ingested_at) nos últimos 5 minutos; 0 quando não há eventos.

Revision ID: d7e8f9a0b1c2
Revises: c3f1a2b4d5e6
Create Date: 2026-12-06 14:45:00.000000

"""

from typing import Sequence, Union

from alembic import op

# revision identifiers, used by Alembic.
revision: str = 'd7e8f9a0b1c2'
down_revision: Union[str, Sequence[str], None] = 'c3f1a2b4d5e6'
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    """Upgrade schema."""
    op.execute(
        """
        CREATE OR REPLACE VIEW obs_audit_freshness AS
        SELECT
            COALESCE(
                EXTRACT(EPOCH FROM (SELECT max(ingested_at) FROM audit_log)), 0
            )::float8 AS last_ingested_at_seconds,
            COALESCE(
                EXTRACT(EPOCH FROM (SELECT max(event_timestamp) FROM audit_log)), 0
            )::float8 AS last_event_at_seconds
        """
    )
    op.execute(
        """
        CREATE OR REPLACE VIEW obs_audit_ingestion_5m AS
        SELECT
            service_source,
            action,
            COUNT(*)::float8 AS events
        FROM audit_log
        WHERE ingested_at >= now() - interval '5 minutes'
        GROUP BY service_source, action
        """
    )
    op.execute(
        """
        CREATE OR REPLACE VIEW obs_audit_ingestion_lag_5m AS
        WITH recent AS (
            SELECT EXTRACT(EPOCH FROM (ingested_at - event_timestamp)) AS lag
            FROM audit_log
            WHERE ingested_at >= now() - interval '5 minutes'
        )
        SELECT
            COUNT(*)::float8 AS events,
            COALESCE(percentile_cont(0.5) WITHIN GROUP (ORDER BY lag), 0)::float8
                AS p50_seconds,
            COALESCE(percentile_cont(0.95) WITHIN GROUP (ORDER BY lag), 0)::float8
                AS p95_seconds,
            COALESCE(percentile_cont(0.99) WITHIN GROUP (ORDER BY lag), 0)::float8
                AS p99_seconds,
            COALESCE(max(lag), 0)::float8 AS max_seconds
        FROM recent
        """
    )


def downgrade() -> None:
    """Downgrade schema."""
    op.execute('DROP VIEW IF EXISTS obs_audit_ingestion_lag_5m')
    op.execute('DROP VIEW IF EXISTS obs_audit_ingestion_5m')
    op.execute('DROP VIEW IF EXISTS obs_audit_freshness')
