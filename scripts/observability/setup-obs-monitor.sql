-- Usuário somente leitura do postgres-exporter da stack de observabilidade
-- (atelie-observability, serviço postgres-exporter-audit) no banco de auditoria.
--
-- Rode como superusuário (ou dono do banco) DEPOIS de "alembic upgrade head",
-- conectado ao banco de auditoria:
--
--   psql "postgresql://<admin>@<host>:5432/<banco-auditoria>" \
--     -v obs_password='<senha-forte>' \
--     -v audit_schema='<DATABASE_SCHEMA>' \
--     -f scripts/observability/setup-obs-monitor.sql
--
-- Idempotente: pode ser executado novamente após novas migrações. Se o papel
-- obs_monitor já existir no cluster (ex.: banco compartilhado com o atelie-core),
-- a senha atual é mantida.
--
-- Privilégios concedidos (mínimos):
--   * pg_monitor: estatísticas do Postgres (pg_stat_*, tamanhos, locks).
--   * CONNECT no banco e USAGE no schema da auditoria.
--   * SELECT apenas nas views obs_audit_* e em alembic_version. Nada em
--     audit_log: o monitor nunca lê delta, user_id ou entity_id.

\set ON_ERROR_STOP on

SELECT format('CREATE ROLE obs_monitor WITH LOGIN PASSWORD %L', :'obs_password')
WHERE NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'obs_monitor')
\gexec

GRANT pg_monitor TO obs_monitor;

SELECT format('GRANT CONNECT ON DATABASE %I TO obs_monitor', current_database())
\gexec

SELECT format('GRANT USAGE ON SCHEMA %I TO obs_monitor', :'audit_schema')
\gexec

SELECT format(
    'GRANT SELECT ON %I.obs_audit_freshness, %I.obs_audit_ingestion_5m, '
    '%I.obs_audit_ingestion_lag_5m, %I.alembic_version TO obs_monitor',
    :'audit_schema', :'audit_schema', :'audit_schema', :'audit_schema'
)
\gexec

-- As queries do exporter usam nomes sem schema; o search_path vale só neste banco.
SELECT format(
    'ALTER ROLE obs_monitor IN DATABASE %I SET search_path = %I, public',
    current_database(), :'audit_schema'
)
\gexec

-- Conferência: o monitor não pode ler a tabela de auditoria.
SELECT
    has_table_privilege('obs_monitor', format('%I.audit_log', :'audit_schema'), 'SELECT')
        AS monitor_le_audit_log,
    has_table_privilege(
        'obs_monitor', format('%I.obs_audit_freshness', :'audit_schema'), 'SELECT'
    ) AS monitor_le_views;
