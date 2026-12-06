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
-- Privilégios concedidos (mínimos, LGPD-safe):
--   * pg_monitor: estatísticas do Postgres (pg_stat_*, tamanhos, locks).
--   * CONNECT no banco e USAGE no schema da auditoria.
--   * SELECT apenas nas views agregadas obs_audit_*, em alembic_version e na
--     sequence audit_log_log_id_seq (para monitorar exaustão de int4).
--   * EXECUTE nas funções agregadas obs_audit_*() (distribuição via pg_stats e
--     pg_stat_statements sem expor SQL bruto nem dados de linhas).
--   * NENHUM acesso a audit_log: o monitor nunca lê delta, user_id ou entity_id.

\set ON_ERROR_STOP on

SELECT format('CREATE ROLE obs_monitor WITH LOGIN PASSWORD %L', :'obs_password')
WHERE NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'obs_monitor')
\gexec

GRANT pg_monitor TO obs_monitor;

SELECT format('GRANT CONNECT ON DATABASE %I TO obs_monitor', current_database())
\gexec

SELECT format('GRANT USAGE ON SCHEMA %I TO obs_monitor', :'audit_schema')
\gexec

SELECT format('REVOKE ALL ON TABLE %I.audit_log FROM obs_monitor', :'audit_schema')
\gexec

SELECT format(
    'GRANT SELECT ON '
    '%I.obs_audit_freshness, '
    '%I.obs_audit_ingestion_5m, '
    '%I.obs_audit_ingestion_lag_5m, '
    '%I.obs_audit_window_summary, '
    '%I.obs_audit_breakdown_24h, '
    '%I.alembic_version '
    'TO obs_monitor',
    :'audit_schema', :'audit_schema', :'audit_schema',
    :'audit_schema', :'audit_schema', :'audit_schema'
)
\gexec

SELECT format(
    'GRANT SELECT ON SEQUENCE %I.audit_log_log_id_seq TO obs_monitor',
    :'audit_schema'
)
\gexec

SELECT format(
    'REVOKE ALL ON FUNCTION '
    '%I.obs_audit_historical_distribution(), '
    '%I.obs_audit_column_profile(), '
    '%I.obs_audit_statement_stats() FROM PUBLIC',
    :'audit_schema', :'audit_schema', :'audit_schema'
)
\gexec

SELECT format(
    'GRANT EXECUTE ON FUNCTION '
    '%I.obs_audit_historical_distribution(), '
    '%I.obs_audit_column_profile(), '
    '%I.obs_audit_statement_stats() TO obs_monitor',
    :'audit_schema', :'audit_schema', :'audit_schema'
)
\gexec

-- As queries do exporter usam nomes sem schema; o search_path vale só neste banco.
SELECT format(
    'ALTER ROLE obs_monitor IN DATABASE %I SET search_path = %I, public',
    current_database(), :'audit_schema'
)
\gexec

-- Inicializa reltuples e pg_stats para que estimativas de linhas e distribuição
-- histórica fiquem precisas imediatamente após o provisionamento.
SELECT format('ANALYZE %I.audit_log', :'audit_schema')
\gexec

-- Conferência: o monitor NÃO pode ler audit_log, mas lê views/sequence/funções.
SELECT
    has_table_privilege('obs_monitor', format('%I.audit_log', :'audit_schema'), 'SELECT')
        AS monitor_le_audit_log,
    has_table_privilege(
        'obs_monitor', format('%I.obs_audit_freshness', :'audit_schema'), 'SELECT'
    ) AS monitor_le_views,
    has_sequence_privilege(
        'obs_monitor', format('%I.audit_log_log_id_seq', :'audit_schema'), 'SELECT'
    ) AS monitor_le_sequence;
