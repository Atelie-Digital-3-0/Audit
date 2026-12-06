"""expand observability views and diagnostic functions

Amplia a observabilidade do banco de auditoria preservando o isolamento LGPD
(obs_monitor continua sem SELECT em audit_log; apenas agregações fechadas e
estatísticas de catálogo são expostas):

- obs_audit_freshness: acrescenta first_ingested_at_seconds,
  first_event_at_seconds e last_log_id (todas via índice min/max O(log N)).
- obs_audit_ingestion_lag_5m: acrescenta min_seconds, avg_seconds e
  clock_skew_events (eventos com relógio do produtor adiantado).
- obs_audit_window_summary: contagens multi-janela (1m, 5m, 15m, 1h, 6h, 24h),
  acessos sensíveis (SELECT), tamanho médio/máximo de delta JSONB e p95 de
  atraso em 1h usando o índice ix_audit_log_ingested_at.
- obs_audit_breakdown_24h: volume, atraso p95 e bytes médios do delta por
  (service_source, entity_type, action) nas últimas 24h (limitado a 50 linhas).
- obs_audit_historical_distribution(): distribuição acumulada da tabela por
  service_source, action e entity_type lendo pg_stats em O(1) (com fallback
  exato apenas quando a tabela ainda não passou por ANALYZE e tem <= 16 MB).
- obs_audit_column_profile(): largura média em disco e cardinalidade estimada
  (n_distinct resolvido) por coluna de audit_log via pg_stats, sem ler linhas.
- obs_audit_statement_stats(): estatísticas agregadas de pg_stat_statements
  restritas às operações da auditoria quando a extensão está ativa, retornando
  conjunto vazio sem erro caso não esteja habilitada.

Revision ID: e8f9a0b1c2d3
Revises: d7e8f9a0b1c2
Create Date: 2026-12-06 16:30:00.000000

"""

from typing import Sequence, Union

from alembic import op

revision: str = 'e8f9a0b1c2d3'
down_revision: Union[str, Sequence[str], None] = 'd7e8f9a0b1c2'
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
            )::float8 AS last_event_at_seconds,
            COALESCE(
                EXTRACT(EPOCH FROM (SELECT min(ingested_at) FROM audit_log)), 0
            )::float8 AS first_ingested_at_seconds,
            COALESCE(
                EXTRACT(EPOCH FROM (SELECT min(event_timestamp) FROM audit_log)), 0
            )::float8 AS first_event_at_seconds,
            COALESCE(
                (SELECT max(log_id) FROM audit_log), 0
            )::float8 AS last_log_id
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
            COALESCE(max(lag), 0)::float8 AS max_seconds,
            COALESCE(min(lag), 0)::float8 AS min_seconds,
            COALESCE(avg(lag), 0)::float8 AS avg_seconds,
            COUNT(*) FILTER (WHERE lag < -0.5)::float8 AS clock_skew_events
        FROM recent
        """
    )

    op.execute(
        """
        CREATE OR REPLACE VIEW obs_audit_window_summary AS
        WITH day_window AS (
            SELECT
                ingested_at,
                event_timestamp,
                action,
                pg_column_size(delta) AS delta_bytes,
                pg_column_size(reason) AS reason_bytes,
                EXTRACT(EPOCH FROM (ingested_at - event_timestamp)) AS lag_seconds
            FROM audit_log
            WHERE ingested_at >= now() - interval '24 hours'
        )
        SELECT
            COUNT(*) FILTER (
                WHERE ingested_at >= now() - interval '1 minute'
            )::float8 AS events_1m,
            COUNT(*) FILTER (
                WHERE ingested_at >= now() - interval '5 minutes'
            )::float8 AS events_5m,
            COUNT(*) FILTER (
                WHERE ingested_at >= now() - interval '15 minutes'
            )::float8 AS events_15m,
            COUNT(*) FILTER (
                WHERE ingested_at >= now() - interval '1 hour'
            )::float8 AS events_1h,
            COUNT(*) FILTER (
                WHERE ingested_at >= now() - interval '6 hours'
            )::float8 AS events_6h,
            COUNT(*)::float8 AS events_24h,
            COUNT(*) FILTER (
                WHERE ingested_at >= now() - interval '5 minutes'
                  AND upper(action) = 'SELECT'
            )::float8 AS sensitive_select_5m,
            COUNT(*) FILTER (
                WHERE upper(action) = 'SELECT'
            )::float8 AS sensitive_select_24h,
            COALESCE(
                AVG(delta_bytes) FILTER (
                    WHERE ingested_at >= now() - interval '1 hour'
                ),
                0
            )::float8 AS avg_delta_bytes_1h,
            COALESCE(
                MAX(delta_bytes) FILTER (
                    WHERE ingested_at >= now() - interval '1 hour'
                ),
                0
            )::float8 AS max_delta_bytes_1h,
            COALESCE(
                AVG(delta_bytes + reason_bytes), 0
            )::float8 AS avg_payload_bytes_24h,
            COALESCE(
                percentile_cont(0.95) WITHIN GROUP (ORDER BY lag_seconds) FILTER (
                    WHERE ingested_at >= now() - interval '1 hour'
                ),
                0
            )::float8 AS p95_lag_1h_seconds
        FROM day_window
        """
    )

    op.execute(
        """
        CREATE OR REPLACE VIEW obs_audit_breakdown_24h AS
        SELECT
            COALESCE(NULLIF(trim(service_source), ''), 'unknown') AS service_source,
            COALESCE(NULLIF(trim(entity_type), ''), 'unknown') AS entity_type,
            COALESCE(NULLIF(upper(trim(action)), ''), 'OTHER') AS action,
            COUNT(*) FILTER (
                WHERE ingested_at >= now() - interval '5 minutes'
            )::float8 AS events_5m,
            COUNT(*) FILTER (
                WHERE ingested_at >= now() - interval '1 hour'
            )::float8 AS events_1h,
            COUNT(*)::float8 AS events_24h,
            COALESCE(
                percentile_cont(0.95) WITHIN GROUP (
                    ORDER BY EXTRACT(EPOCH FROM (ingested_at - event_timestamp))
                ),
                0
            )::float8 AS p95_lag_seconds,
            COALESCE(AVG(pg_column_size(delta)), 0)::float8 AS avg_delta_bytes
        FROM audit_log
        WHERE ingested_at >= now() - interval '24 hours'
        GROUP BY 1, 2, 3
        ORDER BY events_24h DESC
        LIMIT 50
        """
    )

    op.execute(
        r"""
        DO $outer$
        DECLARE
            v_schema text := current_schema();
        BEGIN
            EXECUTE format($fn$
                CREATE OR REPLACE FUNCTION %I.obs_audit_historical_distribution()
                RETURNS TABLE (
                    dimension text,
                    bucket text,
                    estimated_rows float8,
                    fraction float8
                )
                LANGUAGE plpgsql
                STABLE
                SECURITY DEFINER
                SET search_path = %I, pg_catalog
                AS $body$
                DECLARE
                    v_live_rows float8 := 0;
                    v_total_bytes bigint := 0;
                    v_has_stats boolean := false;
                BEGIN
                    SELECT
                        CASE
                            WHEN c.reltuples < 0
                                THEN COALESCE(s.n_live_tup, 0)::float8
                            ELSE GREATEST(
                                c.reltuples::float8,
                                COALESCE(s.n_live_tup, 0)::float8,
                                0
                            )
                        END,
                        pg_total_relation_size(c.oid)
                    INTO v_live_rows, v_total_bytes
                    FROM pg_catalog.pg_class c
                    JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
                    LEFT JOIN pg_catalog.pg_stat_user_tables s ON s.relid = c.oid
                    WHERE n.nspname = current_schema() AND c.relname = 'audit_log';

                    SELECT EXISTS (
                        SELECT 1
                        FROM pg_catalog.pg_stats st
                        WHERE st.schemaname = current_schema()
                          AND st.tablename = 'audit_log'
                          AND st.attname IN ('service_source', 'action', 'entity_type')
                          AND st.most_common_vals IS NOT NULL
                    ) INTO v_has_stats;

                    IF v_has_stats AND v_live_rows > 0 THEN
                        RETURN QUERY
                        SELECT
                            st.attname::text AS dimension,
                            COALESCE(NULLIF(trim(u.val), ''), 'unknown') AS bucket,
                            ROUND((u.freq * v_live_rows)::numeric, 0)::float8
                                AS estimated_rows,
                            u.freq::float8 AS fraction
                        FROM pg_catalog.pg_stats st
                        CROSS JOIN LATERAL unnest(
                            st.most_common_vals::text::text[],
                            st.most_common_freqs::float8[]
                        ) WITH ORDINALITY AS u(val, freq, ord)
                        WHERE st.schemaname = current_schema()
                          AND st.tablename = 'audit_log'
                          AND st.attname IN ('service_source', 'action', 'entity_type')
                          AND u.ord <= 15;
                    ELSIF COALESCE(v_total_bytes, 0) <= 16777216 THEN
                        RETURN QUERY
                        WITH total AS (
                            SELECT GREATEST(COUNT(*), 1)::float8 AS n FROM audit_log
                        )
                        (
                            SELECT 'service_source'::text,
                                   COALESCE(
                                       NULLIF(trim(service_source), ''), 'unknown'
                                   ),
                                   COUNT(*)::float8,
                                   COUNT(*)::float8 / (SELECT n FROM total)
                            FROM audit_log
                            GROUP BY 2 ORDER BY 3 DESC LIMIT 15
                        )
                        UNION ALL
                        (
                            SELECT 'action'::text,
                                   COALESCE(
                                       NULLIF(upper(trim(action)), ''), 'OTHER'
                                   ),
                                   COUNT(*)::float8,
                                   COUNT(*)::float8 / (SELECT n FROM total)
                            FROM audit_log
                            GROUP BY 2 ORDER BY 3 DESC LIMIT 15
                        )
                        UNION ALL
                        (
                            SELECT 'entity_type'::text,
                                   COALESCE(
                                       NULLIF(trim(entity_type), ''), 'unknown'
                                   ),
                                   COUNT(*)::float8,
                                   COUNT(*)::float8 / (SELECT n FROM total)
                            FROM audit_log
                            GROUP BY 2 ORDER BY 3 DESC LIMIT 15
                        );
                    END IF;
                END;
                $body$;
            $fn$, v_schema, v_schema);

            EXECUTE format($fn$
                CREATE OR REPLACE FUNCTION %I.obs_audit_column_profile()
                RETURNS TABLE (
                    column_name text,
                    avg_width_bytes float8,
                    null_fraction float8,
                    estimated_distinct float8
                )
                LANGUAGE plpgsql
                STABLE
                SECURITY DEFINER
                SET search_path = %I, pg_catalog
                AS $body$
                DECLARE
                    v_live_rows float8 := 0;
                BEGIN
                    SELECT
                        CASE
                            WHEN c.reltuples < 0
                                THEN COALESCE(s.n_live_tup, 0)::float8
                            ELSE GREATEST(
                                c.reltuples::float8,
                                COALESCE(s.n_live_tup, 0)::float8,
                                0
                            )
                        END
                    INTO v_live_rows
                    FROM pg_catalog.pg_class c
                    JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
                    LEFT JOIN pg_catalog.pg_stat_user_tables s ON s.relid = c.oid
                    WHERE n.nspname = current_schema() AND c.relname = 'audit_log';

                    RETURN QUERY
                    SELECT
                        st.attname::text AS column_name,
                        st.avg_width::float8 AS avg_width_bytes,
                        st.null_frac::float8 AS null_fraction,
                        CASE
                            WHEN st.n_distinct < 0 THEN ROUND(
                                ((-st.n_distinct) * v_live_rows)::numeric, 0
                            )::float8
                            ELSE st.n_distinct::float8
                        END AS estimated_distinct
                    FROM pg_catalog.pg_stats st
                    WHERE st.schemaname = current_schema()
                      AND st.tablename = 'audit_log';
                END;
                $body$;
            $fn$, v_schema, v_schema);

            EXECUTE format($fn$
                CREATE OR REPLACE FUNCTION %I.obs_audit_statement_stats()
                RETURNS TABLE (
                    query_kind text,
                    calls float8,
                    total_exec_seconds float8,
                    mean_exec_seconds float8,
                    max_exec_seconds float8,
                    rows_total float8,
                    shared_blks_hit float8,
                    shared_blks_read float8
                )
                LANGUAGE plpgsql
                STABLE
                SECURITY DEFINER
                SET search_path = %I, public, pg_catalog
                AS $body$
                DECLARE
                    v_stmt_schema text;
                BEGIN
                    SELECT n.nspname INTO v_stmt_schema
                    FROM pg_catalog.pg_extension e
                    JOIN pg_catalog.pg_namespace n ON n.oid = e.extnamespace
                    WHERE e.extname = 'pg_stat_statements';

                    IF v_stmt_schema IS NULL THEN
                        RETURN;
                    END IF;

                    RETURN QUERY EXECUTE format($q$
                        SELECT
                            CASE
                                WHEN lower(query)
                                    LIKE '%%%%insert into%%%%audit_log%%%%'
                                    THEN 'insert_audit_log'
                                WHEN lower(query) LIKE '%%%%obs_audit_%%%%'
                                    THEN 'observability_views'
                                WHEN lower(query) LIKE '%%%%count(%%%%audit_log%%%%'
                                    THEN 'count_audit_log'
                                WHEN lower(query) LIKE '%%%%select%%%%audit_log%%%%'
                                    THEN 'select_audit_log'
                                ELSE 'other_audit'
                            END AS query_kind,
                            SUM(calls)::float8 AS calls,
                            (SUM(total_exec_time) / 1000.0)::float8
                                AS total_exec_seconds,
                            (
                                CASE
                                    WHEN SUM(calls) > 0
                                        THEN SUM(total_exec_time) / SUM(calls) / 1000.0
                                    ELSE 0
                                END
                            )::float8 AS mean_exec_seconds,
                            (MAX(max_exec_time) / 1000.0)::float8 AS max_exec_seconds,
                            SUM(rows)::float8 AS rows_total,
                            SUM(shared_blks_hit)::float8 AS shared_blks_hit,
                            SUM(shared_blks_read)::float8 AS shared_blks_read
                        FROM %%I.pg_stat_statements
                        WHERE dbid = (
                            SELECT oid
                            FROM pg_catalog.pg_database
                            WHERE datname = current_database()
                        )
                          AND (
                              lower(query) LIKE '%%%%audit_log%%%%'
                              OR lower(query) LIKE '%%%%obs_audit_%%%%'
                          )
                          AND lower(query) NOT LIKE '%%%%pg_stat_statements%%%%'
                        GROUP BY 1
                    $q$, v_stmt_schema);
                END;
                $body$;
            $fn$, v_schema, v_schema);

            EXECUTE format(
                'REVOKE ALL ON FUNCTION '
                '%I.obs_audit_historical_distribution(), '
                '%I.obs_audit_column_profile(), '
                '%I.obs_audit_statement_stats() FROM PUBLIC',
                v_schema, v_schema, v_schema
            );
        END
        $outer$;
        """
    )


def downgrade() -> None:
    """Downgrade schema."""
    op.execute('DROP FUNCTION IF EXISTS obs_audit_statement_stats()')
    op.execute('DROP FUNCTION IF EXISTS obs_audit_column_profile()')
    op.execute('DROP FUNCTION IF EXISTS obs_audit_historical_distribution()')
    op.execute('DROP VIEW IF EXISTS obs_audit_breakdown_24h')
    op.execute('DROP VIEW IF EXISTS obs_audit_window_summary')
    op.execute('DROP VIEW IF EXISTS obs_audit_ingestion_lag_5m')
    op.execute('DROP VIEW IF EXISTS obs_audit_freshness')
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
