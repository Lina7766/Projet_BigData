DO $$
DECLARE
    service_role text;
BEGIN
    FOREACH service_role IN ARRAY ARRAY[
        'telemetry_simulator', 'telemetry_debezium', 'telemetry_reporting',
        'telemetry_airflow', 'telemetry_live', 'telemetry_superset'
    ] LOOP
        IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = service_role) THEN
            EXECUTE format('CREATE ROLE %I LOGIN', service_role);
        END IF;
        EXECUTE format(
            'ALTER ROLE %I LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOBYPASSRLS NOREPLICATION',
            service_role
        );
    END LOOP;

    IF NOT EXISTS (SELECT FROM pg_publication WHERE pubname = 'telemetry_cdc') THEN
        CREATE PUBLICATION telemetry_cdc FOR TABLE public.telemetry;
    END IF;
END
$$;

REVOKE CONNECT, TEMPORARY ON DATABASE telemetry FROM PUBLIC;
GRANT CONNECT ON DATABASE telemetry TO telemetry_simulator, telemetry_debezium,
    telemetry_reporting, telemetry_airflow, telemetry_live, telemetry_superset;
GRANT TEMPORARY ON DATABASE telemetry TO telemetry_simulator;

GRANT USAGE ON SCHEMA public TO telemetry_simulator, telemetry_debezium, telemetry_live;
GRANT INSERT (broadcast_id, stream_id, priority, elapsed_s, link_capacity_kbps,
    target_kbps, received_kbps, packet_loss_ratio, buffer_ms, freeze_ms),
    SELECT (broadcast_id, stream_id, priority, elapsed_s, freeze_ms)
    ON public.telemetry TO telemetry_simulator;

ALTER ROLE telemetry_debezium REPLICATION;
GRANT SELECT ON public.telemetry TO telemetry_debezium, telemetry_live;

GRANT USAGE ON SCHEMA analytics TO telemetry_reporting, telemetry_airflow,
    telemetry_live, telemetry_superset;
GRANT INSERT, DELETE ON analytics.stream_freezes TO telemetry_reporting, telemetry_airflow;
GRANT SELECT (singleton, gold_table_id, gold_version, published_at), INSERT (gold_table_id, gold_version),
    UPDATE (gold_table_id, gold_version, published_at)
    ON analytics.gold_publication TO telemetry_reporting, telemetry_airflow;

GRANT SELECT (broadcast_id, stream_id, elapsed_s), INSERT (broadcast_id, stream_id,
    priority, elapsed_s, replay_at, risk_score, alert, readings, freeze_events,
    freeze_duration_ms, model_run_id)
    ON analytics.live_freeze_scores TO telemetry_live;

GRANT SELECT ON analytics.broadcast_freezes TO telemetry_superset;
ALTER ROLE telemetry_superset IN DATABASE telemetry SET default_transaction_read_only = on;

DO $$
BEGIN
    IF EXISTS (SELECT FROM pg_roles WHERE rolname = 'grafana_telemetry') THEN
        GRANT CONNECT ON DATABASE telemetry TO grafana_telemetry;
    END IF;
END
$$;
