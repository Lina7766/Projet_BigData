DO $$
BEGIN
    IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'grafana_telemetry') THEN
        CREATE ROLE grafana_telemetry LOGIN;
    END IF;
END
$$;

GRANT CONNECT ON DATABASE telemetry TO grafana_telemetry;
GRANT USAGE ON SCHEMA public TO grafana_telemetry;
GRANT SELECT (broadcast_id, priority, ingested_at, elapsed_s, link_capacity_kbps, buffer_ms, freeze_ms)
    ON public.telemetry TO grafana_telemetry;
ALTER ROLE grafana_telemetry IN DATABASE telemetry SET default_transaction_read_only = on;
