BEGIN;

CREATE TABLE IF NOT EXISTS analytics.live_freeze_scores (
    broadcast_id text NOT NULL,
    stream_id text NOT NULL,
    priority text NOT NULL CHECK (priority IN ('primary', 'secondary')),
    elapsed_s integer NOT NULL CHECK (elapsed_s >= 0),
    replay_at timestamptz NOT NULL,
    risk_score double precision NOT NULL CHECK (risk_score BETWEEN 0 AND 1),
    alert boolean NOT NULL,
    readings bigint NOT NULL,
    freeze_events bigint NOT NULL,
    freeze_duration_ms bigint NOT NULL,
    model_run_id text NOT NULL,
    published_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (broadcast_id, stream_id, elapsed_s)
);

CREATE OR REPLACE VIEW analytics.reconciled_stream_freezes AS
WITH provisional AS (
    SELECT DISTINCT ON (broadcast_id, stream_id, priority)
           broadcast_id, stream_id, priority, readings, freeze_events, freeze_duration_ms
    FROM analytics.live_freeze_scores
    ORDER BY broadcast_id, stream_id, priority, elapsed_s DESC
)
SELECT broadcast_id, stream_id, priority, readings, freeze_events, freeze_duration_ms,
       'final'::text AS status
FROM analytics.stream_freezes
UNION ALL
SELECT p.broadcast_id, p.stream_id, p.priority, p.readings, p.freeze_events, p.freeze_duration_ms,
       'provisional'::text AS status
FROM provisional AS p
WHERE NOT EXISTS (
    SELECT 1 FROM analytics.stream_freezes AS f WHERE f.broadcast_id = p.broadcast_id
);

DO $$
BEGIN
    IF EXISTS (SELECT FROM pg_roles WHERE rolname = 'grafana_telemetry') THEN
        GRANT USAGE ON SCHEMA analytics TO grafana_telemetry;
        GRANT SELECT ON analytics.live_freeze_scores, analytics.reconciled_stream_freezes
            TO grafana_telemetry;
    END IF;
END
$$;

COMMIT;
