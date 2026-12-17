CREATE SCHEMA IF NOT EXISTS analytics;

CREATE TABLE IF NOT EXISTS analytics.stream_freezes (
    broadcast_id text NOT NULL,
    stream_id text NOT NULL,
    priority text NOT NULL CHECK (priority IN ('primary', 'secondary')),
    readings bigint NOT NULL CHECK (readings > 0),
    freeze_events bigint NOT NULL CHECK (freeze_events BETWEEN 0 AND readings),
    freeze_duration_ms bigint NOT NULL CHECK (freeze_duration_ms >= 0),
    PRIMARY KEY (broadcast_id, stream_id, priority)
);

CREATE OR REPLACE VIEW analytics.broadcast_freezes AS
SELECT broadcast_id,
       sum(freeze_events)::bigint AS camera_freeze_events,
       sum(freeze_duration_ms) / 1000.0 AS camera_freeze_seconds,
       coalesce(sum(freeze_events) FILTER (WHERE priority = 'primary'), 0)::bigint
           AS primary_freeze_events,
       coalesce(sum(freeze_duration_ms) FILTER (WHERE priority = 'primary'), 0) / 1000.0
           AS primary_freeze_seconds
FROM analytics.stream_freezes
GROUP BY broadcast_id;

CREATE TABLE IF NOT EXISTS analytics.gold_publication (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    gold_table_id text NOT NULL,
    gold_version bigint NOT NULL CHECK (gold_version >= 0),
    published_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
