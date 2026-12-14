CREATE TABLE telemetry (
    broadcast_id text NOT NULL,
    stream_id text NOT NULL,
    priority text NOT NULL CHECK (priority IN ('primary', 'secondary')),
    elapsed_s integer NOT NULL CHECK (elapsed_s >= 0),
    link_capacity_kbps integer NOT NULL CHECK (link_capacity_kbps > 0),
    target_kbps integer NOT NULL CHECK (target_kbps > 0),
    received_kbps integer NOT NULL CHECK (received_kbps BETWEEN 0 AND target_kbps),
    packet_loss_ratio double precision NOT NULL CHECK (packet_loss_ratio BETWEEN 0 AND 1),
    buffer_ms integer NOT NULL CHECK (buffer_ms >= 0),
    freeze_ms integer NOT NULL CHECK (freeze_ms BETWEEN 0 AND 1000),
    ingested_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (broadcast_id, stream_id, elapsed_s)
);
