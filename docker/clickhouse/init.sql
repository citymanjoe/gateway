CREATE DATABASE IF NOT EXISTS gateway_telemetry;

CREATE TABLE IF NOT EXISTS gateway_telemetry.message_events
(
    event_time DateTime64(3),
    tenant_id UUID,
    batch_id Nullable(UUID),
    message_id UUID,
    channel LowCardinality(String),
    traffic_type LowCardinality(String),
    carrier LowCardinality(String),
    recipient_raw String,
    sender_id String,
    status LowCardinality(String),
    carrier_msg_id String,
    error_code String,
    latency_ms UInt32,
    segments UInt16
)
ENGINE = MergeTree
ORDER BY (tenant_id, event_time, message_id);
