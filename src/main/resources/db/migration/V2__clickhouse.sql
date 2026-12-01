CREATE DATABASE IF NOT EXISTS gateway_telemetry;

-- 1. Append-Only Message Events Table
CREATE TABLE gateway_telemetry.message_events
(
    event_date      Date DEFAULT toDate(event_time),
    event_time      DateTime64(3, 'UTC'),
    tenant_id       UUID,
    batch_id        UUID,
    message_id      UUID,
    channel         LowCardinality(String), -- 'SMS', 'EMAIL'
    traffic_type    LowCardinality(String), -- 'TRANSACTIONAL', 'PROMOTIONAL'
    carrier         LowCardinality(String), -- 'MTN', 'GLO', 'AIRTEL', 'AWS_SES'
    recipient_hash  FixedString(32),        -- SHA-256 or masked MSISDN/Email for privacy
    recipient_raw   String,                 -- Encrypted or plain depending on compliance
    sender_id       String,
    status          LowCardinality(String), -- 'QUEUED', 'SENT', 'DELIVERED', 'UNDELIV', 'REJECTED'
    carrier_msg_id  String,                 -- ID returned by MTN/Airtel submit_sm_resp
    error_code      LowCardinality(String), -- e.g., '000', 'ESME_RTHROTTLED', 'DND_BLOCKED'
    latency_ms      UInt32,
    segments        UInt8 DEFAULT 1
)
    ENGINE = MergeTree()
PARTITION BY toYYYYMMDD(event_date)
ORDER BY (tenant_id, channel, event_date, message_id, event_time)
TTL event_date + INTERVAL 90 DAY DELETE
SETTINGS index_granularity = 8192;

-- 2. Materialized View for Real-Time Aggregated Analytics (Dashboard & SLA monitoring)
CREATE MATERIALIZED VIEW gateway_telemetry.hourly_carrier_stats
ENGINE = SummingMergeTree()
PARTITION BY toYYYYMM(hour_bucket)
ORDER BY (tenant_id, channel, carrier, status, hour_bucket)
AS SELECT
              toStartOfHour(event_time) AS hour_bucket,
              tenant_id,
              channel,
              carrier,
              status,
              count() AS total_events,
              sum(segments) AS total_segments,
              sum(latency_ms) AS total_latency_ms
   FROM gateway_telemetry.message_events
   GROUP BY hour_bucket, tenant_id, channel, carrier, status;