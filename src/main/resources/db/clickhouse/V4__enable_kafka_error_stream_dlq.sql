-- 1. Create the permanent Dead-Letter Queue (DLQ) storage table for malformed messages
CREATE TABLE IF NOT EXISTS gateway_dlr_errors (
                                                  topic String,
                                                  partition Int64,
                                                  offset Int64,
                                                  raw_message String,
                                                  error_message String,
                                                  kafka_timestamp Nullable(DateTime64(3, 'UTC')),
    ingested_at DateTime64(3, 'UTC') DEFAULT now64(3)
    ) ENGINE = MergeTree()
    PARTITION BY toYYYYMM(ingested_at)
    ORDER BY (topic, ingested_at, offset)
    TTL toDateTime(ingested_at) + INTERVAL 30 DAY;

-- 2. Pause active consumption cleanly before altering the Kafka Engine table
DROP VIEW IF EXISTS gateway_dlr_mv;
DROP VIEW IF EXISTS gateway_dlr_error_mv;
DROP TABLE IF EXISTS gateway_dlr_kafka_queue;

-- 3. Recreate the Kafka Engine table with kafka_handle_error_mode = 'stream'
--    (Remove kafka_skip_broken_messages, as 'stream' supersedes it)
CREATE TABLE gateway_dlr_kafka_queue (
                                         message_id String,
                                         tenant_id UUID,
                                         carrier String,
                                         status String,
                                         error_code Nullable(String),
                                         latency_ms UInt32,
                                         event_time DateTime64(3, 'UTC')
) ENGINE = Kafka
SETTINGS
    kafka_broker_list = 'kafka:29092',
    kafka_topic_list = 'gateway.dlr.events',
    kafka_group_name = 'clickhouse_dlr_consumer_v1',
    kafka_format = 'JSONEachRow',
    kafka_num_consumers = 2,
    kafka_max_block_size = 65536,
    kafka_handle_error_mode = 'stream';

-- 4. Materialized View #1: Route valid parsed rows to the main table
CREATE MATERIALIZED VIEW gateway_dlr_mv TO gateway_dlr_events AS
SELECT
    message_id,
    tenant_id,
    carrier,
    status,
    error_code,
    latency_ms,
    event_time
FROM gateway_dlr_kafka_queue
WHERE length(_error) = 0;

-- 5. Materialized View #2: Route malformed rows and parser exceptions to the error table
CREATE MATERIALIZED VIEW gateway_dlr_error_mv TO gateway_dlr_errors AS
SELECT
    _topic AS topic,
    _partition AS partition,
    _offset AS offset,
    _raw_message AS raw_message,
    _error AS error_message,
    _timestamp AS kafka_timestamp
FROM gateway_dlr_kafka_queue
WHERE length(_error) > 0;