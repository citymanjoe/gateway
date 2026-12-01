-- 1. Permanent storage table (supports ALTER TABLE ADD/MODIFY COLUMN)
CREATE TABLE IF NOT EXISTS gateway_dlr_events (
                                                  message_id String,
                                                  tenant_id UUID,
                                                  carrier LowCardinality(String),
    status LowCardinality(String),
    error_code Nullable(String),
    event_time DateTime64(3, 'UTC')
    ) ENGINE = MergeTree()
    PARTITION BY toYYYYMM(event_time)
    ORDER BY (tenant_id, carrier, event_time);

-- 2. Kafka consumer table (reads from internal Docker broker address)
CREATE TABLE IF NOT EXISTS gateway_dlr_kafka_queue (
                                                       message_id String,
                                                       tenant_id UUID,
                                                       carrier String,
                                                       status String,
                                                       error_code Nullable(String),
    event_time DateTime64(3, 'UTC')
    ) ENGINE = Kafka
    SETTINGS
    kafka_broker_list = 'kafka:29092',
    kafka_topic_list = 'gateway.dlr.events',
    kafka_group_name = 'clickhouse_dlr_consumer_v1',
    kafka_format = 'JSONEachRow',
    kafka_num_consumers = 2,
    kafka_max_block_size = 65536,
    kafka_skip_broken_messages = 10;

-- 3. Materialized View piping rows from Kafka queue into MergeTree
CREATE MATERIALIZED VIEW IF NOT EXISTS gateway_dlr_mv TO gateway_dlr_events AS
SELECT
    message_id,
    tenant_id,
    carrier,
    status,
    error_code,
    event_time
FROM gateway_dlr_kafka_queue;