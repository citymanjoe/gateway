-- Step 1: Stop background Kafka polling cleanly before modifying schema
DROP VIEW IF EXISTS gateway_dlr_mv;
DROP TABLE IF EXISTS gateway_dlr_kafka_queue;

-- Step 2: Alter the persistent MergeTree storage table
ALTER TABLE gateway_dlr_events
    ADD COLUMN IF NOT EXISTS latency_ms UInt32 DEFAULT 0 AFTER error_code;

-- Step 3: Recreate the Kafka consumer table with the updated JSON schema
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
    kafka_skip_broken_messages = 10;

-- Step 4: Recreate the Materialized View (resumes from last committed Kafka offset)
CREATE MATERIALIZED VIEW gateway_dlr_mv TO gateway_dlr_events AS
SELECT
    message_id,
    tenant_id,
    carrier,
    status,
    error_code,
    latency_ms,
    event_time
FROM gateway_dlr_kafka_queue;