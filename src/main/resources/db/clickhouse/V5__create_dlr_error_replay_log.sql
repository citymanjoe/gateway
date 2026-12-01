CREATE TABLE IF NOT EXISTS gateway_dlr_error_replays (
                                                         topic String,
                                                         partition Int64,
                                                         offset Int64,
                                                         resolution LowCardinality(String), -- 'REPLAYED' or 'DISCARDED'
    replayed_payload String,
    resolved_by String,
    resolved_at DateTime64(3, 'UTC') DEFAULT now64(3)
    ) ENGINE = ReplacingMergeTree(resolved_at)
    ORDER BY (topic, partition, offset);