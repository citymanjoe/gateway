package com.gateway.gateway.billing;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.gateway.gateway.config.KafkaConfig;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

@Slf4j
@Service
public class DlrErrorReplayService {

    private final JdbcTemplate clickhouseJdbc;
    private final KafkaTemplate<String, String> stringKafkaTemplate;
    private final ObjectMapper objectMapper;

    public DlrErrorReplayService(
            @Qualifier("clickhouseJdbcTemplate") JdbcTemplate clickhouseJdbc,
            KafkaTemplate<String, String> stringKafkaTemplate,
            ObjectMapper objectMapper) {
        this.clickhouseJdbc = clickhouseJdbc;
        this.stringKafkaTemplate = stringKafkaTemplate;
        this.objectMapper = objectMapper;
    }

    /**
     * Lists unresolved dead-letter entries from ClickHouse.
     */
    public List<Map<String, Object>> listUnresolvedErrors(int limit) {
        String sql = """
            SELECT e.topic, e.partition, e.offset, e.raw_message, e.error_message, e.ingested_at
            FROM gateway_dlr_errors e
            LEFT ANTI JOIN gateway_dlr_error_replays r
                ON e.topic = r.topic AND e.partition = r.partition AND e.offset = r.offset
            ORDER BY e.ingested_at DESC
            LIMIT ?
            """;
        return clickhouseJdbc.queryForList(sql, limit);
    }

    /**
     * Validates corrected JSON, republishes it to gateway.dlr.events, and records replay status.
     */
    public void replayCorrectedPayload(
            String topic,
            long partition,
            long offset,
            String correctedJson,
            String operator) throws Exception {

        // 1. Validate JSON structure and required ClickHouse fields before publishing
        JsonNode node = objectMapper.readTree(correctedJson);
        if (!node.hasNonNull("message_id") || !node.hasNonNull("tenant_id") || !node.hasNonNull("event_time")) {
            throw new IllegalArgumentException("Corrected payload must contain message_id, tenant_id, and event_time");
        }

        String partitionKey = node.get("tenant_id").asText();

        // 2. Synchronously publish corrected payload back to the main DLR topic
        stringKafkaTemplate
                .send(KafkaConfig.TOPIC_DLR_EVENTS, partitionKey, correctedJson)
                .get(10, TimeUnit.SECONDS);

        // 3. Record replay in ClickHouse so LEFT ANTI JOIN excludes it from future listings
        String insertReplaySql = """
            INSERT INTO gateway_dlr_error_replays
                (topic, partition, offset, resolution, replayed_payload, resolved_by)
            VALUES (?, ?, ?, 'REPLAYED', ?, ?)
            """;
        clickhouseJdbc.update(insertReplaySql, topic, partition, offset, correctedJson, operator);

        log.info("Replayed DLQ offset {}:{}:{} to {} by {}",
                topic, partition, offset, KafkaConfig.TOPIC_DLR_EVENTS, operator);
    }

    /**
     * Marks an unrecoverable DLQ offset as DISCARDED so it is excluded from future unresolved listings.
     */
    public void discardUnrecoverablePayload(
            String topic,
            long partition,
            long offset,
            String discardReason,
            String operator) {

        String insertDiscardSql = """
            INSERT INTO gateway_dlr_error_replays
                (topic, partition, offset, resolution, replayed_payload, resolved_by)
            VALUES (?, ?, ?, 'DISCARDED', ?, ?)
            """;
        clickhouseJdbc.update(
                insertDiscardSql,
                topic,
                partition,
                offset,
                discardReason != null ? discardReason : "Unrecoverable payload",
                operator
        );

        log.warn("Discarded DLQ offset {}:{}:{} by {} (reason={})",
                topic, partition, offset, operator, discardReason);
    }

    public record BatchReplayItem(
            String topic,
            long partition,
            long offset,
            String correctedJson
    ) {}

    public record BatchItemResult(
            String topic,
            long partition,
            long offset,
            String status,
            String error
    ) {}

    /**
     * Validates and republishes multiple corrected JSON payloads to Kafka,
     * then records all succeeded offsets in ClickHouse in a single batch insert.
     */
    public List<BatchItemResult> replayBatch(List<BatchReplayItem> items, String operator) {
        List<BatchItemResult> results = new ArrayList<>(items.size());
        List<Object[]> clickhouseBatchArgs = new ArrayList<>(items.size());

        for (BatchReplayItem item : items) {
            try {
                JsonNode node = objectMapper.readTree(item.correctedJson());
                if (!node.hasNonNull("message_id") || !node.hasNonNull("tenant_id") || !node.hasNonNull("event_time")) {
                    throw new IllegalArgumentException("Missing required field: message_id, tenant_id, or event_time");
                }

                String partitionKey = node.get("tenant_id").asText();

                stringKafkaTemplate
                        .send(KafkaConfig.TOPIC_DLR_EVENTS, partitionKey, item.correctedJson())
                        .get(10, TimeUnit.SECONDS);

                clickhouseBatchArgs.add(new Object[]{
                        item.topic(),
                        item.partition(),
                        item.offset(),
                        item.correctedJson(),
                        operator
                });

                results.add(new BatchItemResult(item.topic(), item.partition(), item.offset(), "REPLAYED", null));
            } catch (Exception ex) {
                log.warn("Batch replay failed for {}:{}:{}: {}",
                        item.topic(), item.partition(), item.offset(), ex.getMessage());
                results.add(new BatchItemResult(item.topic(), item.partition(), item.offset(), "FAILED", ex.getMessage()));
            }
        }

        if (!clickhouseBatchArgs.isEmpty()) {
            String insertReplaySql = """
                INSERT INTO gateway_dlr_error_replays
                    (topic, partition, offset, resolution, replayed_payload, resolved_by)
                VALUES (?, ?, ?, 'REPLAYED', ?, ?)
                """;
            clickhouseJdbc.batchUpdate(insertReplaySql, clickhouseBatchArgs);
            log.info("Batch replayed {} of {} DLQ entries by {}",
                    clickhouseBatchArgs.size(), items.size(), operator);
        }

        return results;
    }
}
