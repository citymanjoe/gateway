package com.gateway.gateway.telemetry;

import com.gateway.gateway.config.KafkaConfig;
import com.gateway.gateway.model.TelemetryEvent;
import com.gateway.gateway.redis.HotPathRedisService;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestClient;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

@Slf4j
@Component
public class DlrWebhookDispatcher {

    private static final Pattern DLR_ID_PATTERN = Pattern.compile("\\bid:([^\\s]+)");
    private static final Pattern DLR_STAT_PATTERN = Pattern.compile("\\bstat:([A-Z]+)");
    private static final Pattern DLR_ERROR_PATTERN = Pattern.compile("\\berr:([A-Za-z0-9]+)");

    private final HotPathRedisService redisService;
    private final ClickHouseBatchSink telemetrySink;
    private final RestClient restClient = RestClient.create();

    public DlrWebhookDispatcher(HotPathRedisService redisService, ClickHouseBatchSink telemetrySink) {
        this.redisService = redisService;
        this.telemetrySink = telemetrySink;
    }

    @KafkaListener(
            topics = KafkaConfig.TOPIC_DLR_EVENTS,
            groupId = "cg-dlr-dispatcher",
            containerFactory = "batchKafkaListenerContainerFactory"
    )
    public void processDlrEvents(List<Map<String, Object>> dlrBatch, Acknowledgment ack) {
        for (Map<String, Object> dlr : dlrBatch) {
            processSingleDlr(dlr);
        }
        ack.acknowledge();
    }

    private void processSingleDlr(Map<String, Object> dlr) {
        String carrier = stringValue(dlr.get("carrier"));
        String rawPayload = stringValue(dlr.get("rawPayload"));

        String carrierMsgId = extractGroup(DLR_ID_PATTERN, rawPayload);
        if (carrierMsgId == null || carrier == null) {
            return;
        }

        String finalStatus = extractGroup(DLR_STAT_PATTERN, rawPayload);
        String errorCode = extractGroup(DLR_ERROR_PATTERN, rawPayload);

        Map<Object, Object> meta = redisService.getDlrCorrelation(carrier, carrierMsgId);
        if (meta.isEmpty()) {
            log.debug("No DLR correlation found for carrier={}, carrierMsgId={}", carrier, carrierMsgId);
            return;
        }

        UUID tenantId = uuidValue(meta, "tenantId");
        UUID batchId = uuidValue(meta, "batchId");
        UUID messageId = uuidValue(meta, "messageId");
        if (tenantId == null || batchId == null || messageId == null) {
            log.warn("Invalid DLR correlation metadata for carrier={}, carrierMsgId={}", carrier, carrierMsgId);
            return;
        }

        String trafficType = stringValue(meta.get("trafficType"));
        String recipient = stringValue(meta.get("recipient"));
        String senderId = stringValue(meta.get("senderId"));
        String webhookUrl = stringValue(meta.get("webhookUrl"));

        String status = finalStatus != null ? finalStatus : "UNKNOWN";
        telemetrySink.record(new TelemetryEvent(
                Instant.now(), tenantId, batchId, messageId, "SMS",
                trafficType != null ? trafficType : "UNKNOWN",
                carrier, recipient != null ? recipient : "", senderId != null ? senderId : "",
                status, carrierMsgId, errorCode != null ? errorCode : "000", 0, 1
        ));

        if (webhookUrl != null && !webhookUrl.isBlank()) {
            dispatchWebhook(webhookUrl, messageId, batchId, status, carrier);
        }
    }

    private void dispatchWebhook(String webhookUrl, UUID messageId, UUID batchId, String status, String carrier) {
        Thread.ofVirtual().start(() -> {
            try {
                restClient.post()
                        .uri(webhookUrl)
                        .body(Map.of(
                                "message_id", messageId,
                                "batch_id", batchId,
                                "status", status,
                                "carrier", carrier,
                                "timestamp", Instant.now().toString()
                        ))
                        .retrieve()
                        .toBodilessEntity();
            } catch (Exception ex) {
                log.warn("Webhook delivery failed for message {}: {}", messageId, ex.getMessage());
            }
        });
    }

    private UUID uuidValue(Map<Object, Object> meta, String key) {
        String value = stringValue(meta.get(key));
        try {
            return value == null ? null : UUID.fromString(value);
        } catch (IllegalArgumentException ex) {
            return null;
        }
    }

    private String stringValue(Object value) {
        return value == null ? null : value.toString();
    }

    private String extractGroup(Pattern pattern, String input) {
        if (input == null) return null;
        Matcher matcher = pattern.matcher(input);
        return matcher.find() ? matcher.group(1) : null;
    }
}
