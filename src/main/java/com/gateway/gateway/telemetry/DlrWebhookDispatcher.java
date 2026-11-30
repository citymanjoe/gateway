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

    private static final Pattern DLR_ID_PATTERN = Pattern.compile("id:([^\\s]+)");
    private static final Pattern DLR_STAT_PATTERN = Pattern.compile("stat:([A-Z]+)");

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
    public void processDlrEvents(List> dlrBatch, Acknowledgment ack) {
        for (Map<String, String> dlr : dlrBatch) {
            String carrier = dlr.get("carrier");
            String rawPayload = dlr.get("rawPayload");

            String carrierMsgId = extractGroup(DLR_ID_PATTERN, rawPayload);
            String finalStatus = extractGroup(DLR_STAT_PATTERN, rawPayload); // DELIVERED, UNDELIV, EXPIRED
            if (carrierMsgId == null) continue;

            // 1. Lookup original tenant/message metadata from Redis
            Map<Object, Object> meta = redisService.getDlrCorrelation(carrier, carrierMsgId);
            if (meta.isEmpty()) continue;

            UUID tenantId = UUID.fromString(meta.get("tenantId").toString());
            UUID batchId = UUID.fromString(meta.get("batchId").toString());
            UUID messageId = UUID.fromString(meta.get("messageId").toString());
            String webhookUrl = meta.getOrDefault("webhookUrl", "").toString();

            // 2. Append DELIVERED/UNDELIV state to ClickHouse
            telemetrySink.record(new TelemetryEvent(
                    Instant.now(), tenantId, batchId, messageId, "SMS", "TRANSACTIONAL",
                    carrier, meta.get("recipient").toString(), meta.get("senderId").toString(),
                    finalStatus != null ? finalStatus : "DELIVERED", carrierMsgId, "000", 0, 1
            ));

            // 3. Fire non-blocking webhook to client endpoint on Virtual Thread
            if (!webhookUrl.isBlank()) {
                Thread.ofVirtual().start(() -> {
                    try {
                        restClient.post()
                                .uri(webhookUrl)
                                .body(Map.of(
                                        "message_id", messageId,
                                        "batch_id", batchId,
                                        "status", finalStatus != null ? finalStatus : "DELIVERED",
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
        }
        ack.acknowledge();
    }

    private String extractGroup(Pattern pattern, String input) {
        if (input == null) return null;
        Matcher m = pattern.matcher(input);
        return m.find() ? m.group(1) : null;
    }
}
