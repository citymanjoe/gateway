package com.gateway.gateway.ingestion;

import com.gateway.gateway.config.KafkaConfig;
import com.gateway.gateway.model.DispatchRequest;
import com.gateway.gateway.model.MessageEvent;
import com.gateway.gateway.model.TelemetryEvent;
import com.gateway.gateway.redis.HotPathRedisService;
import com.gateway.gateway.telemetry.ClickHouseBatchSink;
import jakarta.validation.Valid;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.web.bind.annotation.*;

import java.time.Instant;
import java.util.*;

@RestController
@RequestMapping("/api/v1/messages")
public class IngestionController {

    private static final long SMS_UNIT_COST_MICROS = 40_000L;
    private static final long EMAIL_UNIT_COST_MICROS = 5_000L;

    private final HotPathRedisService redisService;
    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final ClickHouseBatchSink telemetrySink;

    public IngestionController(HotPathRedisService redisService,
                               KafkaTemplate<String, Object> kafkaTemplate,
                               ClickHouseBatchSink telemetrySink) {
        this.redisService = redisService;
        this.kafkaTemplate = kafkaTemplate;
        this.telemetrySink = telemetrySink;
    }

    @PostMapping("/batch")
    public ResponseEntity<Map<String, Object>> ingestBatch(
            @RequestHeader("X-Tenant-Id") UUID tenantId,
            @Valid @RequestBody DispatchRequest request) {

        UUID batchId = UUID.randomUUID();
        long unitCostMicros = unitCostMicros(request.channel());
        long totalEstimatedCost = Math.multiplyExact(unitCostMicros, request.items().size());

        if (!redisService.deductBalance(tenantId, batchId, totalEstimatedCost)) {
            return ResponseEntity.status(HttpStatus.PAYMENT_REQUIRED)
                    .body(Map.of("error", "INSUFFICIENT_FUNDS"));
        }

        int acceptedCount = 0;
        int skippedCount = 0;
        Instant now = Instant.now();

        for (DispatchRequest.RecipientItem item : request.items()) {
            if (!redisService.tryClaimIdempotency(tenantId, item.clientMsgId())) {
                skippedCount++;
                continue;
            }

            UUID messageId = UUID.randomUUID();
            String channel = request.channel().toUpperCase(Locale.ROOT);
            String trafficType = request.trafficType().toUpperCase(Locale.ROOT);

            if ("SMS".equals(channel)
                    && "PROMOTIONAL".equals(trafficType)
                    && redisService.isDndRegistered(item.recipient())) {
                skippedCount++;
                telemetrySink.record(new TelemetryEvent(
                        now, tenantId, batchId, messageId, channel, trafficType,
                        "NONE", item.recipient(), request.senderId(), "DND_BLOCKED",
                        "", "NCC_DND", 0, 1
                ));
                continue;
            }

            String carrier = "SMS".equals(channel)
                    ? redisService.resolveSmsCarrier(item.recipient())
                    : "AWS_SES";
            String targetTopic = resolveTargetTopic(channel, trafficType, carrier);

            MessageEvent event = new MessageEvent(
                    messageId, tenantId, batchId, channel, trafficType, carrier,
                    request.senderId(), item.recipient(), item.subject(), item.body(),
                    request.webhookUrl(), 1, now
            );

            String partitionKey = "SMS".equals(channel)
                    ? item.recipient()
                    : batchId.toString();

            kafkaTemplate.send(targetTopic, partitionKey, event)
                    .whenComplete((result, error) -> {
                        if (error != null) {
                            redisService.refundBalance(tenantId, batchId, unitCostMicros, "KAFKA_PRODUCE_REFUND");
                            redisService.releaseIdempotency(tenantId, item.clientMsgId());
                            telemetrySink.record(new TelemetryEvent(
                                    Instant.now(), tenantId, batchId, messageId, channel, trafficType,
                                    carrier, item.recipient(), request.senderId(), "FAILED",
                                    "", "KAFKA_PRODUCE_FAILED", 0, 1
                            ));
                        }
                    });

            telemetrySink.record(new TelemetryEvent(
                    now, tenantId, batchId, messageId, channel, trafficType, carrier,
                    item.recipient(), request.senderId(), "QUEUED", "", "000", 0, 1
            ));
            acceptedCount++;
        }

        if (skippedCount > 0) {
            redisService.refundBalance(tenantId, batchId, Math.multiplyExact(skippedCount, unitCostMicros), "SKIPPED_REFUND");
        }

        return ResponseEntity.accepted().body(Map.of(
                "batch_id", batchId,
                "accepted", acceptedCount,
                "skipped", skippedCount,
                "status", "QUEUED"
        ));
    }

    private long unitCostMicros(String channel) {
        return "SMS".equalsIgnoreCase(channel) ? SMS_UNIT_COST_MICROS : EMAIL_UNIT_COST_MICROS;
    }

    private String resolveTargetTopic(String channel, String trafficType, String carrier) {
        if ("EMAIL".equals(channel)) {
            return "PROMOTIONAL".equals(trafficType)
                    ? KafkaConfig.TOPIC_EMAIL_PROMO
                    : KafkaConfig.TOPIC_EMAIL_TX;
        }
        if ("PROMOTIONAL".equals(trafficType)) {
            return KafkaConfig.TOPIC_SMS_PROMO;
        }
        return switch (carrier) {
            case "GLO" -> KafkaConfig.TOPIC_SMS_TX_GLO;
            case "AIRTEL" -> KafkaConfig.TOPIC_SMS_TX_AIRTEL;
            case "9MOBILE" -> KafkaConfig.TOPIC_SMS_TX_9MOBILE;
            default -> KafkaConfig.TOPIC_SMS_TX_MTN;
        };
    }
}
