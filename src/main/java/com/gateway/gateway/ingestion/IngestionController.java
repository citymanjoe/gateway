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
    public ResponseEntity> ingestBatch(
            @RequestHeader("X-Tenant-Id") UUID tenantId,
            @Valid @RequestBody DispatchRequest request) {

        UUID batchId = UUID.randomUUID();
        long unitCostMicros = "SMS".equalsIgnoreCase(request.channel()) ? 40000L : 5000L; // 4.00 NGN SMS, 0.50 Email
        long totalEstimatedCost = unitCostMicros * request.items().size();

        // 1. Atomic Wallet Check & Deduction in Redis
        if (!redisService.deductBalance(tenantId, totalEstimatedCost)) {
            return ResponseEntity.status(HttpStatus.PAYMENT_REQUIRED)
                    .body(Map.of("error", "INSUFFICIENT_FUNDS"));
        }

        int acceptedCount = 0;
        int skippedCount = 0;
        Instant now = Instant.now();

        for (DispatchRequest.RecipientItem item : request.items()) {
            // 2. Idempotency Guard
            if (!redisService.tryClaimIdempotency(tenantId, item.clientMsgId())) {
                skippedCount++;
                continue;
            }

            UUID messageId = UUID.randomUUID();
            String carrier;
            String targetTopic;

            if ("SMS".equalsIgnoreCase(request.channel())) {
                // 3. DND Compliance Check for Promotional SMS
                if ("PROMOTIONAL".equalsIgnoreCase(request.trafficType())
                        && redisService.isDndRegistered(item.recipient())) {
                    skippedCount++;
                    telemetrySink.record(new TelemetryEvent(
                            now, tenantId, batchId, messageId, "SMS", request.trafficType(),
                            "NONE", item.recipient(), request.senderId(), "DND_BLOCKED",
                            "", "NCC_DND", 0, 1
                    ));
                    continue;
                }

                carrier = redisService.resolveSmsCarrier(item.recipient());
                targetTopic = resolveSmsTopic(request.trafficType(), carrier);
            } else {
                carrier = "AWS_SES";
                targetTopic = "TRANSACTIONAL".equalsIgnoreCase(request.trafficType())
                        ? KafkaConfig.TOPIC_EMAIL_TX
                        : KafkaConfig.TOPIC_EMAIL_PROMO;
            }

            MessageEvent event = new MessageEvent(
                    messageId, tenantId, batchId, request.channel().toUpperCase(),
                    request.trafficType().toUpperCase(), carrier, request.senderId(),
                    item.recipient(), item.subject(), item.body(), request.webhookUrl(),
                    1, now
            );

            // 4. Asynchronous Kafka Produce (Partition key = recipient for SMS ordering, batchId for Email)
            String partitionKey = "SMS".equalsIgnoreCase(request.channel()) ? item.recipient() : batchId.toString();
            kafkaTemplate.send(targetTopic, partitionKey, event);

            // 5. Append QUEUED telemetry event
            telemetrySink.record(new TelemetryEvent(
                    now, tenantId, batchId, messageId, event.channel(), event.trafficType(),
                    carrier, item.recipient(), request.senderId(), "QUEUED",
                    "", "000", 0, 1
            ));
            acceptedCount++;
        }

        // Refund unused balance for skipped/DND-blocked items
        if (skippedCount > 0) {
            redisService.refundBalance(tenantId, skippedCount * unitCostMicros);
        }

        return ResponseEntity.accepted().body(Map.of(
                "batch_id", batchId,
                "accepted", acceptedCount,
                "skipped", skippedCount,
                "status", "QUEUED"
        ));
    }

    private String resolveSmsTopic(String trafficType, String carrier) {
        if ("PROMOTIONAL".equalsIgnoreCase(trafficType)) {
            return KafkaConfig.TOPIC_SMS_PROMO;
        }
        return switch (carrier) {
            case "GLO" -> KafkaConfig.TOPIC_SMS_TX_GLO;
            case "AIRTEL" -> KafkaConfig.TOPIC_SMS_TX_AIRTEL;
            default -> KafkaConfig.TOPIC_SMS_TX_MTN;
        };
    }
}
