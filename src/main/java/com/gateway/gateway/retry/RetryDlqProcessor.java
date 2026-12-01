package com.gateway.gateway.retry;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.gateway.gateway.config.KafkaConfig;
import com.gateway.gateway.model.MessageEvent;
import com.gateway.gateway.model.TelemetryEvent;
import com.gateway.gateway.redis.HotPathRedisService;
import com.gateway.gateway.telemetry.ClickHouseBatchSink;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.List;
import java.util.Set;

@Slf4j
@Component
public class RetryDlqProcessor {

    private static final String RETRY_ZSET_KEY = "gateway:retry:schedule";
    private static final int MAX_ATTEMPTS = 3;

    private final StringRedisTemplate redis;
    private final ObjectMapper objectMapper;
    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final HotPathRedisService redisService;
    private final ClickHouseBatchSink telemetrySink;

    public RetryDlqProcessor(StringRedisTemplate redis,
                             ObjectMapper objectMapper,
                             KafkaTemplate<String, Object> kafkaTemplate,
                             HotPathRedisService redisService,
                             ClickHouseBatchSink telemetrySink) {
        this.redis = redis;
        this.objectMapper = objectMapper;
        this.kafkaTemplate = kafkaTemplate;
        this.redisService = redisService;
        this.telemetrySink = telemetrySink;
    }

    /**
     * 1. Consumes failed/throttled events from gateway.retry.dlq.
     *    Schedules eligible events into a Redis ZSET or triggers permanent failure + refund.
     */
    @KafkaListener(
            topics = KafkaConfig.TOPIC_RETRY_DLQ,
            groupId = "cg-retry-scheduler",
            containerFactory = "batchKafkaListenerContainerFactory"
    )
    public void ingestRetryBatch(List<MessageEvent> failedEvents, Acknowledgment ack) {
        long nowMillis = Instant.now().toEpochMilli();

        for (MessageEvent event : failedEvents) {
            if (event.attempt() >= MAX_ATTEMPTS) {
                handlePermanentFailure(event);
                continue;
            }

            // Exponential backoff: Attempt 1 -> 2s, Attempt 2 -> 8s, Attempt 3 -> 32s
            long backoffMillis = (long) (2000 * Math.pow(4, event.attempt() - 1));
            long executeAtMillis = nowMillis + backoffMillis;

            MessageEvent nextAttempt = new MessageEvent(
                    event.messageId(), event.tenantId(), event.batchId(), event.channel(),
                    event.trafficType(), event.carrier(), event.senderId(), event.recipient(),
                    event.subject(), event.body(), event.webhookUrl(),
                    event.attempt() + 1, event.createdAt()
            );

            try {
                String payload = objectMapper.writeValueAsString(nextAttempt);
                redis.opsForZSet().add(RETRY_ZSET_KEY, payload, executeAtMillis);
            } catch (JsonProcessingException e) {
                log.error("Failed to serialize retry event {}", event.messageId(), e);
            }
        }

        ack.acknowledge();
    }

    /**
     * 2. Polls Redis ZSET every 1 second for messages whose backoff timer has expired
     *    and re-publishes them to their target channel/carrier topic.
     */
    @Scheduled(fixedDelay = 1000)
    public void dispatchDueRetries() {
        long nowMillis = Instant.now().toEpochMilli();

        // Fetch up to 2,000 due messages per tick
        Set<String> duePayloads = redis.opsForZSet().rangeByScore(RETRY_ZSET_KEY, 0, nowMillis, 0, 2_000);
        if (duePayloads == null || duePayloads.isEmpty()) {
            return;
        }

        for (String payload : duePayloads) {
            // Atomic ZREM ensures only one worker pod claims this retry item
            Long removed = redis.opsForZSet().remove(RETRY_ZSET_KEY, payload);
            if (removed == null || removed == 0) {
                continue;
            }

            try {
                MessageEvent event = objectMapper.readValue(payload, MessageEvent.class);
                String targetTopic = resolveTargetTopic(event);
                String partitionKey = "SMS".equals(event.channel())
                        ? event.recipient()
                        : event.batchId().toString();

                kafkaTemplate.send(targetTopic, partitionKey, event)
                        .whenComplete((result, error) -> {
                            if (error != null) {
                                // The ZSET item was already claimed. Reinsert it so a transient
                                // Kafka outage does not silently lose the retry.
                                redis.opsForZSet().add(RETRY_ZSET_KEY, payload, Instant.now().toEpochMilli() + 1_000);
                                log.error("Retry publish failed for message {}", event.messageId(), error);
                            }
                        });
            } catch (Exception e) {
                redis.opsForZSet().add(RETRY_ZSET_KEY, payload, Instant.now().toEpochMilli() + 1_000);
                log.error("Error re-dispatching scheduled retry payload; rescheduled", e);
            }
        }
    }

    /**
     * 3. Marks message permanently FAILED in ClickHouse and refunds the tenant's Redis wallet.
     */
    private void handlePermanentFailure(MessageEvent event) {
        long refundMicros = "SMS".equals(event.channel()) ? 40_000L : 5_000L;
        redisService.refundBalance(event.tenantId(), event.batchId(), refundMicros, "MAX_RETRIES_REFUND");

        telemetrySink.record(new TelemetryEvent(
                Instant.now(), event.tenantId(), event.batchId(), event.messageId(),
                event.channel(), event.trafficType(), event.carrier(), event.recipient(),
                event.senderId(), "FAILED", "", "MAX_RETRIES_EXCEEDED", 0, 1
        ));

        log.warn("Message {} permanently failed after {} attempts; refunded {} micros to tenant {}",
                event.messageId(), event.attempt(), refundMicros, event.tenantId());
    }

    private String resolveTargetTopic(MessageEvent event) {
        if ("EMAIL".equals(event.channel())) {
            return "TRANSACTIONAL".equals(event.trafficType())
                    ? KafkaConfig.TOPIC_EMAIL_TX
                    : KafkaConfig.TOPIC_EMAIL_PROMO;
        }
        if ("PROMOTIONAL".equals(event.trafficType())) {
            return KafkaConfig.TOPIC_SMS_PROMO;
        }
        return switch (event.carrier()) {
            case "GLO" -> KafkaConfig.TOPIC_SMS_TX_GLO;
            case "AIRTEL" -> KafkaConfig.TOPIC_SMS_TX_AIRTEL;
            default -> KafkaConfig.TOPIC_SMS_TX_MTN;
        };
    }
}
