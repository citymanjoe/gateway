package com.gateway.gateway;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.gateway.gateway.retry.RetryDlqProcessor;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.gateway.gateway.config.KafkaConfig;
import com.gateway.gateway.model.MessageEvent;
import com.gateway.gateway.model.TelemetryEvent;
import com.gateway.gateway.redis.HotPathRedisService;
import com.gateway.gateway.telemetry.ClickHouseBatchSink;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ZSetOperations;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.Acknowledgment;

import java.time.Instant;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class RetryDlqProcessorUnitTest {

    @Mock private StringRedisTemplate redis;
    @Mock private ZSetOperations<String, String> zSetOps;
    @Mock private KafkaTemplate<String, Object> kafkaTemplate;
    @Mock private HotPathRedisService redisService;
    @Mock private ClickHouseBatchSink telemetrySink;
    @Mock private Acknowledgment ack;

    private ObjectMapper objectMapper;
    private RetryDlqProcessor processor;

    @BeforeEach
    void setUp() {
        objectMapper = new ObjectMapper().registerModule(new JavaTimeModule());
        lenient().when(redis.opsForZSet()).thenReturn(zSetOps);
        processor = new RetryDlqProcessor(redis, objectMapper, kafkaTemplate, redisService, telemetrySink);
    }

    @Test
    void shouldScheduleRetryInRedisZsetAndRefundOnMaxAttempts() {
        UUID tenantId = UUID.randomUUID();
        MessageEvent firstRetry = new MessageEvent(
                UUID.randomUUID(), tenantId, UUID.randomUUID(),
                "SMS", "TRANSACTIONAL", "MTN", "Alert", "2348030000001",
                null, "Retry test", null, 1, Instant.now()
        );
        MessageEvent exhaustedRetry = new MessageEvent(
                UUID.randomUUID(), tenantId, UUID.randomUUID(),
                "SMS", "TRANSACTIONAL", "MTN", "Alert", "2348030000002",
                null, "Failed test", null, 3, Instant.now()
        );

        processor.ingestRetryBatch(List.of(firstRetry, exhaustedRetry), ack);

        // Attempt 1 -> scheduled in Redis ZSET
        verify(zSetOps, times(1)).add(eq("gateway:retry:schedule"), contains("\"attempt\":2"), anyDouble());

        // Attempt 3 -> refunded 40,000 micros and marked FAILED in ClickHouse
        verify(redisService).refundBalance(eq(tenantId), eq(exhaustedRetry.batchId()), eq(40_000L), eq("MAX_RETRIES_REFUND"));
        verify(telemetrySink).record(argThat((TelemetryEvent e) -> "FAILED".equals(e.status())));
        verify(ack).acknowledge();
    }

    @Test
    void shouldRepublishDueRetriesToTargetCarrierTopic() throws Exception {
        MessageEvent dueEvent = new MessageEvent(
                UUID.randomUUID(), UUID.randomUUID(), UUID.randomUUID(),
                "SMS", "TRANSACTIONAL", "GLO", "Alert", "2348050000001",
                null, "Due retry", null, 2, Instant.now()
        );
        String serialized = objectMapper.writeValueAsString(dueEvent);

        when(zSetOps.rangeByScore(eq("gateway:retry:schedule"), eq(0.0), anyDouble(), eq(0L), eq(2000L)))
                .thenReturn(Set.of(serialized));
        when(zSetOps.remove("gateway:retry:schedule", serialized)).thenReturn(1L);
        when(kafkaTemplate.send(anyString(), anyString(), any()))
                .thenReturn(CompletableFuture.completedFuture(null));

        processor.dispatchDueRetries();

        verify(kafkaTemplate).send(eq(KafkaConfig.TOPIC_SMS_TX_GLO), eq("2348050000001"), any(MessageEvent.class));
    }
}