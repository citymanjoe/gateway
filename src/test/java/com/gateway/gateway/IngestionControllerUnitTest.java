package com.gateway.gateway;

import com.gateway.gateway.config.KafkaConfig;
import com.gateway.gateway.ingestion.IngestionController;
import com.gateway.gateway.model.DispatchRequest;
import com.gateway.gateway.model.MessageEvent;
import com.gateway.gateway.model.TelemetryEvent;
import com.gateway.gateway.redis.HotPathRedisService;
import com.gateway.gateway.telemetry.ClickHouseBatchSink;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.http.HttpStatus;
import org.springframework.kafka.core.KafkaTemplate;

import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class IngestionControllerUnitTest {

    @Mock private HotPathRedisService redisService;
    @Mock private KafkaTemplate<String, Object> kafkaTemplate;
    @Mock private ClickHouseBatchSink telemetrySink;

    private IngestionController controller;

    @BeforeEach
    void setUp() {
        controller = new IngestionController(redisService, kafkaTemplate, telemetrySink);
        lenient().when(kafkaTemplate.send(anyString(), anyString(), any()))
                .thenReturn(CompletableFuture.completedFuture(null));
    }

    @Test
    void shouldFilterDndAndDuplicatesAndRefundUnusedQuota() {
        UUID tenantId = UUID.randomUUID();
        long unitCost = 40_000L; // 4.00 NGN per SMS

        when(redisService.deductBalance(eq(tenantId), any(UUID.class), eq(unitCost * 3))).thenReturn(true);

        // Item 1: Duplicate clientMsgId
        when(redisService.tryClaimIdempotency(tenantId, "msg-dup")).thenReturn(false);
        // Item 2: Valid idempotency, but recipient is on NCC DND list
        when(redisService.tryClaimIdempotency(tenantId, "msg-dnd")).thenReturn(true);
        when(redisService.isDndRegistered("2348030000001")).thenReturn(true);
        // Item 3: Valid idempotency, non-DND Airtel recipient
        when(redisService.tryClaimIdempotency(tenantId, "msg-ok")).thenReturn(true);
        when(redisService.isDndRegistered("2348020000002")).thenReturn(false);
        when(redisService.resolveSmsCarrier("2348020000002")).thenReturn("AIRTEL");

        var request = new DispatchRequest(
                "SMS", "PROMOTIONAL", "PromoBrand", "https://client.app/dlr",
                List.of(
                        new DispatchRequest.RecipientItem("msg-dup", "2348030000000", null, "Sale!", Map.of()),
                        new DispatchRequest.RecipientItem("msg-dnd", "2348030000001", null, "Sale!", Map.of()),
                        new DispatchRequest.RecipientItem("msg-ok", "2348020000002", null, "Sale!", Map.of())
                )
        );

        var response = controller.ingestBatch(tenantId, request);

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.ACCEPTED);
        assertThat(response.getBody())
                .containsEntry("accepted", 1)
                .containsEntry("skipped", 2);

        // Verify 2 skipped items (1 dup + 1 DND) were refunded
        verify(redisService).refundBalance(eq(tenantId), any(UUID.class), eq(unitCost * 2), eq("SKIPPED_REFUND"));

        // Verify only 1 message was produced to Kafka
        ArgumentCaptor<MessageEvent> eventCaptor = ArgumentCaptor.forClass(MessageEvent.class);
        verify(kafkaTemplate, times(1)).send(eq(KafkaConfig.TOPIC_SMS_PROMO), eq("2348020000002"), eventCaptor.capture());
        assertThat(eventCaptor.getValue().carrier()).isEqualTo("AIRTEL");

        // Verify DND_BLOCKED and QUEUED telemetry events were recorded
        ArgumentCaptor<TelemetryEvent> telemetryCaptor = ArgumentCaptor.forClass(TelemetryEvent.class);
        verify(telemetrySink, times(2)).record(telemetryCaptor.capture());
        assertThat(telemetryCaptor.getAllValues())
                .extracting(TelemetryEvent::status)
                .containsExactlyInAnyOrder("DND_BLOCKED", "QUEUED");
    }

    @Test
    void shouldReturn402PaymentRequiredWhenWalletBalanceInsufficient() {
        UUID tenantId = UUID.randomUUID();
        when(redisService.deductBalance(eq(tenantId), any(UUID.class), anyLong())).thenReturn(false);

        var request = new DispatchRequest(
                "SMS", "TRANSACTIONAL", "BankOTP", null,
                List.of(new DispatchRequest.RecipientItem("m1", "2348031112223", null, "Code: 1234", Map.of()))
        );

        var response = controller.ingestBatch(tenantId, request);

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.PAYMENT_REQUIRED);
        verifyNoInteractions(kafkaTemplate);
    }
}
