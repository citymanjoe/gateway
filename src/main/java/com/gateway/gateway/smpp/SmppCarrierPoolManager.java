package com.gateway.gateway.smpp;

import com.gateway.gateway.config.KafkaConfig;
import com.gateway.gateway.model.MessageEvent;
import com.gateway.gateway.model.TelemetryEvent;
import com.gateway.gateway.metrics.SmppMetricsRecorder;
import com.gateway.gateway.redis.HotPathRedisService;
import com.gateway.gateway.telemetry.ClickHouseBatchSink;
import jakarta.annotation.PostConstruct;
import lombok.extern.slf4j.Slf4j;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

@Slf4j
@Component
@ConditionalOnProperty(prefix = "gateway.smpp", name = "enabled", havingValue = "true", matchIfMissing = true)
public class SmppCarrierPoolManager {

    private final HotPathRedisService redisService;
    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final ClickHouseBatchSink telemetrySink;
    private final SmppProperties smppProperties;
    private final SmppMetricsRecorder metricsRecorder;

    private final Map<String, List<SmppTrxSession>> poolsByCarrier = new ConcurrentHashMap<>();
    private final Map<String, AtomicInteger> rrCounters = new ConcurrentHashMap<>();

    @Configuration
    @ConfigurationProperties(prefix = "gateway.smpp")
    public static class SmppProperties {
        private List<SmppTrxSession.BindSpec> binds = new ArrayList<>();
        public List<SmppTrxSession.BindSpec> getBinds() { return binds; }
        public void setBinds(List<SmppTrxSession.BindSpec> binds) { this.binds = binds; }
    }

    public SmppCarrierPoolManager(HotPathRedisService redisService,
                                  KafkaTemplate<String, Object> kafkaTemplate,
                                  ClickHouseBatchSink telemetrySink,
                                  SmppProperties smppProperties,
                                  SmppMetricsRecorder metricsRecorder) {
        this.redisService = redisService;
        this.kafkaTemplate = kafkaTemplate;
        this.telemetrySink = telemetrySink;
        this.smppProperties = smppProperties;
        this.metricsRecorder = metricsRecorder;
    }

    @PostConstruct
    public void initBinds() {
        for (SmppTrxSession.BindSpec spec : smppProperties.getBinds()) {
            SmppTrxSession session = new SmppTrxSession(spec, this::handleSubmitAck, this::handleDeliverSm, metricsRecorder);
            session.start();
            poolsByCarrier.computeIfAbsent(spec.carrier(), k -> new java.util.concurrent.CopyOnWriteArrayList<>()).add(session);
            rrCounters.putIfAbsent(spec.carrier(), new AtomicInteger(0));
        }
    }

    @KafkaListener(
            topics = {
                    KafkaConfig.TOPIC_SMS_TX_MTN,
                    KafkaConfig.TOPIC_SMS_TX_GLO,
                    KafkaConfig.TOPIC_SMS_TX_AIRTEL,
                    KafkaConfig.TOPIC_SMS_TX_9MOBILE,
                    KafkaConfig.TOPIC_SMS_PROMO
            },
            groupId = "cg-smpp-workers",
            containerFactory = "batchKafkaListenerContainerFactory"
    )
    public void consumeSmsBatch(List<MessageEvent> events, Acknowledgment ack) throws InterruptedException {
        for (MessageEvent event : events) {
            dispatchToCarrier(event);
        }
        ack.acknowledge();
    }

    private void dispatchToCarrier(MessageEvent event) throws InterruptedException {
        List<SmppTrxSession> pool = poolsByCarrier.getOrDefault(event.carrier(), List.of());
        if (pool.isEmpty()) {
            kafkaTemplate.send(KafkaConfig.TOPIC_RETRY_DLQ, event.messageId().toString(), event);
            return;
        }

        int n = pool.size();
        for (int attempt = 0; attempt < 20; attempt++) {
            int start = Math.abs(rrCounters.get(event.carrier()).getAndIncrement() % n);
            for (int i = 0; i < n; i++) {
                SmppTrxSession session = pool.get((start + i) % n);
                if (!session.isHealthy()) continue;

                // Enforce distributed Redis TPS cap per bind
                if (!redisService.acquireBindTps(session.getSpec().bindId(), session.getSpec().maxTps())) {
                    continue;
                }

                if (session.submitAsync(event)) {
                    return;
                }
            }
            Thread.sleep(25); // Backpressure pause if all binds hit their per-second TPS limit
        }

        // Circuit breaker fallback: push to retry topic if carrier is saturated
        kafkaTemplate.send(KafkaConfig.TOPIC_RETRY_DLQ, event.messageId().toString(), event);
    }

    private void handleSubmitAck(SmppTrxSession session, SmppTrxSession.SubmitAck ack) {
        MessageEvent ev = ack.event();
        if (ack.error() != null || ack.status() != SmppPduCodec.STATUS_ROK) {
            telemetrySink.record(new TelemetryEvent(
                    Instant.now(), ev.tenantId(), ev.batchId(), ev.messageId(), "SMS",
                    ev.trafficType(), ack.carrier(), ev.recipient(), ev.senderId(),
                    "REJECTED", "", "0x" + Integer.toHexString(ack.status()), ack.latencyMs(), 1
            ));
            // Re-queue transient carrier errors (e.g., ESME_RTHROTTLED)
            if (ev.attempt() < 3) {
                MessageEvent retryEvent = new MessageEvent(
                        ev.messageId(), ev.tenantId(), ev.batchId(), ev.channel(), ev.trafficType(),
                        ev.carrier(), ev.senderId(), ev.recipient(), ev.subject(), ev.body(),
                        ev.webhookUrl(), ev.attempt() + 1, ev.createdAt()
                );
                kafkaTemplate.send(KafkaConfig.TOPIC_RETRY_DLQ, ev.messageId().toString(), retryEvent);
            }
            return;
        }

        // Store correlation in Redis for asynchronous deliver_sm DLR
        redisService.storeDlrCorrelation(ack.carrier(), ack.carrierMsgId(), Map.of(
                "tenantId", ev.tenantId().toString(),
                "batchId", ev.batchId().toString(),
                "messageId", ev.messageId().toString(),
                "trafficType", ev.trafficType(),
                "recipient", ev.recipient(),
                "senderId", ev.senderId(),
                "webhookUrl", ev.webhookUrl() != null ? ev.webhookUrl() : ""
        ));

        telemetrySink.record(new TelemetryEvent(
                Instant.now(), ev.tenantId(), ev.batchId(), ev.messageId(), "SMS",
                ev.trafficType(), ack.carrier(), ev.recipient(), ev.senderId(),
                "SENT", ack.carrierMsgId(), "000", ack.latencyMs(), 1
        ));
    }

    private void handleDeliverSm(String carrier, byte[] rawPduBody) {
        // Extract DLR text payload from deliver_sm body and publish to gateway.dlr.events
        String dlrPayload = new String(rawPduBody);
        kafkaTemplate.send(KafkaConfig.TOPIC_DLR_EVENTS, carrier, Map.of(
                "carrier", carrier,
                "rawPayload", dlrPayload,
                "receivedAt", Instant.now().toString()
        ));
    }
}
