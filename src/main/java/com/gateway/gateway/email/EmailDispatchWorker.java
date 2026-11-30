package com.gateway.gateway.email;

import com.gateway.gateway.config.KafkaConfig;
import com.gateway.gateway.model.MessageEvent;
import com.gateway.gateway.model.TelemetryEvent;
import com.gateway.gateway.telemetry.ClickHouseBatchSink;
import io.github.resilience4j.circuitbreaker.annotation.CircuitBreaker;
import jakarta.mail.internet.MimeMessage;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.mail.javamail.JavaMailSender;
import org.springframework.mail.javamail.MimeMessageHelper;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

@Slf4j
@Component
public class EmailDispatchWorker {

    private final JavaMailSender mailSender;
    private final ClickHouseBatchSink telemetrySink;
    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final ExecutorService virtualExecutor = Executors.newVirtualThreadPerTaskExecutor();

    public EmailDispatchWorker(JavaMailSender mailSender,
                               ClickHouseBatchSink telemetrySink,
                               KafkaTemplate<String, Object> kafkaTemplate) {
        this.mailSender = mailSender;
        this.telemetrySink = telemetrySink;
        this.kafkaTemplate = kafkaTemplate;
    }

    @KafkaListener(
            topics = {KafkaConfig.TOPIC_EMAIL_TX, KafkaConfig.TOPIC_EMAIL_PROMO},
            groupId = "cg-email-workers",
            containerFactory = "batchKafkaListenerContainerFactory"
    )
    public void consumeEmailBatch(List<MessageEvent> events, Acknowledgment ack) {
        // Fan out all 500 emails in the batch concurrently on Virtual Threads
        List<CompletableFuture<Void>> futures = events.stream()
                .map(event -> CompletableFuture.runAsync(() -> sendSingleEmail(event), virtualExecutor))
                .toList();

        CompletableFuture.allOf(futures.toArray(new CompletableFuture[0])).join();
        ack.acknowledge();
    }

    @CircuitBreaker(name = "emailEspBreaker", fallbackMethod = "fallbackToSecondaryEsp")
    public void sendSingleEmail(MessageEvent event) {
        long start = System.currentTimeMillis();
        try {
            MimeMessage mimeMessage = mailSender.createMimeMessage();
            MimeMessageHelper helper = new MimeMessageHelper(mimeMessage, false, "UTF-8");
            helper.setFrom(event.senderId());
            helper.setTo(event.recipient());
            helper.setSubject(event.subject() != null ? event.subject() : "Notification");
            helper.setText(event.body(), true);

            mailSender.send(mimeMessage);

            long latency = System.currentTimeMillis() - start;
            telemetrySink.record(new TelemetryEvent(
                    Instant.now(), event.tenantId(), event.batchId(), event.messageId(),
                    "EMAIL", event.trafficType(), "AWS_SES", event.recipient(),
                    event.senderId(), "SENT", "", "000", latency, 1
            ));
        } catch (Exception ex) {
            throw new RuntimeException("SMTP dispatch error", ex);
        }
    }

    public void fallbackToSecondaryEsp(MessageEvent event, Throwable t) {
        log.warn("Primary ESP circuit open/failed for msg {}, routing to retry DLQ: {}", event.messageId(), t.getMessage());
        telemetrySink.record(new TelemetryEvent(
                Instant.now(), event.tenantId(), event.batchId(), event.messageId(),
                "EMAIL", event.trafficType(), "AWS_SES", event.recipient(),
                event.senderId(), "UNDELIV", "", "ESP_FAIL", 0, 1
        ));
        kafkaTemplate.send(KafkaConfig.TOPIC_RETRY_DLQ, event.messageId().toString(), event);
    }
}
