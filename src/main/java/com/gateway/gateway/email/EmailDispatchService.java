package com.gateway.gateway.email;

import com.gateway.gateway.config.KafkaConfig;
import com.gateway.gateway.model.MessageEvent;
import com.gateway.gateway.model.TelemetryEvent;
import com.gateway.gateway.telemetry.ClickHouseBatchSink;
import io.github.resilience4j.circuitbreaker.annotation.CircuitBreaker;
import jakarta.mail.internet.MimeMessage;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.mail.javamail.JavaMailSender;
import org.springframework.mail.javamail.MimeMessageHelper;
import org.springframework.stereotype.Service;

import java.time.Instant;

@Slf4j
@Service
public class EmailDispatchService {

    private final JavaMailSender mailSender;
    private final ClickHouseBatchSink telemetrySink;
    private final KafkaTemplate<String, Object> kafkaTemplate;

    public EmailDispatchService(JavaMailSender mailSender,
                                ClickHouseBatchSink telemetrySink,
                                KafkaTemplate<String, Object> kafkaTemplate) {
        this.mailSender = mailSender;
        this.telemetrySink = telemetrySink;
        this.kafkaTemplate = kafkaTemplate;
    }

    @CircuitBreaker(name = "emailEspBreaker", fallbackMethod = "fallbackToRetry")
    public void send(MessageEvent event) {
        long start = System.currentTimeMillis();
        try {
            MimeMessage message = mailSender.createMimeMessage();
            MimeMessageHelper helper = new MimeMessageHelper(message, false, "UTF-8");
            helper.setFrom(event.senderId());
            helper.setTo(event.recipient());
            helper.setSubject(event.subject() != null ? event.subject() : "Notification");
            helper.setText(event.body(), true);

            mailSender.send(message);

            telemetrySink.record(new TelemetryEvent(
                    Instant.now(), event.tenantId(), event.batchId(), event.messageId(),
                    "EMAIL", event.trafficType(), "AWS_SES", event.recipient(),
                    event.senderId(), "SENT", "", "000",
                    System.currentTimeMillis() - start, 1
            ));
        } catch (Exception ex) {
            throw new EmailDispatchException("SMTP dispatch error", ex);
        }
    }

    public void fallbackToRetry(MessageEvent event, Throwable cause) {
        log.warn("Email circuit open/failed for message {}: {}", event.messageId(), cause.getMessage());
        telemetrySink.record(new TelemetryEvent(
                Instant.now(), event.tenantId(), event.batchId(), event.messageId(),
                "EMAIL", event.trafficType(), "AWS_SES", event.recipient(),
                event.senderId(), "UNDELIV", "", "ESP_FAIL", 0, 1
        ));
        kafkaTemplate.send(KafkaConfig.TOPIC_RETRY_DLQ, event.messageId().toString(), event);
    }

    public static class EmailDispatchException extends RuntimeException {
        public EmailDispatchException(String message, Throwable cause) {
            super(message, cause);
        }
    }
}
