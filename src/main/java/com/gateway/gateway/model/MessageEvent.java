package com.gateway.gateway.model;

import java.time.Instant;
import java.util.UUID;

// Internal Kafka Event
public record MessageEvent(
        UUID messageId,
        UUID tenantId,
        UUID batchId,
        String channel,
        String trafficType,
        String carrier,     // MTN, GLO, AIRTEL, AWS_SES
        String senderId,
        String recipient,
        String subject,
        String body,
        String webhookUrl,
        int attempt,
        Instant createdAt
) {}

