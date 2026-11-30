package com.gateway.gateway.model;

import java.time.Instant;
import java.util.UUID;

// ClickHouse Telemetry & DLR Event
public record TelemetryEvent(
        Instant eventTime,
        UUID tenantId,
        UUID batchId,
        UUID messageId,
        String channel,
        String trafficType,
        String carrier,
        String recipient,
        String senderId,
        String status,          // QUEUED, SENT, DELIVERED, UNDELIV, REJECTED, DND_BLOCKED
        String carrierMsgId,
        String errorCode,
        long latencyMs,
        int segments
) {}