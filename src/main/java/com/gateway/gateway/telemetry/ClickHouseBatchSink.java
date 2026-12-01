package com.gateway.gateway.telemetry;

import com.gateway.gateway.model.TelemetryEvent;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.sql.*;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.*;

@Slf4j
@Component
public class ClickHouseBatchSink {

    private static final int MAX_BUFFER_SIZE = 200_000;
    private static final int BATCH_SIZE = 10_000;

    @Value("${gateway.clickhouse.url}")
    private String clickHouseUrl;

    private final BlockingQueue<TelemetryEvent> buffer = new LinkedBlockingQueue<>(MAX_BUFFER_SIZE);
    private final ScheduledExecutorService flusher = Executors.newSingleThreadScheduledExecutor(r -> {
        Thread thread = new Thread(r, "clickhouse-telemetry-flusher");
        thread.setDaemon(true);
        return thread;
    });

    @PostConstruct
    public void startFlusher() {
        flusher.scheduleWithFixedDelay(this::flushBatchSafely, 1, 1, TimeUnit.SECONDS);
    }

    public void record(TelemetryEvent event) {
        if (!buffer.offer(event)) {
            log.error("Telemetry buffer full; dropping event for message {}", event.messageId());
        }
    }

    private void flushBatchSafely() {
        try {
            flushBatch();
        } catch (Throwable ex) {
            log.error("Unexpected telemetry flush failure", ex);
        }
    }

    private synchronized void flushBatch() {
        if (buffer.isEmpty()) {
            return;
        }

        List<TelemetryEvent> batch = new ArrayList<>(BATCH_SIZE);
        buffer.drainTo(batch, BATCH_SIZE);

        String sql = """
            INSERT INTO gateway_telemetry.message_events
            (event_time, tenant_id, batch_id, message_id, channel, traffic_type,
             carrier, recipient_raw, sender_id, status, carrier_msg_id, error_code, latency_ms, segments)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """;

        try (Connection conn = DriverManager.getConnection(clickHouseUrl);
             PreparedStatement ps = conn.prepareStatement(sql)) {

            for (TelemetryEvent event : batch) {
                ps.setTimestamp(1, Timestamp.from(event.eventTime()));
                ps.setObject(2, event.tenantId());
                ps.setObject(3, event.batchId());
                ps.setObject(4, event.messageId());
                ps.setString(5, event.channel());
                ps.setString(6, event.trafficType());
                ps.setString(7, event.carrier());
                ps.setString(8, event.recipient());
                ps.setString(9, event.senderId());
                ps.setString(10, event.status());
                ps.setString(11, event.carrierMsgId());
                ps.setString(12, event.errorCode());
                ps.setInt(13, Math.toIntExact(Math.max(0, event.latencyMs())));
                ps.setInt(14, event.segments());
                ps.addBatch();
            }
            ps.executeBatch();
        } catch (Exception ex) {
            // Preserve telemetry during transient ClickHouse outages.
            for (TelemetryEvent event : batch) {
                if (!buffer.offer(event)) {
                    log.error("Telemetry buffer overflow while requeueing event {}", event.messageId());
                }
            }
            log.error("Failed flushing {} telemetry events to ClickHouse; batch requeued",
                    batch.size(), ex);
        }
    }

    @PreDestroy
    public void stop() {
        flusher.shutdown();
        try {
            flusher.awaitTermination(5, TimeUnit.SECONDS);
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
        }
        flushBatchSafely();
    }
}
