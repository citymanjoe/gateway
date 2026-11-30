package com.gateway.gateway.telemetry;

import com.gateway.gateway.model.TelemetryEvent;
import jakarta.annotation.PostConstruct;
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

    @Value("${gateway.clickhouse.url}")
    private String clickHouseUrl;

    private final BlockingQueue<TelemetryEvent> buffer = new LinkedBlockingQueue<>(200_000);
    private final ScheduledExecutorService flusher = Executors.newSingleThreadScheduledExecutor();

    @PostConstruct
    public void startFlusher() {
        flusher.scheduleAtFixedRate(this::flushBatch, 1, 1, TimeUnit.SECONDS);
    }

    public void record(TelemetryEvent event) {
        if (!buffer.offer(event)) {
            log.error("Telemetry buffer full; dropping metric event for {}", event.messageId());
        }
        if (buffer.size() >= 5_000) {
            Thread.ofVirtual().start(this::flushBatch);
        }
    }

    private synchronized void flushBatch() {
        if (buffer.isEmpty()) return;

        List<TelemetryEvent> batch = new ArrayList<>(10_000);
        buffer.drainTo(batch, 10_000);

        String sql = """
            INSERT INTO gateway_telemetry.message_events
            (event_time, tenant_id, batch_id, message_id, channel, traffic_type,
             carrier, recipient_raw, sender_id, status, carrier_msg_id, error_code, latency_ms, segments)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """;

        try (Connection conn = DriverManager.getConnection(clickHouseUrl);
             PreparedStatement ps = conn.prepareStatement(sql)) {

            for (TelemetryEvent e : batch) {
                ps.setTimestamp(1, Timestamp.from(e.eventTime()));
                ps.setObject(2, e.tenantId());
                ps.setObject(3, e.batchId());
                ps.setObject(4, e.messageId());
                ps.setString(5, e.channel());
                ps.setString(6, e.trafficType());
                ps.setString(7, e.carrier());
                ps.setString(8, e.recipient());
                ps.setString(9, e.senderId());
                ps.setString(10, e.status());
                ps.setString(11, e.carrierMsgId());
                ps.setString(12, e.errorCode());
                ps.setLong(13, e.latencyMs());
                ps.setInt(14, e.segments());
                ps.addBatch();
            }
            ps.executeBatch();
        } catch (SQLException ex) {
            log.error("Failed flushing {} telemetry events to ClickHouse", batch.size(), ex);
        }
    }
}
