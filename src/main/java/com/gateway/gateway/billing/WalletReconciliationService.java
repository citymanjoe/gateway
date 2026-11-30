package com.gateway.gateway.billing;

import jakarta.annotation.PostConstruct;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.connection.stream.*;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.util.*;

@Slf4j
@Service
public class WalletReconciliationService {

    private static final String STREAM_KEY = "wallet:ledger:stream";
    private static final String CONSUMER_GROUP = "cg-ledger-sync";
    private static final String CONSUMER_NAME = "sync-worker-" + UUID.randomUUID().toString().substring(0, 8);
    private static final BigDecimal MICROS_DIVISOR = BigDecimal.valueOf(10_000L);

    private final StringRedisTemplate redis;
    private final JdbcTemplate jdbcTemplate;

    public WalletReconciliationService(StringRedisTemplate redis, JdbcTemplate jdbcTemplate) {
        this.redis = redis;
        this.jdbcTemplate = jdbcTemplate;
    }

    @PostConstruct
    public void initStreamGroup() {
        try {
            redis.opsForStream().createGroup(STREAM_KEY, ReadOffset.from("0-0"), CONSUMER_GROUP);
        } catch (Exception ignored) {
            // Consumer group already exists
        }
    }

    /**
     * Drains up to 5,000 balance mutations every 5 seconds and commits them
     * in a single PostgreSQL batch transaction.
     */
    @Scheduled(fixedDelay = 5000)
    @Transactional
    public void syncLedgerStreamToPostgres() {
        @SuppressWarnings("unchecked")
        List<MapRecord<String, Object, Object>> records = redis.opsForStream().read(
                Consumer.from(CONSUMER_GROUP, CONSUMER_NAME),
                StreamReadOptions.empty().count(5_000).block(Duration.ofMillis(200)),
                StreamOffset.create(STREAM_KEY, ReadOffset.lastConsumed())
        );

        if (records == null || records.isEmpty()) {
            return;
        }

        String insertSql = """
            INSERT INTO wallet_ledger (tenant_id, batch_id, delta_amount, reason, created_at)
            VALUES (?::uuid, NULLIF(?, '')::uuid, ?, ?, ?)
            """;

        List<Object[]> batchArgs = new ArrayList<>(records.size());
        List<RecordId> ackIds = new ArrayList<>(records.size());

        for (MapRecord<String, Object, Object> record : records) {
            Map<Object, Object> body = record.getValue();
            long deltaMicros = Long.parseLong(body.get("deltaMicros").toString());
            BigDecimal deltaAmount = BigDecimal.valueOf(deltaMicros)
                    .divide(MICROS_DIVISOR, 4, RoundingMode.HALF_UP);

            batchArgs.add(new Object[]{
                    body.get("tenantId").toString(),
                    body.getOrDefault("batchId", "").toString(),
                    deltaAmount,
                    body.get("reason").toString(),
                    Timestamp.from(Instant.parse(body.get("timestamp").toString()))
            });
            ackIds.add(record.getId());
        }

        jdbcTemplate.batchUpdate(insertSql, batchArgs);

        // Acknowledge and trim processed stream entries to cap Redis RAM usage
        redis.opsForStream().acknowledge(STREAM_KEY, CONSUMER_GROUP, ackIds.toArray(new RecordId[0]));
        redis.opsForStream().trim(STREAM_KEY, 100_000, true);

        log.debug("Reconciled {} wallet ledger entries to PostgreSQL", records.size());
    }

    /**
     * Periodic integrity audit (every 5 minutes): compares the authoritative
     * PostgreSQL SUM(delta_amount) against the live Redis balance key for active tenants.
     */
    @Scheduled(fixedRate = 300_000)
    public void auditBalanceDrift() {
        // Skip audit if un-synced events are still queued in the stream
        Long pending = redis.opsForStream().size(STREAM_KEY);
        if (pending != null && pending > 0) {
            return;
        }

        String auditSql = """
            SELECT tenant_id, COALESCE(SUM(delta_amount), 0) AS ledger_balance
            FROM wallet_ledger
            GROUP BY tenant_id
            """;

        jdbcTemplate.query(auditSql, rs -> {
            String tenantId = rs.getString("tenant_id");
            BigDecimal pgBalance = rs.getBigDecimal("ledger_balance");
            long expectedMicros = pgBalance.multiply(MICROS_DIVISOR).longValue();

            String redisVal = redis.opsForValue().get("wallet:bal:" + tenantId);
            if (redisVal != null) {
                long actualMicros = Long.parseLong(redisVal);
                long drift = actualMicros - expectedMicros;
                if (Math.abs(drift) > 100) { // Tolerance for in-flight 5s window
                    log.error("Wallet drift detected for tenant {}: Redis={} micros, Postgres={} micros (drift={})",
                            tenantId, actualMicros, expectedMicros, drift);
                }
            }
        });
    }
}
