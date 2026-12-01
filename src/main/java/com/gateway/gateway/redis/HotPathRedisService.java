package com.gateway.gateway.redis;

import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Service;
import java.time.Duration;
import java.time.Instant;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.UUID;

@Service
public class HotPathRedisService {

    private final StringRedisTemplate redis;

    // Atomic wallet mutation + ledger event. A single Lua transaction keeps the
    // hot-path balance and the reconciliation stream consistent.
    private static final DefaultRedisScript<Long> APPLY_WALLET_DELTA_SCRIPT = new DefaultRedisScript<>("""
        local key = KEYS[1]
        local stream = KEYS[2]
        local current = tonumber(redis.call('GET', key) or '0')
        local delta = tonumber(ARGV[1])
        local next = current + delta

        if next < 0 then
            return -1
        end

        redis.call('SET', key, next)
        redis.call('XADD', stream, '*',
            'tenantId', ARGV[2],
            'batchId', ARGV[3],
            'deltaMicros', ARGV[1],
            'reason', ARGV[4],
            'timestamp', ARGV[5])
        return next
        """, Long.class);

    // Rolling one-second TPS window per SMPP bind.
    private static final DefaultRedisScript<Long> ACQUIRE_TPS_SCRIPT = new DefaultRedisScript<>("""
        local key = KEYS[1]
        local now = tonumber(ARGV[1])
        local limit = tonumber(ARGV[2])
        local member = ARGV[3]

        redis.call('ZREMRANGEBYSCORE', key, 0, now - 1000)
        local current = redis.call('ZCARD', key)

        if current >= limit then
            return 0
        end

        redis.call('ZADD', key, now, member)
        redis.call('EXPIRE', key, 2)
        return 1
        """, Long.class);

    public HotPathRedisService(StringRedisTemplate redis) {
        this.redis = redis;
    }

    // 1. Idempotency check
    public boolean tryClaimIdempotency(UUID tenantId, String clientMsgId) {
        String key = "dedup:" + tenantId + ":" + clientMsgId;
        Boolean acquired = redis.opsForValue().setIfAbsent(key, "1", Duration.ofHours(24));
        return Boolean.TRUE.equals(acquired);
    }
    /**
     * Releases a claim when Kafka rejected the message after the HTTP request
     * was accepted. Successful claims remain for the full idempotency TTL.
     */
    public void releaseIdempotency(UUID tenantId, String clientMsgId) {
        redis.delete("dedup:" + tenantId + ":" + clientMsgId);
    }


    // 2. Atomic wallet mutation (in micro-currency units, e.g. 10,000 = 1.00 NGN)
    public boolean deductBalance(UUID tenantId, long microCost) {
        return applyWalletDelta(tenantId, null, -microCost, "BATCH_DEDUCTION");
    }

    public boolean deductBalance(UUID tenantId, UUID batchId, long microCost) {
        return applyWalletDelta(tenantId, batchId, -microCost, "BATCH_DEDUCTION");
    }

    public void refundBalance(UUID tenantId, long microCost) {
        refundBalance(tenantId, null, microCost, "REFUND");
    }

    public void refundBalance(UUID tenantId, UUID batchId, long microCost, String reason) {
        if (!applyWalletDelta(tenantId, batchId, microCost, reason)) {
            throw new IllegalStateException("Wallet mutation failed for tenant " + tenantId);
        }
    }

    private boolean applyWalletDelta(UUID tenantId, UUID batchId, long deltaMicros, String reason) {
        String balanceKey = "wallet:bal:" + tenantId;
        String batchIdValue = batchId == null ? "" : batchId.toString();

        Long result = redis.execute(
                APPLY_WALLET_DELTA_SCRIPT,
                List.of(balanceKey, "wallet:ledger:stream"),
                String.valueOf(deltaMicros),
                tenantId.toString(),
                batchIdValue,
                reason,
                Instant.now().toString()
        );
        return result != null && result >= 0;
    }

    // 3. MNP & Prefix Carrier Resolution (MTN, GLO, AIRTEL)
    public String resolveSmsCarrier(String msisdn) {
        // Check Mobile Number Portability (MNP) override hash first
        Object portedCarrier = redis.opsForHash().get("mnp:ported", msisdn);
        if (portedCarrier != null) {
            return portedCarrier.toString();
        }
        // Fallback to Nigerian MSISDN prefix table
        if (msisdn.startsWith("234803") || msisdn.startsWith("234806")
                || msisdn.startsWith("234703") || msisdn.startsWith("234706")
                || msisdn.startsWith("234810") || msisdn.startsWith("234813")
                || msisdn.startsWith("234814") || msisdn.startsWith("234816")
                || msisdn.startsWith("234903") || msisdn.startsWith("234906")) {
            return "MTN";
        } else if (msisdn.startsWith("234805") || msisdn.startsWith("234807")
                || msisdn.startsWith("234811") || msisdn.startsWith("234815")
                || msisdn.startsWith("234905")) {
            return "GLO";
        } else if (msisdn.startsWith("234802") || msisdn.startsWith("234808")
                || msisdn.startsWith("234708") || msisdn.startsWith("234701")
                || msisdn.startsWith("234812") || msisdn.startsWith("234901")) {
            return "AIRTEL";
        } else if (msisdn.startsWith("234809") || msisdn.startsWith("234817")
                || msisdn.startsWith("234818") || msisdn.startsWith("234908")
                || msisdn.startsWith("234909")) {
            return "9MOBILE";
        }
        return "MTN"; // Preserve the existing default aggregator route
    }

    // 4. DND Registry Check (NCC Compliance for Promotional SMS)
    public boolean isDndRegistered(String msisdn) {
        Boolean isMember = redis.opsForSet().isMember("dnd:global:set", msisdn);
        return Boolean.TRUE.equals(isMember);
    }

    // 5. SMPP Per-Bind TPS Limiter
    public boolean acquireBindTps(String bindId, int maxTps) {
        long now = System.currentTimeMillis();
        String key = "rl:bind:" + bindId;
        String member = now + ":" + UUID.randomUUID();
        Long allowed = redis.execute(
                ACQUIRE_TPS_SCRIPT,
                Collections.singletonList(key),
                String.valueOf(now),
                String.valueOf(maxTps),
                member
        );
        return Long.valueOf(1L).equals(allowed);
    }

    // 6. Store & Retrieve DLR Correlation Metadata (72h TTL)
    public void storeDlrCorrelation(String carrier, String carrierMsgId, Map<String, String> meta) {
        String key = "dlr:" + carrier + ":" + carrierMsgId;
        redis.opsForHash().putAll(key, meta);
        redis.expire(key, Duration.ofHours(72));
    }

    public Map<Object, Object> getDlrCorrelation(String carrier, String carrierMsgId) {
        return redis.opsForHash().entries("dlr:" + carrier + ":" + carrierMsgId);
    }

    public void recordLedgerDelta(UUID tenantId, UUID batchId, long deltaMicros, String reason) {
        redis.opsForStream().add("wallet:ledger:stream", Map.of(
                "tenantId", tenantId.toString(),
                "batchId", batchId != null ? batchId.toString() : "",
                "deltaMicros", String.valueOf(deltaMicros),
                "reason", reason,
                "timestamp", Instant.now().toString()
        ));
    }
}
