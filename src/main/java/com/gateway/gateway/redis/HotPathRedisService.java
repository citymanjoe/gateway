package com.gateway.gateway.redis;

import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Service;
import java.time.Duration;
import java.time.Instant;
import java.util.Collections;
import java.util.Map;
import java.util.UUID;

@Service
public class HotPathRedisService {

    private final StringRedisTemplate redis;

    // Lua 1: Atomic Wallet Deduction (prevents negative balances under 35k RPS concurrency)
    private static final DefaultRedisScript<Long> DEDUCT_WALLET_SCRIPT = new DefaultRedisScript<>("""
        local bal = tonumber(redis.call('GET', KEYS[1]) or '0')
        local cost = tonumber(ARGV[1])
        if bal < cost then
            return -1
        end
        return redis.call('DECRBY', KEYS[1], cost)
        """, Long.class);

    // Lua 2: Sliding-Second Token Bucket per SMPP Bind
    private static final DefaultRedisScript<Long> ACQUIRE_TPS_SCRIPT = new DefaultRedisScript<>("""
        local key = KEYS[1]
        local limit = tonumber(ARGV[1])
        local current = tonumber(redis.call('GET', key) or '0')
        if current >= limit then
            return 0
        end
        local nextVal = redis.call('INCR', key)
        if nextVal == 1 then
            redis.call('EXPIRE', key, 2)
        end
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

    // 2. Atomic Quota Deduction (in micro-currency units, e.g., 10000 = 1.00)
    public boolean deductBalance(UUID tenantId, long microCost) {
        String key = "wallet:bal:" + tenantId;
        Long remaining = redis.execute(DEDUCT_WALLET_SCRIPT, Collections.singletonList(key), String.valueOf(microCost));
        return remaining >= 0;
    }

    public void refundBalance(UUID tenantId, long microCost) {
        redis.opsForValue().increment("wallet:bal:" + tenantId, microCost);
    }

    // 3. MNP & Prefix Carrier Resolution (MTN, GLO, AIRTEL)
    public String resolveSmsCarrier(String msisdn) {
        // Check Mobile Number Portability (MNP) override hash first
        Object portedCarrier = redis.opsForHash().get("mnp:ported", msisdn);
        if (portedCarrier != null) {
            return portedCarrier.toString();
        }
        // Fallback to Nigerian MSISDN prefix table
        if (msisdn.startsWith("234803") || msisdn.startsWith("234806") || msisdn.startsWith("234703") || msisdn.startsWith("234810")) {
            return "MTN";
        } else if (msisdn.startsWith("234805") || msisdn.startsWith("234807") || msisdn.startsWith("234811") || msisdn.startsWith("234905")) {
            return "GLO";
        } else if (msisdn.startsWith("234802") || msisdn.startsWith("234808") || msisdn.startsWith("234708") || msisdn.startsWith("234812")) {
            return "AIRTEL";
        }
        return "MTN"; // Default aggregator route
    }

    // 4. DND Registry Check (NCC Compliance for Promotional SMS)
    public boolean isDndRegistered(String msisdn) {
        Boolean isMember = redis.opsForSet().isMember("dnd:global:set", msisdn);
        return Boolean.TRUE.equals(isMember);
    }

    // 5. SMPP Per-Bind TPS Limiter
    public boolean acquireBindTps(String bindId, int maxTps) {
        String key = "rl:bind:" + bindId + ":" + Instant.now().getEpochSecond();
        Long allowed = redis.execute(ACQUIRE_TPS_SCRIPT, Collections.singletonList(key), String.valueOf(maxTps));
        return allowed == 1L;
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
