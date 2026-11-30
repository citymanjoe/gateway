package com.gateway.gateway.metrics;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

@Component
public class SmppMetricsRecorder {

    private final MeterRegistry registry;

    public SmppMetricsRecorder(MeterRegistry registry) {
        this.registry = registry;
    }

    // 1. Register bind health (1 = UP, 0 = DOWN) and in-flight window utilization
    public void registerBindGauges(String carrier, String bindId,
                                   AtomicBoolean connected,
                                   AtomicInteger inflightCount,
                                   int maxWindowSize) {
        Gauge.builder("gateway_smpp_bind_up", connected, c -> c.get() ? 1.0 : 0.0)
                .tag("carrier", carrier)
                .tag("bind_id", bindId)
                .register(registry);

        Gauge.builder("gateway_smpp_window_utilization_ratio", inflightCount,
                        c -> (double) c.get() / Math.max(1, maxWindowSize))
                .tag("carrier", carrier)
                .tag("bind_id", bindId)
                .register(registry);
    }

    // 2. Record submit_sm_resp status codes (0x0 = ROK, 0x58 = ESME_RTHROTTLED) and latency
    public void recordSubmitResp(String carrier, String bindId, int statusCode, long latencyMs) {
        String hexStatus = "0x" + Integer.toHexString(statusCode);
        Counter.builder("gateway_smpp_submit_resp_total")
                .tag("carrier", carrier)
                .tag("bind_id", bindId)
                .tag("status", hexStatus)
                .register(registry)
                .increment();

        Timer.builder("gateway_smpp_submit_latency")
                .tag("carrier", carrier)
                .tag("bind_id", bindId)
                .publishPercentileHistogram()
                .register(registry)
                .record(Duration.ofMillis(latencyMs));
    }
}
