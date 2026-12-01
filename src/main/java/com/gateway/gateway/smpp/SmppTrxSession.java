package com.gateway.gateway.smpp;

import com.gateway.gateway.model.MessageEvent;
import com.gateway.gateway.metrics.SmppMetricsRecorder;
import lombok.extern.slf4j.Slf4j;

import java.io.*;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.time.Instant;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiConsumer;

@Slf4j
public class SmppTrxSession {

    public record BindSpec(String bindId, String carrier, String host, int port,
                           String systemId, String password, int maxTps, int windowSize) {}

    public record SubmitAck(MessageEvent event, String bindId, String carrier,
                            String carrierMsgId, int status, long latencyMs, Throwable error) {}

    private record InFlightEntry(MessageEvent event, long sentAtMillis, ScheduledFuture<?> timeoutTask) {}

    private final BindSpec spec;
    private final Semaphore windowSemaphore;
    private final ConcurrentHashMap<Integer, InFlightEntry> inflightMap = new ConcurrentHashMap<>();
    private final BlockingQueue<byte[]> outboundQueue;
    private final AtomicInteger sequenceGen = new AtomicInteger(1);
    private final AtomicInteger inflightCount = new AtomicInteger(0);
    private final AtomicBoolean connected = new AtomicBoolean(false);
    private final ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(2);

    private final BiConsumer<SmppTrxSession, SubmitAck> onSubmitAck;
    private final BiConsumer<String, byte[]> onDeliverSm;
    private final SmppMetricsRecorder metricsRecorder;

    public SmppTrxSession(BindSpec spec,
                          BiConsumer<SmppTrxSession, SubmitAck> onSubmitAck,
                          BiConsumer<String, byte[]> onDeliverSm) {
        this(spec, onSubmitAck, onDeliverSm, null);
    }

    public SmppTrxSession(BindSpec spec,
                          BiConsumer<SmppTrxSession, SubmitAck> onSubmitAck,
                          BiConsumer<String, byte[]> onDeliverSm,
                          SmppMetricsRecorder metricsRecorder) {
        this.spec = spec;
        this.windowSemaphore = new Semaphore(spec.windowSize());
        this.outboundQueue = new LinkedBlockingQueue<>(Math.max(spec.windowSize() * 4, 16));
        this.onSubmitAck = onSubmitAck;
        this.onDeliverSm = onDeliverSm;
        this.metricsRecorder = metricsRecorder;
        if (metricsRecorder != null) {
            metricsRecorder.registerBindGauges(
                    spec.carrier(), spec.bindId(), connected, inflightCount, spec.windowSize());
        }
    }

    public void start() {
        Thread.ofVirtual().name("smpp-supervisor-" + spec.bindId()).start(this::connectionLoop);
    }

    private void connectionLoop() {
        long backoffMs = 500;
        while (!Thread.currentThread().isInterrupted()) {
            try {
                connectAndRun();
                backoffMs = 500;
            } catch (Exception e) {
                connected.set(false);
                drainInflightOnFailure(e);
                log.warn("[{}] SMPP bind disconnected ({}), retrying in {}ms", spec.bindId(), e.getMessage(), backoffMs);
                try {
                    Thread.sleep(backoffMs);
                    backoffMs = Math.min(backoffMs * 2, 30_000);
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    break;
                }
            }
        }
    }

    private void connectAndRun() throws Exception {
        try (Socket socket = new Socket()) {
            socket.setTcpNoDelay(true);
            socket.setKeepAlive(true);
            socket.connect(new InetSocketAddress(spec.host(), spec.port()), 10_000);

            DataOutputStream out = new DataOutputStream(new BufferedOutputStream(socket.getOutputStream()));
            DataInputStream in = new DataInputStream(new BufferedInputStream(socket.getInputStream()));

            // 1. Handshake: bind_transceiver
            int bindSeq = nextSequence();
            out.write(SmppPduCodec.encodePdu(
                    SmppPduCodec.CMD_BIND_TRANSCEIVER, 0, bindSeq,
                    SmppPduCodec.encodeBindTrxBody(spec.systemId(), spec.password())
            ));
            out.flush();

            socket.setSoTimeout(10_000);
            SmppPduCodec.Pdu resp = SmppPduCodec.readPdu(in);
            if (resp.commandId() != SmppPduCodec.CMD_BIND_TRANSCEIVER_RESP
                    || resp.commandStatus() != SmppPduCodec.STATUS_ROK) {
                throw new IOException("Bind rejected by carrier, status=0x" + Integer.toHexString(resp.commandStatus()));
            }
            socket.setSoTimeout(0); // Clear timeout for persistent streaming

            connected.set(true);
            log.info("[{}] Connected TRX bind to {} ({}:{})", spec.bindId(), spec.carrier(), spec.host(), spec.port());

            // 2. Heartbeat every 30s (enquire_link)
            ScheduledFuture<?> heartbeat = scheduler.scheduleAtFixedRate(() -> {
                if (connected.get()) {
                    outboundQueue.offer(SmppPduCodec.encodePdu(
                            SmppPduCodec.CMD_ENQUIRE_LINK, 0, nextSequence(), null));
                }
            }, 30, 30, TimeUnit.SECONDS);

            // 3. Dedicated Writer Virtual Thread
            Thread writer = Thread.ofVirtual().start(() -> {
                try {
                    while (connected.get() && !socket.isClosed()) {
                        byte[] frame = outboundQueue.poll(1, TimeUnit.SECONDS);
                        if (frame != null) {
                            out.write(frame);
                            if (outboundQueue.isEmpty()) {
                                out.flush(); // Batch-flush when queue drains
                            }
                        }
                    }
                } catch (Exception e) {
                    try { socket.close(); } catch (IOException ignored) {}
                }
            });

            // 4. Reader Loop on current Virtual Thread
            try {
                while (connected.get()) {
                    SmppPduCodec.Pdu pdu = SmppPduCodec.readPdu(in);
                    handleIncomingPdu(pdu);
                }
            } finally {
                connected.set(false);
                heartbeat.cancel(true);
                writer.interrupt();
            }
        }
    }

    public boolean submitAsync(MessageEvent event) throws InterruptedException {
        if (!connected.get()) {
            return false;
        }
        // Acquire sliding window slot (blocks up to 200ms if 100 packets are already in flight)
        if (!windowSemaphore.tryAcquire(200, TimeUnit.MILLISECONDS)) {
            return false;
        }

        int seq = nextSequence();
        long now = Instant.now().toEpochMilli();

        // Guard against silent carrier packet drops
        ScheduledFuture<?> timeoutTask = scheduler.schedule(() -> {
            InFlightEntry expired = inflightMap.remove(seq);
            if (expired != null) {
                inflightCount.decrementAndGet();
                windowSemaphore.release();
                onSubmitAck.accept(this, new SubmitAck(
                        expired.event(), spec.bindId(), spec.carrier(),
                        "", -1, System.currentTimeMillis() - expired.sentAtMillis(),
                        new TimeoutException("submit_sm_resp timeout")
                ));
            }
        }, 10, TimeUnit.SECONDS);

        inflightMap.put(seq, new InFlightEntry(event, now, timeoutTask));
        inflightCount.incrementAndGet();

        try {
            byte[] body = SmppPduCodec.encodeSubmitSmBody(event.senderId(), event.recipient(), event.body());
            byte[] frame = SmppPduCodec.encodePdu(SmppPduCodec.CMD_SUBMIT_SM, 0, seq, body);
            if (!outboundQueue.offer(frame, 500, TimeUnit.MILLISECONDS)) {
                throw new IllegalStateException("SMPP outbound buffer saturated");
            }
            return true;
        } catch (Exception e) {
            if (inflightMap.remove(seq) != null) {
                inflightCount.decrementAndGet();
                timeoutTask.cancel(false);
                windowSemaphore.release();
            }
            return false;
        }
    }

    private void handleIncomingPdu(SmppPduCodec.Pdu pdu) {
        switch (pdu.commandId()) {
            case SmppPduCodec.CMD_SUBMIT_SM_RESP -> {
                InFlightEntry entry = inflightMap.remove(pdu.sequenceNumber());
                if (entry != null) {
                    inflightCount.decrementAndGet();
                    entry.timeoutTask().cancel(false);
                    windowSemaphore.release(); // Free slot immediately

                    String carrierMsgId = (pdu.commandStatus() == SmppPduCodec.STATUS_ROK && pdu.body().length > 0)
                            ? SmppPduCodec.readCString(pdu.body(), 0)
                            : "";

                    long latencyMs = Instant.now().toEpochMilli() - entry.sentAtMillis();
                    if (metricsRecorder != null) {
                        metricsRecorder.recordSubmitResp(spec.carrier(), spec.bindId(), pdu.commandStatus(), latencyMs);
                    }
                    onSubmitAck.accept(this, new SubmitAck(
                            entry.event(), spec.bindId(), spec.carrier(),
                            carrierMsgId, pdu.commandStatus(), latencyMs, null
                    ));
                }
            }
            case SmppPduCodec.CMD_DELIVER_SM -> {
                // Immediately acknowledge deliver_sm so MTN/Airtel does not retransmit DLR
                outboundQueue.offer(SmppPduCodec.encodePdu(
                        SmppPduCodec.CMD_DELIVER_SM_RESP, SmppPduCodec.STATUS_ROK,
                        pdu.sequenceNumber(), new byte[]{0x00}
                ));
                onDeliverSm.accept(spec.carrier(), pdu.body());
            }
            case SmppPduCodec.CMD_ENQUIRE_LINK -> outboundQueue.offer(SmppPduCodec.encodePdu(
                    SmppPduCodec.CMD_ENQUIRE_LINK_RESP, SmppPduCodec.STATUS_ROK, pdu.sequenceNumber(), null
            ));
        }
    }

    private void drainInflightOnFailure(Throwable cause) {
        inflightMap.forEach((seq, entry) -> {
            if (inflightMap.remove(seq) != null) {
                inflightCount.decrementAndGet();
                entry.timeoutTask().cancel(false);
                windowSemaphore.release();
                onSubmitAck.accept(this, new SubmitAck(
                        entry.event(), spec.bindId(), spec.carrier(),
                        "", -1, 0, cause
                ));
            }
        });
    }

    public boolean isHealthy() {
        return connected.get() && windowSemaphore.availablePermits() > 0;
    }

    public BindSpec getSpec() { return spec; }

    private int nextSequence() {
        return sequenceGen.updateAndGet(curr -> (curr >= 0x7FFFFFFF) ? 1 : curr + 1);
    }
}
