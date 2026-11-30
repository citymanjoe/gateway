package com.gateway.gateway;

import com.gateway.gateway.model.MessageEvent;
import com.gateway.gateway.smpp.SmppPduCodec;
import com.gateway.gateway.smpp.SmppTrxSession;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;

class SmppSessionUnitTest {

    private ServerSocket mockSmscServer;
    private int smscPort;
    private final AtomicBoolean serverRunning = new AtomicBoolean(true);

    @BeforeEach
    void startMockSmsc() throws Exception {
        mockSmscServer = new ServerSocket(0); // Ephemeral free port
        smscPort = mockSmscServer.getLocalPort();
    }

    @AfterEach
    void stopMockSmsc() throws Exception {
        serverRunning.set(false);
        mockSmscServer.close();
    }

    @Test
    void shouldBindSubmitAsyncAndCorrelateSubmitSmRespAndDlr() throws Exception {
        CountDownLatch dlrReceivedLatch = new CountDownLatch(1);
        CopyOnWriteArrayList<SmppTrxSession.SubmitAck> acks = new CopyOnWriteArrayList<>();
        CopyOnWriteArrayList<String> receivedDlrs = new CopyOnWriteArrayList<>();

        // 1. Start Mock Carrier SMSC Thread (simulates MTN SMPP endpoint)
        Thread.ofVirtual().start(() -> {
            try (Socket client = mockSmscServer.accept();
                 DataInputStream in = new DataInputStream(client.getInputStream());
                 DataOutputStream out = new DataOutputStream(client.getOutputStream())) {

                // Expect bind_transceiver
                SmppPduCodec.Pdu bindReq = SmppPduCodec.readPdu(in);
                assertThat(bindReq.commandId()).isEqualTo(SmppPduCodec.CMD_BIND_TRANSCEIVER);

                // Respond with bind_transceiver_resp (STATUS_ROK)
                out.write(SmppPduCodec.encodePdu(
                        SmppPduCodec.CMD_BIND_TRANSCEIVER_RESP,
                        SmppPduCodec.STATUS_ROK,
                        bindReq.sequenceNumber(),
                        "MTN_SMSC\0".getBytes(StandardCharsets.US_ASCII)
                ));
                out.flush();

                // Read 2 submit_sm packets
                SmppPduCodec.Pdu sub1 = SmppPduCodec.readPdu(in);
                SmppPduCodec.Pdu sub2 = SmppPduCodec.readPdu(in);

                // Ack packet 1 with OK + carrier_msg_id
                out.write(SmppPduCodec.encodePdu(
                        SmppPduCodec.CMD_SUBMIT_SM_RESP,
                        SmppPduCodec.STATUS_ROK,
                        sub1.sequenceNumber(),
                        "mtn-msg-99881\0".getBytes(StandardCharsets.US_ASCII)
                ));

                // Ack packet 2 with ESME_RTHROTTLED (0x58)
                out.write(SmppPduCodec.encodePdu(
                        SmppPduCodec.CMD_SUBMIT_SM_RESP,
                        SmppPduCodec.STATUS_RTHROTTLED,
                        sub2.sequenceNumber(),
                        new byte[0]
                ));

                // Push async deliver_sm (DLR) for packet 1
                byte[] dlrText = "id:mtn-msg-99881 sub:001 dlvrd:001 stat:DELIVERED err:000".getBytes(StandardCharsets.US_ASCII);
                out.write(SmppPduCodec.encodePdu(
                        SmppPduCodec.CMD_DELIVER_SM,
                        0,
                        777,
                        dlrText
                ));
                out.flush();

                // Verify session immediately sends deliver_sm_resp
                SmppPduCodec.Pdu dlrResp = SmppPduCodec.readPdu(in);
                assertThat(dlrResp.commandId()).isEqualTo(SmppPduCodec.CMD_DELIVER_SM_RESP);
                assertThat(dlrResp.sequenceNumber()).isEqualTo(777);

            } catch (Exception ignored) {
            }
        });

        // 2. Initialize SmppTrxSession with windowSize = 2
        var spec = new SmppTrxSession.BindSpec(
                "mtn_test_01", "MTN", "127.0.0.1", smscPort,
                "test_user", "test_pass", 500, 2
        );

        SmppTrxSession session = new SmppTrxSession(
                spec,
                (sess, ack) -> acks.add(ack),
                (carrier, body) -> {
                    receivedDlrs.add(new String(body, StandardCharsets.US_ASCII));
                    dlrReceivedLatch.countDown();
                }
        );
        session.start();

        // Wait until bind handshake completes
        long deadline = System.currentTimeMillis() + 3000;
        while (!session.isHealthy() && System.currentTimeMillis() < deadline) {
            Thread.sleep(20);
        }
        assertThat(session.isHealthy()).isTrue();

        // 3. Submit 2 messages asynchronously
        MessageEvent msg1 = sampleSmsEvent("2348031234567", "OTP: 492011");
        MessageEvent msg2 = sampleSmsEvent("2348037654321", "OTP: 883920");

        assertThat(session.submitAsync(msg1)).isTrue();
        assertThat(session.submitAsync(msg2)).isTrue();

        // 4. Assert async ACKs and DLR delivery
        assertThat(dlrReceivedLatch.await(3, TimeUnit.SECONDS)).isTrue();
        assertThat(acks).hasSize(2);

        SmppTrxSession.SubmitAck firstAck = acks.stream()
                .filter(a -> a.event().messageId().equals(msg1.messageId()))
                .findFirst().orElseThrow();
        assertThat(firstAck.status()).isEqualTo(SmppPduCodec.STATUS_ROK);
        assertThat(firstAck.carrierMsgId()).isEqualTo("mtn-msg-99881");

        SmppTrxSession.SubmitAck secondAck = acks.stream()
                .filter(a -> a.event().messageId().equals(msg2.messageId()))
                .findFirst().orElseThrow();
        assertThat(secondAck.status()).isEqualTo(SmppPduCodec.STATUS_RTHROTTLED);

        assertThat(receivedDlrs).singleElement()
                .asString()
                .contains("id:mtn-msg-99881")
                .contains("stat:DELIVERED");
    }

    private MessageEvent sampleSmsEvent(String msisdn, String body) {
        return new MessageEvent(
                UUID.randomUUID(), UUID.randomUUID(), UUID.randomUUID(),
                "SMS", "TRANSACTIONAL", "MTN", "MyBank", msisdn,
                null, body, null, 1, Instant.now()
        );
    }
}
