package com.gateway.gateway;

import com.gateway.gateway.billing.WalletReconciliationService;
import com.gateway.gateway.model.DispatchRequest;
import com.gateway.gateway.redis.HotPathRedisService;
import com.gateway.gateway.retry.RetryDlqProcessor;
import com.gateway.gateway.smpp.SmppPduCodec;
import com.gateway.gateway.smpp.SmppTrxSession;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.resttestclient.TestRestTemplate;
import org.springframework.boot.resttestclient.autoconfigure.AutoConfigureTestRestTemplate;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.http.*;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.context.ActiveProfiles;
import org.testcontainers.clickhouse.ClickHouseContainer;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.kafka.ConfluentKafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.math.BigDecimal;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

@Testcontainers
@ActiveProfiles("test")
@AutoConfigureTestRestTemplate
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class GatewayEndToEndIntegrationTest {

    @Container
    static PostgreSQLContainer postgres = new PostgreSQLContainer("postgres:16-alpine")
            .withDatabaseName("gateway_control")
            .withUsername("gateway_user")
            .withPassword("secret");

    @Container
    static ConfluentKafkaContainer kafka = new ConfluentKafkaContainer("confluentinc/cp-kafka:7.6.1");

    @Container
    static GenericContainer<?> redis = new GenericContainer<>(DockerImageName.parse("redis:7.2-alpine"))
            .withExposedPorts(6379);

    @Container
    static ClickHouseContainer clickhouse = new ClickHouseContainer("clickhouse/clickhouse-server:24.3-alpine");

    static ServerSocket mockMtnServer;
    static int mockMtnPort;

    static {
        try {
            mockMtnServer = new ServerSocket(0);
            mockMtnPort = mockMtnServer.getLocalPort();
            startMockMtnServer();
        } catch (Exception ex) {
            throw new ExceptionInInitializerError(ex);
        }
    }

    @BeforeAll
    static void initInfrastructure() throws Exception {
        // Initialize PostgreSQL schema
        try (Connection conn = DriverManager.getConnection(postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword());
             var stmt = conn.createStatement()) {
            stmt.execute("""
                CREATE TABLE wallet_ledger (
                    ledger_id BIGSERIAL PRIMARY KEY,
                    tenant_id UUID NOT NULL,
                    batch_id UUID,
                    delta_amount NUMERIC(14, 4) NOT NULL,
                    reason VARCHAR(50) NOT NULL,
                    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
                );
            """);
        }

        // 3. Initialize ClickHouse database & table
        try (Connection conn = DriverManager.getConnection(clickhouse.getJdbcUrl(), clickhouse.getUsername(), clickhouse.getPassword());
             var stmt = conn.createStatement()) {
            stmt.execute("CREATE DATABASE IF NOT EXISTS gateway_telemetry;");
            stmt.execute("""
                CREATE TABLE gateway_telemetry.message_events (
                    event_date Date DEFAULT toDate(event_time),
                    event_time DateTime64(3, 'UTC'),
                    tenant_id UUID,
                    batch_id UUID,
                    message_id UUID,
                    channel LowCardinality(String),
                    traffic_type LowCardinality(String),
                    carrier LowCardinality(String),
                    recipient_raw String,
                    sender_id String,
                    status LowCardinality(String),
                    carrier_msg_id String,
                    error_code LowCardinality(String),
                    latency_ms UInt32,
                    segments UInt8 DEFAULT 1
                ) ENGINE = MergeTree()
                ORDER BY (tenant_id, channel, event_date, message_id, event_time);
            """);
        }
    }

    @AfterAll
    static void tearDown() throws Exception {
        if (mockMtnServer != null) mockMtnServer.close();
    }

    @DynamicPropertySource
    static void overrideProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", postgres::getJdbcUrl);
        registry.add("spring.datasource.username", postgres::getUsername);
        registry.add("spring.datasource.password", postgres::getPassword);

        registry.add("spring.kafka.bootstrap-servers", kafka::getBootstrapServers);
        registry.add("gateway.kafka.topic-replicas", () -> 1);

        // Configure single-node Redis for test environment
        registry.add("spring.data.redis.host", redis::getHost);
        registry.add("spring.data.redis.port", () -> redis.getMappedPort(6379));

        registry.add("gateway.clickhouse.url", clickhouse::getJdbcUrl);

        // Point MTN SMPP bind config at embedded mock server
        registry.add("gateway.smpp.binds[0].bindId", () -> "mtn_it_01");
        registry.add("gateway.smpp.binds[0].carrier", () -> "MTN");
        registry.add("gateway.smpp.binds[0].host", () -> "127.0.0.1");
        registry.add("gateway.smpp.binds[0].port", () -> mockMtnPort);
        registry.add("gateway.smpp.binds[0].systemId", () -> "it_user");
        registry.add("gateway.smpp.binds[0].password", () -> "it_pass");
        registry.add("gateway.smpp.binds[0].maxTps", () -> 500);
        registry.add("gateway.smpp.binds[0].windowSize", () -> 50);
    }

    @Autowired private TestRestTemplate restTemplate;
    @Autowired private StringRedisTemplate redisTemplate;
    @Autowired private HotPathRedisService hotPathRedisService;
    @Autowired private WalletReconciliationService reconciliationService;
    @Autowired private JdbcTemplate pgJdbcTemplate;

    @Test
    void fullSmsPipelineShouldDeductWalletDeliverViaSmppLogClickHouseAndSyncPostgres() throws Exception {
        UUID tenantId = UUID.randomUUID();
        long initialBalanceMicros = 1_000_000L; // 100.00 NGN
        hotPathRedisService.refundBalance(tenantId, null, initialBalanceMicros, "INITIAL_FUNDING");

        // Seed MNP ported override: 2348059998888 (normally GLO) ported to MTN
        redisTemplate.opsForHash().put("mnp:ported", "2348059998888", "MTN");

        var payload = new DispatchRequest(
                "SMS",
                "TRANSACTIONAL",
                "FinTechOTP",
                null,
                List.of(
                        new DispatchRequest.RecipientItem("tx-001", "2348031111111", null, "Your OTP is 112233", Map.of()),
                        new DispatchRequest.RecipientItem("tx-002", "2348059998888", null, "Your OTP is 445566", Map.of())
                )
        );

        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        headers.set("X-Tenant-Id", tenantId.toString());

        ResponseEntity<Map> resp = restTemplate.postForEntity(
                "/api/v1/messages/batch",
                new HttpEntity<>(payload, headers),
                Map.class
        );

        assertThat(resp.getStatusCode()).isEqualTo(HttpStatus.ACCEPTED);
        assertThat(resp.getBody()).containsEntry("accepted", 2);

        // 1. Verify Redis balance deducted by 2 * 40,000 = 80,000 micros (remaining: 920,000)
        String remainingBal = redisTemplate.opsForValue().get("wallet:bal:" + tenantId);
        assertThat(Long.parseLong(remainingBal)).isEqualTo(920_000L);

        // 2. Await async Kafka -> SMPP -> ClickHouse batch flush (QUEUED + SENT events = 4 rows)
        await().atMost(Duration.ofSeconds(15)).untilAsserted(() -> {
            try (Connection conn = DriverManager.getConnection(clickhouse.getJdbcUrl(), clickhouse.getUsername(), clickhouse.getPassword());
                 var stmt = conn.createStatement();
                 ResultSet rs = stmt.executeQuery(
                         "SELECT count() FROM gateway_telemetry.message_events WHERE tenant_id = '" + tenantId + "' AND status = 'SENT'")) {
                assertThat(rs.next()).isTrue();
                assertThat(rs.getInt(1)).isEqualTo(2);
            }
        });

        // 3. Reconcile the atomic wallet ledger stream to PostgreSQL
        reconciliationService.syncLedgerStreamToPostgres();

        BigDecimal syncedLedgerDelta = pgJdbcTemplate.queryForObject(
                "SELECT COALESCE(SUM(delta_amount), 0) FROM wallet_ledger WHERE tenant_id = ?::uuid",
                BigDecimal.class,
                tenantId.toString()
        );
        assertThat(syncedLedgerDelta).isEqualByComparingTo(new BigDecimal("92.0000"));
    }

    private static void startMockMtnServer() {
        Thread.ofVirtual().start(() -> {
            while (!mockMtnServer.isClosed()) {
                try (Socket client = mockMtnServer.accept();
                     DataInputStream in = new DataInputStream(client.getInputStream());
                     DataOutputStream out = new DataOutputStream(client.getOutputStream())) {

                    SmppPduCodec.Pdu bind = SmppPduCodec.readPdu(in);
                    out.write(SmppPduCodec.encodePdu(
                            SmppPduCodec.CMD_BIND_TRANSCEIVER_RESP, SmppPduCodec.STATUS_ROK,
                            bind.sequenceNumber(), "MTN_IT\0".getBytes(StandardCharsets.US_ASCII)
                    ));
                    out.flush();

                    while (!client.isClosed()) {
                        SmppPduCodec.Pdu pdu = SmppPduCodec.readPdu(in);
                        if (pdu.commandId() == SmppPduCodec.CMD_SUBMIT_SM) {
                            String msgId = "mtn-it-" + pdu.sequenceNumber() + "\0";
                            out.write(SmppPduCodec.encodePdu(
                                    SmppPduCodec.CMD_SUBMIT_SM_RESP, SmppPduCodec.STATUS_ROK,
                                    pdu.sequenceNumber(), msgId.getBytes(StandardCharsets.US_ASCII)
                            ));
                            out.flush();
                        } else if (pdu.commandId() == SmppPduCodec.CMD_ENQUIRE_LINK) {
                            out.write(SmppPduCodec.encodePdu(
                                    SmppPduCodec.CMD_ENQUIRE_LINK_RESP, SmppPduCodec.STATUS_ROK,
                                    pdu.sequenceNumber(), null
                            ));
                            out.flush();
                        }
                    }
                } catch (Exception ignored) {
                }
            }
        });
    }
}
