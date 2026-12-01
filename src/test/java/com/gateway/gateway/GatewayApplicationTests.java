package com.gateway.gateway;

import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.TestPropertySource;

@ActiveProfiles("test")
@TestPropertySource(properties = {
        "spring.kafka.admin.auto-create=false",
        "spring.kafka.admin.fail-fast=false",
        "spring.kafka.listener.auto-startup=false",
        "gateway.smpp.binds=[]"
})
@SpringBootTest
class GatewayApplicationTests {

    @Test
    void contextLoads() {
    }

}
