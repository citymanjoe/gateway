package com.gateway.gateway.config;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.json.JsonMapper;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Explicit Jackson configuration.
 *
 * Spring Boot normally auto-configures ObjectMapper, but the gateway uses
 * ObjectMapper directly from infrastructure services (retry/DLQ processing).
 * Providing the bean explicitly keeps that dependency deterministic across
 * Spring Boot 4.x starter combinations and test profiles.
 */
@Configuration(proxyBeanMethods = false)
public class JacksonConfig {

    @Bean
    public ObjectMapper objectMapper() {
        return JsonMapper.builder()
                .findAndAddModules()
                .build();
    }
}
