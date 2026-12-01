package com.gateway.gateway.config;

import com.zaxxer.hikari.HikariDataSource;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.jdbc.autoconfigure.DataSourceProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Primary;
import org.springframework.jdbc.core.JdbcTemplate;

import javax.sql.DataSource;

/**
 * Explicit datasource configuration for the primary PostgreSQL database and
 * the secondary ClickHouse telemetry database.
 *
 * Spring Boot 4 moved DataSourceProperties from
 * org.springframework.boot.autoconfigure.jdbc to
 * org.springframework.boot.jdbc.autoconfigure.
 */
@Configuration(proxyBeanMethods = false)
public class DataSourceConfig {

    /**
     * Primary application datasource. Flyway uses the primary datasource by
     * default, so no @FlywayDataSource qualifier is required here.
     */
    @Bean(name = "postgresDataSourceProperties")
    @Primary
    @ConfigurationProperties("spring.datasource")
    public DataSourceProperties postgresDataSourceProperties() {
        return new DataSourceProperties();
    }

    @Bean(name = "postgresDataSource")
    @Primary
    @ConfigurationProperties("spring.datasource.hikari")
    public HikariDataSource postgresDataSource(
            @Qualifier("postgresDataSourceProperties") DataSourceProperties properties) {
        return properties.initializeDataSourceBuilder()
                .type(HikariDataSource.class)
                .build();
    }

    @Bean(name = "jdbcTemplate")
    @Primary
    public JdbcTemplate jdbcTemplate(
            @Qualifier("postgresDataSource") DataSource dataSource) {
        return new JdbcTemplate(dataSource);
    }

    /**
     * ClickHouse datasource used exclusively for telemetry and analytics.
     * It is deliberately not @Primary and is not used by PostgreSQL Flyway.
     */
    @Bean(name = "clickhouseDataSourceProperties")
    @ConfigurationProperties("app.clickhouse.datasource")
    public DataSourceProperties clickhouseDataSourceProperties() {
        return new DataSourceProperties();
    }

    @Bean(name = "clickhouseDataSource")
    @ConfigurationProperties("app.clickhouse.datasource.hikari")
    public HikariDataSource clickhouseDataSource(
            @Qualifier("clickhouseDataSourceProperties") DataSourceProperties properties) {
        return properties.initializeDataSourceBuilder()
                .type(HikariDataSource.class)
                .build();
    }

    @Bean(name = "clickhouseJdbcTemplate")
    public JdbcTemplate clickhouseJdbcTemplate(
            @Qualifier("clickhouseDataSource") DataSource dataSource) {
        return new JdbcTemplate(dataSource);
    }
}
