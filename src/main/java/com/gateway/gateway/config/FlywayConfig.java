package com.gateway.gateway.config;

import org.flywaydb.core.Flyway;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Primary;

import javax.sql.DataSource;

/**
 * Flyway configuration.
 *
 * PostgreSQL migrations are handled by Spring Boot's Flyway auto-configuration
 * using the primary DataSource. ClickHouse requires a separate Flyway instance
 * because it is a secondary datasource.
 */
@Configuration(proxyBeanMethods = false)
public class FlywayConfig {

    @Primary
    @Bean(name = "postgresFlyway", initMethod = "migrate")
    public Flyway postgresFlyway(DataSource postgresDataSource) {
        return Flyway.configure()
                .dataSource(postgresDataSource)
                .locations("classpath:db/migration")
                .baselineOnMigrate(true)
                .load();
    }

    @Bean(name = "clickhouseFlyway", initMethod = "migrate")
    public Flyway clickhouseFlyway(
            @Qualifier("clickhouseDataSource") DataSource clickhouseDataSource) {
        return Flyway.configure()
                .dataSource(clickhouseDataSource)
                .locations("classpath:db/clickhouse")
                .baselineOnMigrate(true)
                .load();
    }
}
