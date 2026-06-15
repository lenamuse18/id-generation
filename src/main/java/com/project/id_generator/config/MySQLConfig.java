package com.project.id_generator.config;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Lazy;
import javax.sql.DataSource;

@Configuration
public class MySQLConfig {

    @Bean(name = "mysqlDataSource")
    @Lazy
    @ConditionalOnProperty(name = "mysql.datasource.url")
    public DataSource mysqlDataSource(
            @Value("${mysql.datasource.url}") String url,
            @Value("${mysql.datasource.username}") String username,
            @Value("${mysql.datasource.password}") String password,
            @Value("${mysql.datasource.driver-class-name}") String driverClassName
    ) {
        HikariConfig config = new HikariConfig();
        config.setJdbcUrl(url + "?rewriteBatchedStatements=true&useServerPrepStmts=false");
        config.setUsername(username);
        config.setPassword(password);
        config.setDriverClassName(driverClassName);
        config.setMaximumPoolSize(20);
        config.setPoolName("MySQLPool");

        // Fix for connection timeout warnings
        config.setKeepaliveTime(60000);        // ping connection every 60 seconds
        config.setMaxLifetime(300000);         // replace connection after 5 minutes
        config.setConnectionTimeout(30000);    // wait max 30 seconds for a connection
        config.setIdleTimeout(120000);         // close idle connections after 2 minutes
        config.setConnectionTestQuery("SELECT 1"); // validate connections before use

        // FIXED: Create the actual data source using the configuration and return it
        return new HikariDataSource(config);
    }
} // FIXED: Added missing closing brace for the class