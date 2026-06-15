//package com.project.id_generator.config;
//
//import com.zaxxer.hikari.HikariConfig;
//import com.zaxxer.hikari.HikariDataSource;
//import org.springframework.beans.factory.annotation.Value;
//import org.springframework.context.annotation.Bean;
//import org.springframework.context.annotation.Configuration;
//import org.springframework.context.annotation.Primary;
//import javax.sql.DataSource;
//
//@Configuration
//public class H2Config {
//
//    @Value("${spring.datasource.url}")
//    private String url;
//
//    @Value("${spring.datasource.username}")
//    private String username;
//
//    @Value("${spring.datasource.password:}")
//    private String password;
//
//    @Bean(name = "h2DataSource")
//    @Primary
//    public DataSource h2DataSource() {
//        HikariConfig config = new HikariConfig();
//        config.setJdbcUrl(url);
//        config.setUsername(username);
//        config.setPassword(password);
//        config.setDriverClassName("org.h2.Driver");
//        config.setMaximumPoolSize(20);
//        config.setPoolName("H2Pool");
//        return new HikariDataSource(config);
//    }
//}