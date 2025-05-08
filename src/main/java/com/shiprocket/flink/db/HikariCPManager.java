package com.shiprocket.flink.db;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;


public class HikariCPManager {
    private static final Logger LOGGER = LoggerFactory.getLogger(HikariCPManager.class.getName());
    private static final HikariDataSource dataSource;

    static {
        LOGGER.info("Initializing HikariCP connection pool...");

        HikariConfig config = new HikariConfig();
        config.setJdbcUrl("jdbc:mysql://sr-core-slave-mi-04.chzqvcgjlwcl.ap-south-1.rds.amazonaws.com:3306/multichannel?zeroDateTimeBehavior=convertToNull");
        config.setUsername("rajat-bfrs02971");
        config.setPassword("RqhD91A50tZF5CA"); //TODO Externalise these configs
        config.setMaximumPoolSize(5); // Adjust based on your expected load

//        // retire connections after 9 minutes (server wait_timeout is ~10m)
//        config.setMaxLifetime(9 * 60_000L);
//        // evict connections unused for more than 5 minutes
//        config.setIdleTimeout(5 * 60_000L);
//        // send a simple keep-alive every 5 minutes (optional)
//        config.setKeepaliveTime(5 * 60_000L);
//
//        // Validation settings
//        config.setConnectionTestQuery("SELECT 1");
//        config.setValidationTimeout(3_000L);

        dataSource = new HikariDataSource(config);
        LOGGER.info("HikariCP connection pool initialized successfully.");

        // Register a shutdown hook
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            LOGGER.info("Application shutting down. Cleaning up resources...");
            if (!dataSource.isClosed()) {
                dataSource.close();
                LOGGER.info("HikariCP connection pool closed.");
            } else {
                LOGGER.warn("HikariCP connection pool was already closed.");
            }

            // Verify connection status after closure
            try {
                if (!dataSource.isClosed()) {
                    LOGGER.error("Connection pool is still open! Cleanup failed.");
                } else {
                    LOGGER.info("Connection pool successfully closed.");
                }
            } catch (Exception e) {
                LOGGER.error("Error checking connection pool status: ", e);
            }
        }));
    }

    public static HikariDataSource getDataSource() {
        LOGGER.info("Returning HikariCP DataSource instance.");
        return dataSource;
    }
}
