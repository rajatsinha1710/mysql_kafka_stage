package com.example;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import java.util.logging.Level;
import java.util.logging.Logger;


public class HikariCPManager {
    private static final Logger LOGGER = Logger.getLogger(HikariCPManager.class.getName());
    private static final HikariDataSource dataSource;

    static {
        LOGGER.info("Initializing HikariCP connection pool...");

        HikariConfig config = new HikariConfig();
        config.setJdbcUrl("jdbc:mysql://slave-dr.shiprocket.in:3306/multichannel");
        config.setUsername("rajat-bfrs02971");
        config.setPassword("RqhD91A50tZF5CA");
        config.setMaximumPoolSize(10); // Adjust based on your expected load

        // Additional logging for pool settings
        LOGGER.info("Database Connection Configuration:");
        LOGGER.info(" - JDBC URL: " + config.getJdbcUrl());
        LOGGER.info(" - Username: " + config.getUsername());
        LOGGER.info(" - Max Pool Size: " + config.getMaximumPoolSize());


        dataSource = new HikariDataSource(config);
        LOGGER.info("HikariCP connection pool initialized successfully.");

        // Register a shutdown hook
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            LOGGER.info("Application shutting down. Cleaning up resources...");
            if (!dataSource.isClosed()) {
                dataSource.close();
                LOGGER.info("HikariCP connection pool closed.");
            } else {
                LOGGER.warning("HikariCP connection pool was already closed.");
            }

            // Verify connection status after closure
            try {
                if (!dataSource.isClosed()) {
                    LOGGER.severe("Connection pool is still open! Cleanup failed.");
                } else {
                    LOGGER.info("Connection pool successfully closed.");
                }
            } catch (Exception e) {
                LOGGER.log(Level.SEVERE, "Error checking connection pool status: ", e);
            }
        }));
    }

    public static HikariDataSource getDataSource() {
        LOGGER.info("Returning HikariCP DataSource instance.");
        return dataSource;
    }
}
