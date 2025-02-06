package com.example;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;

public class HikariCPManager {
    private static final HikariDataSource dataSource;

    static {
        HikariConfig config = new HikariConfig();
        config.setJdbcUrl("jdbc:mysql://localhost:3380/sr_serviceability_multichannel_qa_1");
        config.setUsername("confluent");
        config.setPassword("YvHqAAaUV5ZAMYD");
        config.setMaximumPoolSize(10); // Adjust based on your expected load
        dataSource = new HikariDataSource(config);

        // Register a shutdown hook
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            System.out.println("Application shutting down. Cleaning up resources...");
            if (!dataSource.isClosed()) {
                dataSource.close();
                System.out.println("HikariCP connection pool closed.");
            } else {
                System.out.println("HikariCP connection pool was already closed.");
            }

            // Verify connection status after closure
            try {
                if (!dataSource.isClosed()) {
                    System.out.println("Connection pool is still open! Cleanup failed.");
                } else {
                    System.out.println("Connection pool successfully closed.");
                }
            } catch (Exception e) {
                System.err.println("Error checking connection pool status: " + e.getMessage());
            }
        }));
    }

    public static HikariDataSource getDataSource() {
        return dataSource;
    }
}
