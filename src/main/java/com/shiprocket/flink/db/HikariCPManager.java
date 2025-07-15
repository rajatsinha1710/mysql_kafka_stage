package com.shiprocket.flink.db;

import com.shiprocket.flink.config.AppConfig;
import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.Connection;
import java.sql.SQLException;

public class HikariCPManager {
    private static final Logger LOGGER = LoggerFactory.getLogger(HikariCPManager.class.getName());
    private static final HikariDataSource primaryDataSource;
    private static final HikariDataSource fallbackDataSource;

    static {
        LOGGER.info("Initializing HikariCP connection pools...");

        primaryDataSource = createDataSource(
            AppConfig.getPrimaryDbUrl(),
            AppConfig.getPrimaryDbUsername(),
            AppConfig.getPrimaryDbPassword(),
            AppConfig.getPrimaryDbPoolSize()
        );

        fallbackDataSource = createDataSource(
            AppConfig.getFallbackDbUrl(),
            AppConfig.getFallbackDbUsername(),
            AppConfig.getFallbackDbPassword(),
            AppConfig.getFallbackDbPoolSize()
        );

        // Register shutdown hook
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            closeDataSource(primaryDataSource, "Primary");
            closeDataSource(fallbackDataSource, "Fallback");
        }));
    }

    private static HikariDataSource createDataSource(String url, String username, String password, int poolSize) {
        HikariConfig config = new HikariConfig();
        config.setJdbcUrl(url);
        config.setUsername(username);
        config.setPassword(password);
        config.setMaximumPoolSize(poolSize);
        return new HikariDataSource(config);
    }

    private static void closeDataSource(HikariDataSource ds, String name) {
        if (ds != null && !ds.isClosed()) {
            ds.close();
            LOGGER.info("{} HikariCP connection pool closed.", name);
        }
    }

    public static HikariDataSource getPrimaryDataSource() {
        return primaryDataSource;
    }

    public static HikariDataSource getFallbackDataSource() {
        return fallbackDataSource;
    }

    /**
     * Get connection from appropriate data source
     * @param useFallback if true, use fallback data source, otherwise use primary
     * @return Connection from the selected data source
     * @throws SQLException if connection cannot be established
     */
    public static Connection getConnection(boolean useFallback) throws SQLException {
        HikariDataSource dataSource = useFallback ? fallbackDataSource : primaryDataSource;
        return dataSource.getConnection();
    }
}
