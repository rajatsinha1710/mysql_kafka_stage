package com.shiprocket.flink.db;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.InputStream;
import java.util.Properties;

public class HikariCPManager {
    private static final Logger LOGGER = LoggerFactory.getLogger(HikariCPManager.class.getName());
    private static final HikariDataSource primaryDataSource;
    private static final HikariDataSource fallbackDataSource;

    static {
        LOGGER.info("Initializing HikariCP connection pools...");
        Properties props = loadDbProperties();

        primaryDataSource = createDataSource(
            props.getProperty("primary.db.url"),
            props.getProperty("primary.db.username"),
            props.getProperty("primary.db.password"),
            Integer.parseInt(props.getProperty("primary.db.pool.size", "5"))
        );

        fallbackDataSource = createDataSource(
            props.getProperty("fallback.db.url"),
            props.getProperty("fallback.db.username"),
            props.getProperty("fallback.db.password"),
            Integer.parseInt(props.getProperty("fallback.db.pool.size", "5"))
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

    private static Properties loadDbProperties() {
        Properties properties = new Properties();
        try (InputStream input = HikariCPManager.class.getClassLoader().getResourceAsStream("db-config.properties")) {
            if (input == null) {
                throw new RuntimeException("db-config.properties not found");
            }
            properties.load(input);
        } catch (IOException e) {
            throw new RuntimeException("Failed to load database properties", e);
        }
        return properties;
    }

    public static HikariDataSource getPrimaryDataSource() {
        return primaryDataSource;
    }

    public static HikariDataSource getFallbackDataSource() {
        return fallbackDataSource;
    }
}
