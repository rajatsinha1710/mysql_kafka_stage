package com.shiprocket.flink.db;

import com.shiprocket.flink.config.AppConfig;
import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Simple Multi-Database HikariCP Manager
 * 
 * This class provides multi-database functionality for different pipelines.
 * Each pipeline can have its own database configuration.
 */
public class HikariCPManager {
    private static final Logger LOGGER = LoggerFactory.getLogger(HikariCPManager.class);
    
    // Multi-database cache for pipeline-specific data sources
    private static final Map<String, HikariDataSource> primaryDataSources = new ConcurrentHashMap<>();
    private static final Map<String, HikariDataSource> fallbackDataSources = new ConcurrentHashMap<>();

    static {
        LOGGER.info("Initializing Multi-Database HikariCP Manager...");

        // Register shutdown hook
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            closeAllDataSources();
        }));
    }

    /**
     * Get connection for a specific pipeline
     * @param pipelineName pipeline name (e.g., "ndr", "shipments")
     * @param useFallback if true, use fallback data source, otherwise use primary
     * @return Connection from the selected data source
     * @throws SQLException if connection cannot be established
     */
    public static Connection getConnection(String pipelineName, boolean useFallback) throws SQLException {
        HikariDataSource dataSource = getDataSource(pipelineName, useFallback);
        return dataSource.getConnection();
    }

    /**
     * Get data source for a specific pipeline
     * @param pipelineName pipeline name (e.g., "ndr", "shipments")
     * @param useFallback if true, use fallback data source, otherwise use primary
     * @return HikariDataSource for the pipeline
     */
    public static HikariDataSource getDataSource(String pipelineName, boolean useFallback) {
        Map<String, HikariDataSource> dataSourceMap = useFallback ? fallbackDataSources : primaryDataSources;
        
        return dataSourceMap.computeIfAbsent(pipelineName, name -> {
            LOGGER.info("Creating new {} data source for pipeline: {}", 
                       useFallback ? "fallback" : "primary", name);
            return createDataSource(name, useFallback);
        });
    }

    /**
     * Get database schema for a specific pipeline
     * @param pipelineName pipeline name
     * @param useFallback if true, get fallback schema, otherwise get primary schema
     * @return database schema name
     */
    public static String getDatabaseSchema(String pipelineName, boolean useFallback) {
        return AppConfig.getDatabaseSchema(pipelineName, !useFallback);
    }

    /**
     * Get max fallback retries for a specific pipeline
     * @param pipelineName pipeline name
     * @return max fallback retries
     */
    public static int getMaxFallbackRetries(String pipelineName) {
        return AppConfig.getMaxFallbackRetries(pipelineName);
    }

    /**
     * Create a new data source for a pipeline
     * @param pipelineName pipeline name
     * @param useFallback if true, create fallback data source, otherwise create primary
     * @return HikariDataSource
     */
    private static HikariDataSource createDataSource(String pipelineName, boolean useFallback) {
        HikariConfig config = new HikariConfig();
        
        config.setJdbcUrl(AppConfig.getDatabaseUrl(pipelineName, !useFallback));
        config.setUsername(AppConfig.getDatabaseUsername(pipelineName, !useFallback));
        config.setPassword(AppConfig.getDatabasePassword(pipelineName, !useFallback));
        config.setMaximumPoolSize(AppConfig.getDatabasePoolSize(pipelineName, !useFallback));
        
        // Additional HikariCP optimizations
        config.setMinimumIdle(2);
        config.setIdleTimeout(300000); // 5 minutes
        config.setMaxLifetime(1800000); // 30 minutes
        config.setConnectionTimeout(AppConfig.getDBConnTimeoutMs()); // Configurable timeout
        config.setLeakDetectionThreshold(60000); // 1 minute
        
        // Set pool name for monitoring
        String poolName = pipelineName + "-" + (useFallback ? "fallback" : "primary") + "-pool";
        config.setPoolName(poolName);
        
        LOGGER.info("Created {} data source for pipeline: {} with URL: {}", 
                   useFallback ? "fallback" : "primary", pipelineName, 
                   config.getJdbcUrl().replaceAll(":[^:@]*@", ":****@"));
        
        return new HikariDataSource(config);
    }

    /**
     * Close all data sources
     */
    private static void closeAllDataSources() {
        LOGGER.info("Closing all data sources...");
        
        // Close pipeline-specific data sources
        primaryDataSources.forEach((pipeline, ds) -> 
            closeDataSource(ds, "Primary-" + pipeline));
        fallbackDataSources.forEach((pipeline, ds) -> 
            closeDataSource(ds, "Fallback-" + pipeline));
        
        primaryDataSources.clear();
        fallbackDataSources.clear();
        
        LOGGER.info("All data sources closed successfully");
    }

    /**
     * Close a specific data source
     * @param dataSource data source to close
     * @param name name for logging
     */
    private static void closeDataSource(HikariDataSource dataSource, String name) {
        if (dataSource != null && !dataSource.isClosed()) {
            dataSource.close();
            LOGGER.info("{} HikariCP connection pool closed.", name);
        }
    }
}
