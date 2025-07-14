package com.shiprocket.flink.test;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Test Database Configuration
 * Provides database configuration values from application-test.properties for testing
 */
public class TestDatabaseConfig {
    private static final Logger LOGGER = LoggerFactory.getLogger(TestDatabaseConfig.class);

    /**
     * Get database URL for a specific pipeline
     * @param pipelineName pipeline name (e.g., "ndr", "shipments")
     * @param isPrimary true for primary DB, false for fallback
     * @return database URL
     */
    public static String getDatabaseUrl(String pipelineName, boolean isPrimary) {
        String prefix = isPrimary ? "primary" : "fallback";
        String key = pipelineName + "." + prefix + ".db.url";
        String defaultValue = isPrimary ? "primary.db.url" : "fallback.db.url";
        return TestConfigLoader.getProperty(key, TestConfigLoader.getProperty(defaultValue));
    }

    /**
     * Get database username for a specific pipeline
     * @param pipelineName pipeline name (e.g., "ndr", "shipments")
     * @param isPrimary true for primary DB, false for fallback
     * @return database username
     */
    public static String getDatabaseUsername(String pipelineName, boolean isPrimary) {
        String prefix = isPrimary ? "primary" : "fallback";
        String key = pipelineName + "." + prefix + ".db.username";
        String defaultValue = isPrimary ? "primary.db.username" : "fallback.db.username";
        return TestConfigLoader.getProperty(key, TestConfigLoader.getProperty(defaultValue));
    }

    /**
     * Get database password for a specific pipeline
     * @param pipelineName pipeline name (e.g., "ndr", "shipments")
     * @param isPrimary true for primary DB, false for fallback
     * @return database password
     */
    public static String getDatabasePassword(String pipelineName, boolean isPrimary) {
        String prefix = isPrimary ? "primary" : "fallback";
        String key = pipelineName + "." + prefix + ".db.password";
        String defaultValue = isPrimary ? "primary.db.password" : "fallback.db.password";
        return TestConfigLoader.getProperty(key, TestConfigLoader.getProperty(defaultValue));
    }

    /**
     * Get database pool size for a specific pipeline
     * @param pipelineName pipeline name (e.g., "ndr", "shipments")
     * @param isPrimary true for primary DB, false for fallback
     * @return database pool size
     */
    public static int getDatabasePoolSize(String pipelineName, boolean isPrimary) {
        String prefix = isPrimary ? "primary" : "fallback";
        String key = pipelineName + "." + prefix + ".db.pool.size";
        String defaultValue = isPrimary ? "primary.db.pool.size" : "fallback.db.pool.size";
        return TestConfigLoader.getPropertyAsInt(key, TestConfigLoader.getPropertyAsInt(defaultValue, 5));
    }

    /**
     * Get database schema name from URL
     * @param pipelineName pipeline name (e.g., "ndr", "shipments")
     * @param isPrimary true for primary DB, false for fallback
     * @return database schema name
     */
    public static String getDatabaseSchema(String pipelineName, boolean isPrimary) {
        String url = getDatabaseUrl(pipelineName, isPrimary);
        // Extract schema from JDBC URL: jdbc:mysql://host:port/schema
        int lastSlashIndex = url.lastIndexOf('/');
        if (lastSlashIndex != -1) {
            String schemaWithParams = url.substring(lastSlashIndex + 1);
            // Remove query parameters
            int questionMarkIndex = schemaWithParams.indexOf('?');
            if (questionMarkIndex != -1) {
                return schemaWithParams.substring(0, questionMarkIndex);
            }
            return schemaWithParams;
        }
        return "multichannel"; // Default schema
    }

    /**
     * Get max fallback retries for a specific pipeline
     * @param pipelineName pipeline name (e.g., "ndr", "shipments")
     * @return max fallback retries
     */
    public static int getMaxFallbackRetries(String pipelineName) {
        String key = pipelineName + ".max.fallback.retries";
        return TestConfigLoader.getPropertyAsInt(key, TestConfigLoader.getPropertyAsInt("max.fallback.retries", 2));
    }

    // Legacy methods for backward compatibility
    public static String getPrimaryDbUrl() {
        return getDatabaseUrl("default", true);
    }

    public static String getPrimaryDbUsername() {
        return getDatabaseUsername("default", true);
    }

    public static String getPrimaryDbPassword() {
        return getDatabasePassword("default", true);
    }

    public static int getPrimaryDbPoolSize() {
        return getDatabasePoolSize("default", true);
    }

    public static String getFallbackDbUrl() {
        return getDatabaseUrl("default", false);
    }

    public static String getFallbackDbUsername() {
        return getDatabaseUsername("default", false);
    }

    public static String getFallbackDbPassword() {
        return getDatabasePassword("default", false);
    }

    public static int getFallbackDbPoolSize() {
        return getDatabasePoolSize("default", false);
    }

    public static int getMaxFallbackRetries() {
        return getMaxFallbackRetries("default");
    }
} 