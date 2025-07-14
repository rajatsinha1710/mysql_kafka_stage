package com.shiprocket.flink.config;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import java.io.IOException;
import java.io.InputStream;
import java.util.Properties;

/**
 * Database configuration manager supporting multiple database configurations
 * for different pipelines (NDR, Shipments, etc.)
 */
public class DatabaseConfig {
    private static final Logger LOGGER = LoggerFactory.getLogger(DatabaseConfig.class);
    private static final Properties properties = loadProperties();

    private static Properties loadProperties() {
        Properties props = new Properties();
        
        // Check if we're in test mode
        boolean isTestMode = isTestMode();
        String configFile = isTestMode ? "application-test.properties" : "application.properties";
        
        try (InputStream input = DatabaseConfig.class.getClassLoader().getResourceAsStream(configFile)) {
            if (input == null) {
                if (isTestMode) {
                    // Fallback to application.properties if test properties not found
                    try (InputStream fallbackInput = DatabaseConfig.class.getClassLoader().getResourceAsStream("application.properties")) {
                        if (fallbackInput != null) {
                            props.load(fallbackInput);
                            LOGGER.info("Test properties not found, using fallback application.properties");
                        } else {
                            throw new RuntimeException("Neither application-test.properties nor application.properties found");
                        }
                    }
                } else {
                    throw new RuntimeException("application.properties not found");
                }
            } else {
                props.load(input);
                LOGGER.info("Database configuration properties loaded successfully from {}", configFile);
            }
        } catch (IOException e) {
            throw new RuntimeException("Failed to load database configuration properties", e);
        }
        return props;
    }
    
    /**
     * Check if we're running in test mode
     * @return true if in test mode, false otherwise
     */
    private static boolean isTestMode() {
        // Check if any test class is in the stack trace
        StackTraceElement[] stackTrace = Thread.currentThread().getStackTrace();
        for (StackTraceElement element : stackTrace) {
            String className = element.getClassName();
            if (className.contains(".test.") || className.contains("TestRunner") || className.contains("SimpleConnectionTest")) {
                return true;
            }
        }
        
        // Check system property
        String testMode = System.getProperty("test.mode");
        if ("true".equals(testMode)) {
            return true;
        }
        
        return false;
    }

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
        return properties.getProperty(key, properties.getProperty(defaultValue));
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
        return properties.getProperty(key, properties.getProperty(defaultValue));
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
        return properties.getProperty(key, properties.getProperty(defaultValue));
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
        return Integer.parseInt(properties.getProperty(key, properties.getProperty(defaultValue, "5")));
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
        return Integer.parseInt(properties.getProperty(key, properties.getProperty("max.fallback.retries", "2")));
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