package com.shiprocket.flink.config;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import java.io.IOException;
import java.io.InputStream;
import java.util.Properties;

/**
 * Comprehensive Configuration Manager
 * Handles all configuration for database, kafka, flink, and other settings
 */
public class Config {
    private static final Logger LOGGER = LoggerFactory.getLogger(Config.class);
    private static final Properties properties = loadProperties();

    private static Properties loadProperties() {
        Properties props = new Properties();
        
        // Check if we're in test mode
        boolean isTestMode = isTestMode();
        String configFile = isTestMode ? "application-test.properties" : "application.properties";
        
        try (InputStream input = Config.class.getClassLoader().getResourceAsStream(configFile)) {
            if (input == null) {
                if (isTestMode) {
                    // Fallback to application.properties if test properties not found
                    try (InputStream fallbackInput = Config.class.getClassLoader().getResourceAsStream("application.properties")) {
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
                LOGGER.info("Application properties loaded successfully from {}", configFile);
            }
        } catch (IOException e) {
            throw new RuntimeException("Failed to load application properties", e);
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

    // ============================================================================
    // KAFKA CONFIGURATION
    // ============================================================================
    
    public static String getKafkaBootstrapServers() {
        return properties.getProperty("kafka.bootstrap.servers");
    }

    public static String getSchemaRegistryUrl() {
        return properties.getProperty("kafka.schema.registry.url");
    }

    public static String getKafkaGroupId() {
        return properties.getProperty("kafka.group.id");
    }

    public static String getKafkaStartingOffset() {
        return properties.getProperty("kafka.starting.offset", "COMMITTED");
    }

    // ============================================================================
    // DATABASE CONFIGURATION
    // ============================================================================
    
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

    // Legacy database methods for backward compatibility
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

    // Database connection retry configuration
    public static int getDBConnMaxRetries() {
        return Integer.parseInt(properties.getProperty("DB_conn_max_retries", "3"));
    }

    public static int getDBConnRetryIntervalMs() {
        return Integer.parseInt(properties.getProperty("DB_conn_retry_interval", "100"));
    }

    public static int getMaxFallbackRetries() {
        return Integer.parseInt(properties.getProperty("max.fallback.retries", "2"));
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

    // ============================================================================
    // TOPIC CONFIGURATION
    // ============================================================================
    
    public static String getInputTopic() {
        return properties.getProperty("topic.input");
    }

    public static String getFallbackTopic() {
        return properties.getProperty("topic.fallback");
    }

    public static String getOutputTopicD0D2() {
        return properties.getProperty("topic.output.d0d2");
    }

    public static String getOutputTopicD3D7() {
        return properties.getProperty("topic.output.d3d7");
    }

    public static String getOutputTopicD8D15() {
        return properties.getProperty("topic.output.d8d15");
    }

    public static String getOutputTopicD16D30() {
        return properties.getProperty("topic.output.d16d30");
    }

    // ============================================================================
    // FLINK CONFIGURATION
    // ============================================================================
    
    public static long getCheckpointIntervalMs() {
        return Long.parseLong(properties.getProperty("flink.checkpoint.interval.ms", "60000"));
    }

    public static int getParallelism() {
        return Integer.parseInt(properties.getProperty("flink.parallelism", "2"));
    }

    public static int getShipmentsParallelism() {
        LOGGER.warn("Shipments pipeline is not configured, returning default parallelism");
        return Integer.parseInt(properties.getProperty("flink.parallelism", "2"));
    }
    
    public static int getShipmentsMaxParallelism() {
        LOGGER.warn("Shipments pipeline is not configured, returning default max parallelism");
        return Integer.parseInt(properties.getProperty("flink.parallelism", "2"));
    }

    // ============================================================================
    // PIPELINE CONFIGURATION
    // ============================================================================
    
    /**
     * Check if NDR pipeline is enabled
     * @return true if NDR pipeline is enabled
     */
    public static boolean isNDRPipelineEnabled() {
        return Boolean.parseBoolean(properties.getProperty("pipeline.ndr.enabled", "true"));
    }

    /**
     * Check if Shipments pipeline is enabled
     * @return true if Shipments pipeline is enabled
     */
    public static boolean isShipmentsPipelineEnabled() {
        return Boolean.parseBoolean(properties.getProperty("pipeline.shipments.enabled", "false"));
    }

    /**
     * Get NDR input topic
     * @return NDR input topic
     */
    public static String getNDRInputTopic() {
        return properties.getProperty("ndr.input.topic", "ndr-input-topic");
    }

    /**
     * Get NDR fallback topic
     * @return NDR fallback topic
     */
    public static String getNDRFallbackTopic() {
        return properties.getProperty("ndr.fallback.topic", "ndr-fallback-topic");
    }

    /**
     * Get Shipments input topic
     * @return Shipments input topic
     */
    public static String getShipmentsInputTopic() {
        return properties.getProperty("shipments.input.topic", "shipments-input-topic");
    }

    /**
     * Get Shipments fallback topic
     * @return Shipments fallback topic
     */
    public static String getShipmentsFallbackTopic() {
        return properties.getProperty("shipments.fallback.topic", "shipments-fallback-topic");
    }
}
