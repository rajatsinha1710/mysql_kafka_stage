package com.shiprocket.flink.config;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import java.io.IOException;
import java.io.InputStream;
import java.util.Properties;

/**
 * Unified Configuration Manager
 * 
 * This class consolidates all configuration management for the Flink-Kafka-MySQL pipeline.
 * It handles database, Kafka, Flink, and pipeline-specific configurations in a single place.
 * 
 * Features:
 * - Automatic test mode detection
 * - Environment variable support with ${VAR:default} format
 * - Pipeline-specific configuration support
 * - Backward compatibility with legacy methods
 * - Comprehensive logging and error handling
 */
public class AppConfig {
    private static final Logger LOGGER = LoggerFactory.getLogger(AppConfig.class);
    private static final Properties properties = loadProperties();

    // ============================================================================
    // PROPERTY LOADING
    // ============================================================================

    private static Properties loadProperties() {
        Properties props = new Properties();
        
        // Check if we're in test mode
        boolean isTestMode = isTestMode();
        String configFile = isTestMode ? "application.properties" : "application.properties";
        
        try (InputStream input = AppConfig.class.getClassLoader().getResourceAsStream(configFile)) {
            if (input == null) {
                if (isTestMode) {
                    // Fallback to application.properties if test properties not found
                    try (InputStream fallbackInput = AppConfig.class.getClassLoader().getResourceAsStream("application.properties")) {
                        if (fallbackInput != null) {
                            props.load(fallbackInput);
                            LOGGER.info("Test properties not found, using fallback application.properties");
                        } else {
                            throw new RuntimeException("Neither application.properties nor application.properties found");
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

    /**
     * Parse environment variable format ${VAR:default}
     * @param value the value to parse
     * @return parsed value
     */
    private static String parseEnvVarFormat(String value) {
        if (value.startsWith("${") && value.contains(":")) {
            // For URLs, we need to find the colon that's followed by a slash (jdbc:mysql://...)
            int jdbcColonIndex = value.indexOf("jdbc:");
            if (jdbcColonIndex != -1) {
                // Extract everything from jdbc: onwards, but remove any trailing }
                value = value.substring(jdbcColonIndex);
                if (value.endsWith("}")) {
                    value = value.substring(0, value.length() - 1);
                }
            } else {
                // Fallback to the original logic for non-JDBC URLs
                int colonIndex = value.lastIndexOf(':');
                int endBraceIndex = value.lastIndexOf('}');
                if (colonIndex != -1 && endBraceIndex != -1 && colonIndex < endBraceIndex) {
                    value = value.substring(colonIndex + 1, endBraceIndex);
                }
            }
        }
        return value;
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

    public static boolean getSpecificAvroReader() {
        return Boolean.parseBoolean(properties.getProperty("kafka.specific.avro.reader", "true"));
    }

    public static String getKafkaStartingOffset() {
        return properties.getProperty("kafka.starting.offset", "COMMITTED");
    }

    /**
     * Get Kafka group ID for a specific pipeline
     * @param pipelineName pipeline name (e.g., "ndr", "shipments")
     * @return Kafka group ID
     */
    public static String getKafkaGroupId(String pipelineName) {
        String key = pipelineName + ".kafka.group.id";
        return properties.getProperty(key, properties.getProperty("kafka.group.id"));
    }

    /**
     * Get input topic for a specific pipeline
     * @param pipelineName pipeline name (e.g., "ndr", "shipments")
     * @return input topic name
     */
    public static String getInputTopic(String pipelineName) {
        String key = pipelineName + ".topic.input";
        return properties.getProperty(key, properties.getProperty("topic.input"));
    }

    /**
     * Get fallback topic for a specific pipeline
     * @param pipelineName pipeline name (e.g., "ndr", "shipments")
     * @return fallback topic name
     */
    public static String getFallbackTopic(String pipelineName) {
        String key = pipelineName + ".topic.fallback";
        return properties.getProperty(key, properties.getProperty("topic.fallback"));
    }

    /**
     * Get output topic for a specific pipeline
     * @param pipelineName pipeline name (e.g., "ndr", "shipments")
     * @return output topic name
     */
    public static String getOutputTopic(String pipelineName) {
        String key = pipelineName + ".topic.output";
        return properties.getProperty(key, properties.getProperty("topic.output"));
    }

    /**
     * Get specific output topic for shipments pipeline
     * @param topicType topic type (d0d2, d3d7, d8d15, d16d30)
     * @return output topic name
     */
    public static String getShipmentsOutputTopic(String topicType) {
        String key = "topic.output." + topicType;
        return properties.getProperty(key);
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
        String value = properties.getProperty(key, properties.getProperty(defaultValue));
        return parseEnvVarFormat(value);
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
        String value = properties.getProperty(key, properties.getProperty(defaultValue));
        return parseEnvVarFormat(value);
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
        String value = properties.getProperty(key, properties.getProperty(defaultValue));
        return parseEnvVarFormat(value);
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
        String value = properties.getProperty(key, properties.getProperty(defaultValue, "5"));
        value = parseEnvVarFormat(value);
        return Integer.parseInt(value.trim());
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
        String key = pipelineName + ".db.max.fallback.retries";
        String value = properties.getProperty(key, properties.getProperty("db.max.fallback.retries", "3"));
        return Integer.parseInt(value.trim());
    }

    // ============================================================================
    // FLINK CONFIGURATION
    // ============================================================================
    
    public static long getCheckpointIntervalMs() {
        return Long.parseLong(properties.getProperty("flink.checkpoint.interval.ms", "60000").trim());
    }

    public static int getParallelism() {
        return Integer.parseInt(properties.getProperty("flink.parallelism", "1").trim());
    }

    public static int getShipmentsParallelism() {
        return Integer.parseInt(properties.getProperty("flink.shipments.parallelism", "1").trim());
    }

    public static int getShipmentsMaxParallelism() {
        return Integer.parseInt(properties.getProperty("flink.shipments.max.parallelism", "1").trim());
    }

    // ============================================================================
    // PIPELINE CONFIGURATION
    // ============================================================================
    
    public static boolean isNDRPipelineEnabled() {
        return Boolean.parseBoolean(properties.getProperty("pipeline.ndr.enabled", "true"));
    }

    public static boolean isShipmentsPipelineEnabled() {
        return Boolean.parseBoolean(properties.getProperty("pipeline.shipments.enabled", "true"));
    }

    public static String getNDRInputTopic() {
        return getInputTopic("ndr");
    }

    public static String getNDRFallbackTopic() {
        return getFallbackTopic("ndr");
    }

    public static String getShipmentsInputTopic() {
        return getInputTopic("shipments");
    }

    public static String getShipmentsFallbackTopic() {
        return getFallbackTopic("shipments");
    }

    // ============================================================================
    // NDR CONFIGURATION
    // ============================================================================
    
    public static String getNDROutputTopicD0D7() {
        return properties.getProperty("ndr.topic.output.d0d7");
    }

    public static String getNDROutputTopicD8D15() {
        return properties.getProperty("ndr.topic.output.d8d15");
    }

    public static String getNDROutputTopicD16D30() {
        return properties.getProperty("ndr.topic.output.d16d30");
    }

    public static String getNDRKafkaGroupId() {
        return getKafkaGroupId("ndr");
    }

    public static int getNDRParallelism() {
        return Integer.parseInt(properties.getProperty("ndr.parallelism", "1").trim());
    }

    public static int getNDRMaxParallelism() {
        return Integer.parseInt(properties.getProperty("ndr.max.parallelism", "1").trim());
    }

    public static int getNDRBatchSizeLimit() {
        return Integer.parseInt(properties.getProperty("ndr.batch.size.limit", "100").trim());
    }

    public static long getNDRBatchTimeoutMs() {
        return Long.parseLong(properties.getProperty("ndr.batch.timeout.ms", "5000").trim());
    }

    public static int getNDRMaxFallbackRetries() {
        return Integer.parseInt(properties.getProperty("ndr.max.fallback.retries", "3").trim());
    }

    // ============================================================================
    // CONNECTION CONFIGURATION
    // ============================================================================
    
    public static int getDBConnMaxRetries() {
        return Integer.parseInt(properties.getProperty("db.conn.max.retries", "3").trim());
    }

    public static int getDBConnRetryIntervalMs() {
        return Integer.parseInt(properties.getProperty("db.conn.retry.interval.ms", "1000").trim());
    }

    public static int getDBConnTimeoutMs() {
        return Integer.parseInt(properties.getProperty("db.conn.timeout.ms", "500").trim());
    }

    // ============================================================================
    // LEGACY METHODS FOR BACKWARD COMPATIBILITY
    // ============================================================================
    
    // Legacy Kafka methods
    public static String getKafkaGroupId() {
        return getKafkaGroupId("default");
    }

    public static String getInputTopic() {
        return getInputTopic("default");
    }

    public static String getFallbackTopic() {
        return getFallbackTopic("default");
    }

    public static String getOutputTopicD0D2() {
        return getShipmentsOutputTopic("d0d2");
    }

    public static String getOutputTopicD3D7() {
        return getShipmentsOutputTopic("d3d7");
    }

    public static String getOutputTopicD8D15() {
        return getShipmentsOutputTopic("d8d15");
    }

    public static String getOutputTopicD16D30() {
        return getShipmentsOutputTopic("d16d30");
    }

    // Legacy database methods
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