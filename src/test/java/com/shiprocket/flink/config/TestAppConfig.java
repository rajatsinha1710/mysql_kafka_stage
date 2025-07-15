package com.shiprocket.flink.config;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import java.io.IOException;
import java.io.InputStream;
import java.util.Properties;

/**
 * Unified Test Configuration Manager
 * 
 * This class consolidates all test configuration management for the Flink-Kafka-MySQL pipeline.
 * It provides test-specific configurations and utilities for testing.
 * 
 * Features:
 * - Test-specific property loading
 * - Mock configuration support
 * - Test data generation utilities
 * - Comprehensive logging for test debugging
 */
public class TestAppConfig {
    private static final Logger LOGGER = LoggerFactory.getLogger(TestAppConfig.class);
    private static final Properties testProperties = loadTestProperties();

    // ============================================================================
    // TEST PROPERTY LOADING
    // ============================================================================

    private static Properties loadTestProperties() {
        Properties props = new Properties();
        
        // Always try to load test properties first
        try (InputStream input = TestAppConfig.class.getClassLoader().getResourceAsStream("application.properties")) {
            if (input != null) {
                props.load(input);
                LOGGER.info("Test properties loaded successfully from application.properties");
            } else {
                // Fallback to application.properties
                try (InputStream fallbackInput = TestAppConfig.class.getClassLoader().getResourceAsStream("application.properties")) {
                    if (fallbackInput != null) {
                        props.load(fallbackInput);
                        LOGGER.info("Test properties not found, using fallback application.properties");
                    } else {
                        throw new RuntimeException("Neither application.properties nor application.properties found");
                    }
                }
            }
        } catch (IOException e) {
            throw new RuntimeException("Failed to load test properties", e);
        }
        return props;
    }

    // ============================================================================
    // TEST DATABASE CONFIGURATION
    // ============================================================================
    
    public static String getTestDatabaseUrl() {
        return testProperties.getProperty("test.db.url", "jdbc:h2:mem:testdb");
    }

    public static String getTestDatabaseUsername() {
        return testProperties.getProperty("test.db.username", "test");
    }

    public static String getTestDatabasePassword() {
        return testProperties.getProperty("test.db.password", "test");
    }

    public static int getTestDatabasePoolSize() {
        return Integer.parseInt(testProperties.getProperty("test.db.pool.size", "2"));
    }

    public static String getTestDatabaseSchema() {
        return testProperties.getProperty("test.db.schema", "test");
    }

    // ============================================================================
    // TEST KAFKA CONFIGURATION
    // ============================================================================
    
    public static String getTestKafkaBootstrapServers() {
        return testProperties.getProperty("test.kafka.bootstrap.servers", "localhost:9092");
    }

    public static String getTestSchemaRegistryUrl() {
        return testProperties.getProperty("test.kafka.schema.registry.url", "http://localhost:8081");
    }

    public static String getTestKafkaGroupId() {
        return testProperties.getProperty("test.kafka.group.id", "test-group");
    }

    public static String getTestInputTopic() {
        return testProperties.getProperty("test.topic.input", "test-input-topic");
    }

    public static String getTestFallbackTopic() {
        return testProperties.getProperty("test.topic.fallback", "test-fallback-topic");
    }

    public static String getTestOutputTopic() {
        return testProperties.getProperty("test.topic.output", "test-output-topic");
    }

    // ============================================================================
    // TEST FLINK CONFIGURATION
    // ============================================================================
    
    public static long getTestCheckpointIntervalMs() {
        return Long.parseLong(testProperties.getProperty("test.flink.checkpoint.interval.ms", "1000"));
    }

    public static int getTestParallelism() {
        return Integer.parseInt(testProperties.getProperty("test.flink.parallelism", "1"));
    }

    public static int getTestShipmentsParallelism() {
        return Integer.parseInt(testProperties.getProperty("test.flink.shipments.parallelism", "1"));
    }

    public static int getTestShipmentsMaxParallelism() {
        return Integer.parseInt(testProperties.getProperty("test.flink.shipments.max.parallelism", "1"));
    }

    // ============================================================================
    // TEST CONNECTION CONFIGURATION
    // ============================================================================
    
    public static int getTestDBConnMaxRetries() {
        return Integer.parseInt(testProperties.getProperty("test.db.conn.max.retries", "2"));
    }

    public static int getTestDBConnRetryIntervalMs() {
        return Integer.parseInt(testProperties.getProperty("test.db.conn.retry.interval.ms", "100"));
    }

    public static int getTestMaxFallbackRetries() {
        return Integer.parseInt(testProperties.getProperty("test.db.max.fallback.retries", "2"));
    }

    // ============================================================================
    // TEST PIPELINE CONFIGURATION
    // ============================================================================
    
    public static boolean isTestNDRPipelineEnabled() {
        return Boolean.parseBoolean(testProperties.getProperty("test.pipeline.ndr.enabled", "true"));
    }

    public static boolean isTestShipmentsPipelineEnabled() {
        return Boolean.parseBoolean(testProperties.getProperty("test.pipeline.shipments.enabled", "true"));
    }

    public static String getTestNDRInputTopic() {
        return testProperties.getProperty("test.ndr.topic.input", "test-ndr-input-topic");
    }

    public static String getTestNDRFallbackTopic() {
        return testProperties.getProperty("test.ndr.topic.fallback", "test-ndr-fallback-topic");
    }

    public static String getTestShipmentsInputTopic() {
        return testProperties.getProperty("test.shipments.topic.input", "test-shipments-input-topic");
    }

    public static String getTestShipmentsFallbackTopic() {
        return testProperties.getProperty("test.shipments.topic.fallback", "test-shipments-fallback-topic");
    }

    // ============================================================================
    // TEST DATA GENERATION
    // ============================================================================
    
    public static int getTestBatchSize() {
        return Integer.parseInt(testProperties.getProperty("test.batch.size", "10"));
    }

    public static int getTestRecordCount() {
        return Integer.parseInt(testProperties.getProperty("test.record.count", "100"));
    }

    public static long getTestTimeoutMs() {
        return Long.parseLong(testProperties.getProperty("test.timeout.ms", "5000"));
    }

    // ============================================================================
    // TEST UTILITY METHODS
    // ============================================================================
    
    /**
     * Get a test-specific property with fallback to main config
     * @param key the property key
     * @param defaultValue the default value
     * @return the property value
     */
    public static String getTestProperty(String key, String defaultValue) {
        return testProperties.getProperty("test." + key, defaultValue);
    }

    /**
     * Get a test-specific integer property with fallback to main config
     * @param key the property key
     * @param defaultValue the default value
     * @return the property value as integer
     */
    public static int getTestIntProperty(String key, int defaultValue) {
        return Integer.parseInt(testProperties.getProperty("test." + key, String.valueOf(defaultValue)));
    }

    /**
     * Get a test-specific boolean property with fallback to main config
     * @param key the property key
     * @param defaultValue the default value
     * @return the property value as boolean
     */
    public static boolean getTestBooleanProperty(String key, boolean defaultValue) {
        return Boolean.parseBoolean(testProperties.getProperty("test." + key, String.valueOf(defaultValue)));
    }

    /**
     * Check if we're running in test mode
     * @return true if in test mode, false otherwise
     */
    public static boolean isTestMode() {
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
     * Get all test properties for debugging
     * @return a copy of all test properties
     */
    public static Properties getAllTestProperties() {
        Properties copy = new Properties();
        copy.putAll(testProperties);
        return copy;
    }

    /**
     * Log all test configuration for debugging
     */
    public static void logTestConfiguration() {
        LOGGER.info("=== Test Configuration ===");
        LOGGER.info("Database URL: {}", getTestDatabaseUrl());
        LOGGER.info("Database Username: {}", getTestDatabaseUsername());
        LOGGER.info("Database Pool Size: {}", getTestDatabasePoolSize());
        LOGGER.info("Kafka Bootstrap Servers: {}", getTestKafkaBootstrapServers());
        LOGGER.info("Schema Registry URL: {}", getTestSchemaRegistryUrl());
        LOGGER.info("Test Input Topic: {}", getTestInputTopic());
        LOGGER.info("Test Output Topic: {}", getTestOutputTopic());
        LOGGER.info("Flink Parallelism: {}", getTestParallelism());
        LOGGER.info("Checkpoint Interval: {}ms", getTestCheckpointIntervalMs());
        LOGGER.info("NDR Pipeline Enabled: {}", isTestNDRPipelineEnabled());
        LOGGER.info("Shipments Pipeline Enabled: {}", isTestShipmentsPipelineEnabled());
        LOGGER.info("Test Batch Size: {}", getTestBatchSize());
        LOGGER.info("Test Record Count: {}", getTestRecordCount());
        LOGGER.info("Test Timeout: {}ms", getTestTimeoutMs());
        LOGGER.info("=== End Test Configuration ===");
    }
} 