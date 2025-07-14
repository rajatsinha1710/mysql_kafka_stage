package com.shiprocket.flink.config;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import java.io.IOException;
import java.io.InputStream;
import java.util.Properties;

/**
 * Kafka configuration manager supporting multiple pipeline configurations
 */
public class KafkaConfig {
    private static final Logger LOGGER = LoggerFactory.getLogger(KafkaConfig.class);
    private static final Properties properties = loadProperties();

    private static Properties loadProperties() {
        Properties props = new Properties();
        
        // Check if we're in test mode
        boolean isTestMode = isTestMode();
        String configFile = isTestMode ? "application-test.properties" : "application.properties";
        
        try (InputStream input = KafkaConfig.class.getClassLoader().getResourceAsStream(configFile)) {
            if (input == null) {
                if (isTestMode) {
                    // Fallback to application.properties if test properties not found
                    try (InputStream fallbackInput = KafkaConfig.class.getClassLoader().getResourceAsStream("application.properties")) {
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
                LOGGER.info("Kafka configuration properties loaded successfully from {}", configFile);
            }
        } catch (IOException e) {
            throw new RuntimeException("Failed to load Kafka configuration properties", e);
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

    // Global Kafka Configuration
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

    // Legacy methods for backward compatibility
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
} 