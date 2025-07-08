package com.shiprocket.flink.config;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import java.io.IOException;
import java.io.InputStream;
import java.util.Properties;

/**
 * Configuration class for NDR pipeline
 */
public class NDRConfig {
    private static final Logger LOGGER = LoggerFactory.getLogger(NDRConfig.class);
    private static final Properties properties = loadProperties();

    private static Properties loadProperties() {
        Properties props = new Properties();
        try (InputStream input = NDRConfig.class.getClassLoader().getResourceAsStream("application-prod.properties")) {
            if (input == null) {
                throw new RuntimeException("application-prod.properties not found");
            }
            props.load(input);
            LOGGER.info("NDR Application properties loaded successfully");
        } catch (IOException e) {
            throw new RuntimeException("Failed to load NDR application properties", e);
        }
        return props;
    }

    // NDR Topic Configuration
    public static String getNDRInputTopic() {
        return properties.getProperty("ndr.topic.input", "ndr-input-topic");
    }

    public static String getNDRFallbackTopic() {
        return properties.getProperty("ndr.topic.fallback", "ndr-fallback-topic");
    }

    public static String getNDROutputTopicD0D7() {
        return properties.getProperty("ndr.topic.output.d0d7", "ndr-output-d0d7-topic");
    }

    public static String getNDROutputTopicD8D15() {
        return properties.getProperty("ndr.topic.output.d8d15", "ndr-output-d8d15-topic");
    }

    public static String getNDROutputTopicD16D30() {
        return properties.getProperty("ndr.topic.output.d16d30", "ndr-output-d16d30-topic");
    }

    // Legacy methods for backward compatibility
    public static String getNDROutputTopicD0D2() {
        return getNDROutputTopicD0D7(); // Map to D0D7 for backward compatibility
    }

    public static String getNDROutputTopicD3D7() {
        return getNDROutputTopicD0D7(); // Map to D0D7 for backward compatibility
    }

    public static String getNDROutputTopic() {
        return properties.getProperty("ndr.topic.output", "ndr-output-topic");
    }

    public static String getNDRKafkaGroupId() {
        return properties.getProperty("ndr.kafka.group.id", "ndr-flink-group");
    }

    // NDR Database Configuration
    public static String getNDRPrimaryDbUrl() {
        return properties.getProperty("ndr.primary.db.url");
    }

    public static String getNDRPrimaryDbUsername() {
        return properties.getProperty("ndr.primary.db.username");
    }

    public static String getNDRPrimaryDbPassword() {
        return properties.getProperty("ndr.primary.db.password");
    }

    public static int getNDRPrimaryDbPoolSize() {
        return Integer.parseInt(properties.getProperty("ndr.primary.db.pool.size", "5"));
    }

    public static String getNDRFallbackDbUrl() {
        return properties.getProperty("ndr.fallback.db.url");
    }

    public static String getNDRFallbackDbUsername() {
        return properties.getProperty("ndr.fallback.db.username");
    }

    public static String getNDRFallbackDbPassword() {
        return properties.getProperty("ndr.fallback.db.password");
    }

    public static int getNDRFallbackDbPoolSize() {
        return Integer.parseInt(properties.getProperty("ndr.fallback.db.pool.size", "3"));
    }

    // NDR Processing Configuration
    public static int getNDRBatchSizeLimit() {
        return Integer.parseInt(properties.getProperty("ndr.batch.size.limit", "500"));
    }

    public static long getNDRBatchTimeoutMs() {
        return Long.parseLong(properties.getProperty("ndr.batch.timeout.ms", "2000"));
    }

    public static int getNDRMaxFallbackRetries() {
        return Integer.parseInt(properties.getProperty("ndr.max.fallback.retries", "2"));
    }

    public static int getNDRParallelism() {
        return Integer.parseInt(properties.getProperty("ndr.parallelism", "2"));
    }

    public static int getNDRMaxParallelism() {
        return Integer.parseInt(properties.getProperty("ndr.max.parallelism", "10"));
    }
} 