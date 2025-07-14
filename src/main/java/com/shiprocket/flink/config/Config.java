package com.shiprocket.flink.config;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import java.io.IOException;
import java.io.InputStream;
import java.util.Properties;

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

    // Kafka Config
    public static String getKafkaBootstrapServers() {
        return properties.getProperty("kafka.bootstrap.servers");
    }

    public static String getSchemaRegistryUrl() {
        return properties.getProperty("kafka.schema.registry.url");
    }

    public static String getKafkaGroupId() {
        return properties.getProperty("kafka.group.id");
    }

    // DB Config
    public static String getPrimaryDbUrl() {
        return properties.getProperty("primary.db.url");
    }

    public static String getPrimaryDbUsername() {
        return properties.getProperty("primary.db.username");
    }

    public static String getPrimaryDbPassword() {
        return properties.getProperty("primary.db.password");
    }

    public static int getPrimaryDbPoolSize() {
        return Integer.parseInt(properties.getProperty("primary.db.pool.size", "5"));
    }

    public static String getFallbackDbUrl() {
        return properties.getProperty("fallback.db.url");
    }

    public static String getFallbackDbUsername() {
        return properties.getProperty("fallback.db.username");
    }

    public static String getFallbackDbPassword() {
        return properties.getProperty("fallback.db.password");
    }

    public static int getFallbackDbPoolSize() {
        return Integer.parseInt(properties.getProperty("fallback.db.pool.size", "3"));
    }

    public static int getMaxFallbackRetries() {
        return Integer.parseInt(properties.getProperty("max.fallback.retries", "2"));
    }

    public static int getDBConnMaxRetries() {
        return Integer.parseInt(properties.getProperty("DB_conn_max_retries", "3"));
    }

    public static int getDBConnRetryIntervalMs() {
        return Integer.parseInt(properties.getProperty("DB_conn_retry_interval", "100"));
    }

    // Topic Config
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

    public static String getKafkaStartingOffset() {
        return properties.getProperty("kafka.starting.offset", "COMMITTED");
    }

    // Flink Configuration
    public static long getCheckpointIntervalMs() {
        return Long.parseLong(properties.getProperty("flink.checkpoint.interval.ms", "60000"));
    }

    public static int getParallelism() {
        return Integer.parseInt(properties.getProperty("flink.parallelism", "2"));
    }

    /**
     * Get shipments parallelism - returns default value since shipments pipeline is not configured
     * @return default parallelism value
     */
    public static int getShipmentsParallelism() {
        LOGGER.warn("Shipments pipeline is not configured, returning default parallelism");
        return Integer.parseInt(properties.getProperty("flink.parallelism", "2"));
    }
    
    /**
     * Get shipments max parallelism - returns default value since shipments pipeline is not configured
     * @return default max parallelism value
     */
    public static int getShipmentsMaxParallelism() {
        LOGGER.warn("Shipments pipeline is not configured, returning default max parallelism");
        return Integer.parseInt(properties.getProperty("flink.parallelism", "2"));
    }
}
