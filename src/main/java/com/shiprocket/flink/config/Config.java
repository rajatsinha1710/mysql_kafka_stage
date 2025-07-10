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
        try (InputStream input = Config.class.getClassLoader().getResourceAsStream("application.properties")) {
            if (input == null) {
                throw new RuntimeException("application.properties not found");
            }
            props.load(input);
            LOGGER.info("Application test properties loaded successfully");
        } catch (IOException e) {
            throw new RuntimeException("Failed to load application test properties", e);
        }
        return props;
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

    public static int getShipmentsParallelism() {
        return Integer.parseInt(properties.getProperty("shipments.parallelism", "2"));
    }
    
    public static int getShipmentsMaxParallelism() {
        return Integer.parseInt(properties.getProperty("shipments.max.parallelism", "10"));
    }
}
