package com.shiprocket.flink.test;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Test Configuration
 * Provides configuration values from application-test.properties for testing
 */
public class TestConfig {
    private static final Logger LOGGER = LoggerFactory.getLogger(TestConfig.class);

    // Kafka Config
    public static String getKafkaBootstrapServers() {
        return TestConfigLoader.getProperty("kafka.bootstrap.servers", "test-kafka:9092");
    }

    public static String getSchemaRegistryUrl() {
        return TestConfigLoader.getProperty("kafka.schema.registry.url", "http://test-schema-registry:8081");
    }

    public static String getKafkaGroupId() {
        return TestConfigLoader.getProperty("kafka.group.id", "flink-consumer-test");
    }

    // DB Config
    public static String getPrimaryDbUrl() {
        return TestConfigLoader.getProperty("primary.db.url", "jdbc:mysql://test-mysql:3306/shiprocket_test?zeroDateTimeBehavior=convertToNull");
    }

    public static String getPrimaryDbUsername() {
        return TestConfigLoader.getProperty("primary.db.username", "shiprocket_test_user");
    }

    public static String getPrimaryDbPassword() {
        return TestConfigLoader.getProperty("primary.db.password", "test_password");
    }

    public static int getPrimaryDbPoolSize() {
        return TestConfigLoader.getPropertyAsInt("primary.db.pool.size", 10);
    }

    public static String getFallbackDbUrl() {
        return TestConfigLoader.getProperty("fallback.db.url", "jdbc:mysql://test-mysql:3306/shiprocket_test?zeroDateTimeBehavior=convertToNull");
    }

    public static String getFallbackDbUsername() {
        return TestConfigLoader.getProperty("fallback.db.username", "shiprocket_test_user");
    }

    public static String getFallbackDbPassword() {
        return TestConfigLoader.getProperty("fallback.db.password", "test_password");
    }

    public static int getFallbackDbPoolSize() {
        return TestConfigLoader.getPropertyAsInt("fallback.db.pool.size", 5);
    }

    public static int getMaxFallbackRetries() {
        return TestConfigLoader.getPropertyAsInt("max.fallback.retries", 2);
    }

    public static int getDBConnMaxRetries() {
        return TestConfigLoader.getPropertyAsInt("DB_conn_max_retries", 3);
    }

    public static int getDBConnRetryIntervalMs() {
        return TestConfigLoader.getPropertyAsInt("DB_conn_retry_interval", 500);
    }

    // Topic Config
    public static String getInputTopic() {
        return TestConfigLoader.getProperty("topic.input", "test.source_multichannel_avro.multichannel.shipments");
    }

    public static String getFallbackTopic() {
        return TestConfigLoader.getProperty("topic.fallback", "test-shipments-fallback");
    }

    public static String getOutputTopicD0D2() {
        return TestConfigLoader.getProperty("topic.output.d0d2", "test-shipments-output-d0d2");
    }

    public static String getOutputTopicD3D7() {
        return TestConfigLoader.getProperty("topic.output.d3d7", "test-shipments-output-d3d7");
    }

    public static String getOutputTopicD8D15() {
        return TestConfigLoader.getProperty("topic.output.d8d15", "test-shipments-output-d8d15");
    }

    public static String getOutputTopicD16D30() {
        return TestConfigLoader.getProperty("topic.output.d16d30", "test-shipments-output-d16d30");
    }

    public static String getKafkaStartingOffset() {
        return TestConfigLoader.getProperty("kafka.starting.offset", "COMMITTED");
    }

    // Flink Configuration
    public static long getCheckpointIntervalMs() {
        return TestConfigLoader.getPropertyAsLong("flink.checkpoint.interval.ms", 30000);
    }

    public static int getParallelism() {
        return TestConfigLoader.getPropertyAsInt("flink.parallelism", 2);
    }

    // NDR Configuration
    public static String getNDRInputTopic() {
        return TestConfigLoader.getProperty("ndr.topic.input", "test.source_multichannel_avro_deb3.multichannel.ndr_history");
    }

    public static String getNDRFallbackTopic() {
        return TestConfigLoader.getProperty("ndr.topic.fallback", "test-ndr-fallback");
    }

    public static String getNDROutputTopicD0D7() {
        return TestConfigLoader.getProperty("ndr.topic.output.d0d7", "test-ndr-output-d0d7");
    }

    public static String getNDROutputTopicD8D15() {
        return TestConfigLoader.getProperty("ndr.topic.output.d8d15", "test-ndr-output-d8d15");
    }

    public static String getNDROutputTopicD16D30() {
        return TestConfigLoader.getProperty("ndr.topic.output.d16d30", "test-ndr-output-d16d30");
    }

    public static String getNDRKafkaGroupId() {
        return TestConfigLoader.getProperty("ndr.kafka.group.id", "test-ndr-flink-group");
    }

    public static String getNDRPrimaryDbUrl() {
        return TestConfigLoader.getProperty("ndr.primary.db.url", "jdbc:mysql://test-mysql:3306/shiprocket_test?zeroDateTimeBehavior=convertToNull");
    }

    public static String getNDRPrimaryDbUsername() {
        return TestConfigLoader.getProperty("ndr.primary.db.username", "shiprocket_test_user");
    }

    public static String getNDRPrimaryDbPassword() {
        return TestConfigLoader.getProperty("ndr.primary.db.password", "test_password");
    }

    public static int getNDRPrimaryDbPoolSize() {
        return TestConfigLoader.getPropertyAsInt("ndr.primary.db.pool.size", 10);
    }

    public static String getNDRFallbackDbUrl() {
        return TestConfigLoader.getProperty("ndr.fallback.db.url", "jdbc:mysql://test-mysql:3306/shiprocket_test?zeroDateTimeBehavior=convertToNull");
    }

    public static String getNDRFallbackDbUsername() {
        return TestConfigLoader.getProperty("ndr.fallback.db.username", "shiprocket_test_user");
    }

    public static String getNDRFallbackDbPassword() {
        return TestConfigLoader.getProperty("ndr.fallback.db.password", "test_password");
    }

    public static int getNDRFallbackDbPoolSize() {
        return TestConfigLoader.getPropertyAsInt("ndr.fallback.db.pool.size", 5);
    }

    public static int getNDRBatchSizeLimit() {
        return TestConfigLoader.getPropertyAsInt("ndr.batch.size.limit", 50);
    }

    public static long getNDRBatchTimeoutMs() {
        return TestConfigLoader.getPropertyAsLong("ndr.batch.timeout.ms", 60000);
    }

    public static int getNDRMaxFallbackRetries() {
        return TestConfigLoader.getPropertyAsInt("ndr.max.fallback.retries", 2);
    }

    public static int getNDRParallelism() {
        return TestConfigLoader.getPropertyAsInt("ndr.parallelism", 2);
    }

    public static int getNDRMaxParallelism() {
        return TestConfigLoader.getPropertyAsInt("ndr.max.parallelism", 4);
    }

    // Shipments Configuration
    public static boolean isShipmentsEnabled() {
        return Boolean.parseBoolean(TestConfigLoader.getProperty("shipments.enabled", "true"));
    }

    public static String getShipmentsKafkaGroupId() {
        return TestConfigLoader.getProperty("shipments.kafka.group.id", "test-shipments-flink-group");
    }

    public static String getShipmentsInputTopic() {
        return TestConfigLoader.getProperty("shipments.topic.input", "test.source_multichannel_avro.multichannel.shipments");
    }

    public static String getShipmentsFallbackTopic() {
        return TestConfigLoader.getProperty("shipments.topic.fallback", "test-shipments-fallback");
    }

    public static String getShipmentsOutputTopic() {
        return TestConfigLoader.getProperty("shipments.topic.output", "test-shipments-output");
    }

    public static int getShipmentsBatchSizeLimit() {
        return TestConfigLoader.getPropertyAsInt("shipments.batch.size.limit", 100);
    }

    public static long getShipmentsBatchTimeoutMs() {
        return TestConfigLoader.getPropertyAsLong("shipments.batch.timeout.ms", 120000);
    }

    public static int getShipmentsMaxFallbackRetries() {
        return TestConfigLoader.getPropertyAsInt("shipments.max.fallback.retries", 2);
    }

    public static long getShipmentsProcessingDelayMs() {
        return TestConfigLoader.getPropertyAsLong("shipments.processing.delay.ms", 2000);
    }

    public static long getShipmentsCheckpointIntervalMs() {
        return TestConfigLoader.getPropertyAsLong("shipments.checkpoint.interval.ms", 30000);
    }

    public static int getShipmentsParallelism() {
        return TestConfigLoader.getPropertyAsInt("shipments.parallelism", 2);
    }
} 