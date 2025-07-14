package com.shiprocket.flink.test;

import com.shiprocket.flink.util.NDRQueryTester;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Test Runner for NDR Query Validation
 * Executes comprehensive tests against SQL script logic
 * Uses application-test.properties for configuration
 */
public class TestRunner {
    private static final Logger LOGGER = LoggerFactory.getLogger(TestRunner.class);
    
    public static void main(String[] args) {
        LOGGER.info("🧪 NDR Query Test Runner Starting...");
        LOGGER.info("=========================================");
        LOGGER.info("📋 Using application-test.properties for configuration");
        
        try {
            // Verify test configuration is loaded
            LOGGER.info("🔧 Test Configuration:");
            LOGGER.info("  - Kafka Bootstrap Servers: {}", TestConfig.getKafkaBootstrapServers());
            LOGGER.info("  - Primary DB URL: {}", TestConfig.getPrimaryDbUrl());
            LOGGER.info("  - NDR Input Topic: {}", TestConfig.getNDRInputTopic());
            LOGGER.info("  - Shipments Enabled: {}", TestConfig.isShipmentsEnabled());
            
            // Run all tests
            NDRQueryTester.runAllTests();
            
        } catch (Exception e) {
            LOGGER.error("❌ Test execution failed: {}", e.getMessage(), e);
            System.exit(1);
        }
        
        LOGGER.info("🏁 Test execution completed");
    }
} 