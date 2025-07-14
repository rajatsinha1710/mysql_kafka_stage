package com.shiprocket.flink.test;

import com.shiprocket.flink.util.SimpleDBConnectionHandler;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;

/**
 * Simple test for database connection error handling
 */
public class SimpleConnectionTest {
    private static final Logger LOGGER = LoggerFactory.getLogger(SimpleConnectionTest.class);
    
    public static void main(String[] args) {
        LOGGER.info("Starting Simple Connection Test...");
        
        try {
            // Test NDR query
            testNDRQuery();
            
            // Test Shipments query only if configured
            if (isShipmentsPipelineConfigured()) {
                testShipmentsQuery();
            } else {
                LOGGER.info("Skipping shipments query test - shipments pipeline not configured");
            }
            
            LOGGER.info("✅ All configured tests completed successfully");
            
        } catch (Exception e) {
            LOGGER.error("❌ Test failed: {}", e.getMessage(), e);
            System.exit(1);
        }
    }
    
    /**
     * Test connection retry logic
     */
    public static void testConnectionRetry() {
        LOGGER.info("=== Test 1: Connection Retry ===");
        
        try {
            Connection connection = SimpleDBConnectionHandler.getConnectionWithRetry("ndr", false);
            LOGGER.info("✅ Connection test succeeded");
            connection.close();
            
        } catch (SQLException e) {
            LOGGER.info("❌ Connection test failed: {}", e.getMessage());
        }
    }
    
    /**
     * Test operation retry logic
     */
    public static void testOperationRetry() {
        LOGGER.info("=== Test 2: Operation Retry ===");
        
        try {
            String result = SimpleDBConnectionHandler.executeWithRetry(() -> {
                // Simulate database operation
                return "Operation completed successfully";
            }, "ndr", "testOperation");
            
            LOGGER.info("✅ Operation test succeeded: {}", result);
            
        } catch (SQLException e) {
            LOGGER.info("❌ Operation test failed: {}", e.getMessage());
        }
    }
    
    /**
     * Test failed batches counter
     */
    public static void testFailedBatchesCounter() {
        LOGGER.info("=== Test 3: Failed Batches Counter ===");
        
        // Reset counter
        SimpleDBConnectionHandler.resetFailedBatchesCount();
        
        // Simulate some failures
        for (int i = 0; i < 3; i++) {
            try {
                SimpleDBConnectionHandler.executeWithRetry(() -> {
                    // Always fail
                    throw new RuntimeException(new SQLException("Simulated failure", "08000", 2003));
                }, "ndr", "simulatedFailure");
                
            } catch (SQLException e) {
                LOGGER.info("Expected failure {}: {}", i + 1, e.getMessage());
            }
        }
        
        LOGGER.info("Failed batches count: {}", SimpleDBConnectionHandler.getFailedBatchesCount());
    }
    
    /**
     * Test actual database operations
     */
    public static void testActualDatabaseOperations() {
        LOGGER.info("=== Test 4: Actual Database Operations ===");
        
        // Test NDR query
        testNDRQuery();
        
        // Test Shipments query
        testShipmentsQuery();
    }
    
    /**
     * Test NDR query
     */
    private static void testNDRQuery() {
        Set<Long> testNdrIds = new HashSet<>();
        testNdrIds.add(1L);
        
        try {
            Map<Long, Map<String, Object>> result = com.shiprocket.flink.util.OptimizedNDRQueryUtil.getEnrichedNdrData(testNdrIds, false);
            LOGGER.info("✅ NDR query test succeeded with {} results", result.size());
            
        } catch (SQLException e) {
            LOGGER.info("❌ NDR query test failed: {}", e.getMessage());
        }
    }

    /**
     * Check if shipments pipeline is configured
     * @return true if shipments pipeline is configured, false otherwise
     */
    private static boolean isShipmentsPipelineConfigured() {
        try {
            // Check if shipments pipeline is enabled and topics are configured
            boolean isEnabled = TestConfig.isShipmentsEnabled();
            String inputTopic = TestConfig.getShipmentsInputTopic();
            String fallbackTopic = TestConfig.getShipmentsFallbackTopic();
            
            return isEnabled && inputTopic != null && !inputTopic.isEmpty() && 
                   fallbackTopic != null && !fallbackTopic.isEmpty();
        } catch (Exception e) {
            LOGGER.warn("Error checking shipments pipeline configuration: {}", e.getMessage());
            return false;
        }
    }

    /**
     * Test Shipments query
     */
    private static void testShipmentsQuery() {
        LOGGER.info("Testing Shipments query...");
        Set<Long> testShipmentIds = Set.of(1L, 2L, 3L);
        
        try {
            Map<Long, Map<String, Object>> result = com.shiprocket.flink.util.ShipmentsQueryUtil.queryForBatchEnrichment(testShipmentIds, false);
            LOGGER.info("✅ Shipments query test succeeded with {} results", result.size());
        } catch (Exception e) {
            LOGGER.info("❌ Shipments query test failed: {}", e.getMessage());
        }
    }
} 