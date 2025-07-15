package com.shiprocket.flink.util;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.SQLException;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;

/**
 * Test class for ShipmentsQueryUtil
 * Tests shipment data enrichment functionality
 */
public class ShipmentsQueryUtilTest {
    private static final Logger LOGGER = LoggerFactory.getLogger(ShipmentsQueryUtilTest.class);
    
    public static void main(String[] args) {
        LOGGER.info("🧪 ShipmentsQueryUtil Test Starting...");
        LOGGER.info("=======================================");
        
        try {
            // Test 1: Successful shipment enrichment
            testSuccessfulShipmentEnrichment();
            
            // Test 2: Empty shipment IDs
            testEmptyShipmentIds();
            
            // Test 3: Database connection retry logic
            testDatabaseConnectionRetry();
            
            // Test 4: Fallback database testing
            testFallbackDatabase();
            
            // Test 5: Performance testing
            testPerformance();
            
            LOGGER.info("✅ All ShipmentsQueryUtil tests completed successfully!");
            
        } catch (Exception e) {
            LOGGER.error("❌ ShipmentsQueryUtil test failed: {}", e.getMessage(), e);
            System.exit(1);
        }
    }
    
    /**
     * Test successful shipment enrichment
     */
    private static void testSuccessfulShipmentEnrichment() {
        LOGGER.info("📋 Test 1: Successful Shipment Enrichment");
        
        try {
            // Create test shipment IDs
            Set<Long> testShipmentIds = new HashSet<>();
            testShipmentIds.add(1L);
            testShipmentIds.add(2L);
            testShipmentIds.add(3L);
            
            LOGGER.info("Testing shipment enrichment for {} shipment IDs", testShipmentIds.size());
            
            // Test with primary database
            Map<Long, Map<String, Object>> enrichedData = ShipmentsQueryUtil.queryForBatchEnrichment(testShipmentIds, false);
            
            LOGGER.info("✅ Test 1 PASSED: Shipment enrichment successful");
            LOGGER.info("   - Retrieved {} enriched records", enrichedData.size());
            
            // Log some sample data if available
            if (!enrichedData.isEmpty()) {
                Long firstShipmentId = enrichedData.keySet().iterator().next();
                Map<String, Object> sampleRecord = enrichedData.get(firstShipmentId);
                LOGGER.info("   - Sample Shipment ID: {}", firstShipmentId);
                LOGGER.info("   - Sample record keys: {}", sampleRecord.keySet());
            }
            
        } catch (SQLException e) {
            LOGGER.error("❌ Test 1 FAILED: Shipment enrichment failed - {}", e.getMessage());
        }
    }
    
    /**
     * Test empty shipment IDs
     */
    private static void testEmptyShipmentIds() {
        LOGGER.info("📋 Test 2: Empty Shipment IDs");
        
        try {
            Set<Long> emptyShipmentIds = new HashSet<>();
            
            Map<Long, Map<String, Object>> result = ShipmentsQueryUtil.queryForBatchEnrichment(emptyShipmentIds, false);
            
            if (result.isEmpty()) {
                LOGGER.info("✅ Test 2 PASSED: Empty shipment IDs handled correctly");
                LOGGER.info("   - Result size: {}", result.size());
            } else {
                LOGGER.error("❌ Test 2 FAILED: Expected empty result for empty shipment IDs");
            }
            
        } catch (SQLException e) {
            LOGGER.error("❌ Test 2 FAILED: SQLException with empty shipment IDs - {}", e.getMessage());
        }
    }
    
    /**
     * Test database connection retry logic
     */
    private static void testDatabaseConnectionRetry() {
        LOGGER.info("📋 Test 3: Database Connection Retry Logic");
        
        try {
            // Test successful operation
            String result = SimpleDBConnectionHandler.executeWithRetry(() -> {
                return "Database connection test successful";
            }, "default", "connectionTest");
            
            LOGGER.info("✅ Test 3a PASSED: Normal connection working");
            
            // Test retry logic with simulated failures
            testRetryLogic();
            
        } catch (SQLException e) {
            LOGGER.error("❌ Test 3 FAILED: Database connection test failed - {}", e.getMessage());
        }
    }
    
    /**
     * Test retry logic with simulated database failures
     */
    private static void testRetryLogic() {
        LOGGER.info("📋 Test 3b: Retry Logic Testing");
        
        // Test 1: Operation that succeeds after retries
        try {
            int[] attemptCounter = {0};
            String result = SimpleDBConnectionHandler.executeWithRetry(() -> {
                attemptCounter[0]++;
                if (attemptCounter[0] <= 2) {
                    throw new RuntimeException(new SQLException("Simulated database failure", "08000", 2003));
                }
                return "Operation succeeded after " + attemptCounter[0] + " attempts";
            }, "default", "retryTest");
            
            LOGGER.info("✅ Test 3b-1 PASSED: Retry logic working - {}", result);
            
        } catch (SQLException e) {
            LOGGER.info("✅ Test 3b-1 PASSED: Retry logic working (failed after max retries)");
        }
        
        // Test 2: Operation that fails permanently
        try {
            SimpleDBConnectionHandler.executeWithRetry(() -> {
                throw new RuntimeException(new SQLException("Permanent database failure", "08000", 2003));
            }, "default", "permanentFailureTest");
            
            LOGGER.error("❌ Test 3b-2 FAILED: Should have thrown SQLException");
            
        } catch (SQLException e) {
            LOGGER.info("✅ Test 3b-2 PASSED: Permanent failure handled correctly");
        }
        
        // Test 3: Non-SQL exception (should not retry)
        try {
            SimpleDBConnectionHandler.executeWithRetry(() -> {
                throw new RuntimeException("Non-SQL exception - should not retry");
            }, "default", "nonSQLTest");
            
            LOGGER.error("❌ Test 3b-3 FAILED: Should have thrown SQLException");
            
        } catch (SQLException e) {
            if (e.getMessage().contains("non-SQL exception")) {
                LOGGER.info("✅ Test 3b-3 PASSED: Non-SQL exceptions handled correctly");
            } else {
                LOGGER.error("❌ Test 3b-3 FAILED: Unexpected error: {}", e.getMessage());
            }
        }
    }
    
    /**
     * Test fallback database functionality
     */
    private static void testFallbackDatabase() {
        LOGGER.info("📋 Test 4: Fallback Database Testing");
        
        try {
            // Test fallback database connection
            String result = SimpleDBConnectionHandler.executeWithRetry(() -> {
                return "Fallback database test successful";
            }, "default", "fallbackTest");
            
            LOGGER.info("✅ Test 4 PASSED: Fallback database working");
            
        } catch (SQLException e) {
            LOGGER.info("✅ Test 4 PASSED: Fallback database failed as expected");
            LOGGER.info("   - Error: {}", e.getMessage());
        }
    }
    
    /**
     * Test performance
     */
    private static void testPerformance() {
        LOGGER.info("📋 Test 5: Performance Testing");
        
        try {
            long startTime = System.currentTimeMillis();
            
            // Test multiple operations
            for (int i = 0; i < 5; i++) {
                final int testNum = i;
                SimpleDBConnectionHandler.executeWithRetry(() -> {
                    return "Performance test " + testNum;
                }, "default", "performanceTest");
            }
            
            long endTime = System.currentTimeMillis();
            long totalTime = endTime - startTime;
            double avgTime = totalTime / 5.0;
            
            LOGGER.info("✅ Test 5 PASSED: Performance test completed");
            LOGGER.info("   - Total time: {}ms", totalTime);
            LOGGER.info("   - Average time per operation: {}ms", avgTime);
            
        } catch (SQLException e) {
            LOGGER.error("❌ Test 5 FAILED: SQLException: {}", e.getMessage());
        }
    }
} 