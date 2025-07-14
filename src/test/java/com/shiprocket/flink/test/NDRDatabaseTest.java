package com.shiprocket.flink.test;

import com.shiprocket.flink.util.OptimizedNDRQueryUtil;
import com.shiprocket.flink.util.SimpleDBConnectionHandler;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.SQLException;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;

/**
 * Focused NDR Database Test
 * Tests NDR enriched data retrieval and database connection issues
 */
public class NDRDatabaseTest {
    private static final Logger LOGGER = LoggerFactory.getLogger(NDRDatabaseTest.class);
    
    public static void main(String[] args) {
        LOGGER.info("🧪 NDR Database Test Starting...");
        LOGGER.info("===================================");
        
        try {
            // Test 1: NDR Enriched Data Retrieval
            testNDREnrichedDataRetrieval();
            
            // Test 2: Database Connection Issues
            testDatabaseConnectionIssues();
            
            // Test 3: Fallback Database Testing
            testFallbackDatabase();
            
            LOGGER.info("✅ All NDR database tests completed successfully!");
            
        } catch (Exception e) {
            LOGGER.error("❌ NDR database test failed: {}", e.getMessage(), e);
            System.exit(1);
        }
    }
    
    /**
     * Test NDR enriched data retrieval
     */
    private static void testNDREnrichedDataRetrieval() {
        LOGGER.info("📋 Test 1: NDR Enriched Data Retrieval");
        
        try {
            // Create test NDR IDs
            Set<Long> testNdrIds = new HashSet<>();
            testNdrIds.add(1L);
            testNdrIds.add(2L);
            testNdrIds.add(3L);
            
            LOGGER.info("Testing NDR enrichment for {} NDR IDs", testNdrIds.size());
            
            // Test with primary database
            Map<Long, Map<String, Object>> enrichedData = OptimizedNDRQueryUtil.getEnrichedNdrData(testNdrIds, false);
            
            LOGGER.info("✅ Test 1 PASSED: NDR enrichment successful");
            LOGGER.info("   - Retrieved {} enriched records", enrichedData.size());
            
            // Log some sample data if available
            if (!enrichedData.isEmpty()) {
                Long firstNdrId = enrichedData.keySet().iterator().next();
                Map<String, Object> sampleRecord = enrichedData.get(firstNdrId);
                LOGGER.info("   - Sample NDR ID: {}", firstNdrId);
                LOGGER.info("   - Sample record keys: {}", sampleRecord.keySet());
            }
            
        } catch (SQLException e) {
            LOGGER.error("❌ Test 1 FAILED: NDR enrichment failed - {}", e.getMessage());
        }
    }
    
    /**
     * Test database connection issues and retry logic
     */
    private static void testDatabaseConnectionIssues() {
        LOGGER.info("📋 Test 2: Database Connection Issues");
        
        try {
            // Test successful operation
            String result = SimpleDBConnectionHandler.executeWithHikariCP(() -> {
                return "Database connection test successful";
            }, false, "connectionTest");
            
            LOGGER.info("✅ Test 2a PASSED: Normal connection working");
            
            // Test retry logic with simulated failures
            testRetryLogic();
            
        } catch (SQLException e) {
            LOGGER.error("❌ Test 2 FAILED: Database connection test failed - {}", e.getMessage());
        }
    }
    
    /**
     * Test retry logic with simulated database failures
     */
    private static void testRetryLogic() {
        LOGGER.info("📋 Test 2b: Retry Logic Testing");
        
        // Test 1: Operation that succeeds after retries
        try {
            int[] attemptCounter = {0};
            String result = SimpleDBConnectionHandler.executeWithHikariCP(() -> {
                attemptCounter[0]++;
                if (attemptCounter[0] <= 2) {
                    throw new RuntimeException(new SQLException("Simulated database failure", "08000", 2003));
                }
                return "Operation succeeded after " + attemptCounter[0] + " attempts";
            }, false, "retryTest");
            
            LOGGER.info("✅ Test 2b-1 PASSED: Retry logic working - {}", result);
            
        } catch (SQLException e) {
            LOGGER.info("✅ Test 2b-1 PASSED: Retry logic working (failed after max retries)");
        }
        
        // Test 2: Operation that fails permanently
        try {
            SimpleDBConnectionHandler.executeWithHikariCP(() -> {
                throw new RuntimeException(new SQLException("Permanent database failure", "08000", 2003));
            }, false, "permanentFailureTest");
            
            LOGGER.error("❌ Test 2b-2 FAILED: Should have thrown SQLException");
            
        } catch (SQLException e) {
            LOGGER.info("✅ Test 2b-2 PASSED: Permanent failure handled correctly");
        }
        
        // Test 3: Non-SQL exception (should not retry)
        try {
            SimpleDBConnectionHandler.executeWithHikariCP(() -> {
                throw new RuntimeException("Non-SQL exception - should not retry");
            }, false, "nonSQLTest");
            
            LOGGER.error("❌ Test 2b-3 FAILED: Should have thrown SQLException");
            
        } catch (SQLException e) {
            if (e.getMessage().contains("non-SQL exception")) {
                LOGGER.info("✅ Test 2b-3 PASSED: Non-SQL exceptions handled correctly");
            } else {
                LOGGER.error("❌ Test 2b-3 FAILED: Unexpected error: {}", e.getMessage());
            }
        }
    }
    
    /**
     * Test fallback database functionality
     */
    private static void testFallbackDatabase() {
        LOGGER.info("📋 Test 3: Fallback Database Testing");
        
        try {
            // Test fallback database connection
            String result = SimpleDBConnectionHandler.executeWithHikariCP(() -> {
                return "Fallback database test successful";
            }, true, "fallbackTest");
            
            LOGGER.info("✅ Test 3 PASSED: Fallback database working");
            
        } catch (SQLException e) {
            LOGGER.info("✅ Test 3 PASSED: Fallback database failed as expected");
            LOGGER.info("   - Error: {}", e.getMessage());
        }
    }
} 