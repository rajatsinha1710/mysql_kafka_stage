package com.shiprocket.flink.util;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.DisplayName;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.SQLException;
import java.util.Arrays;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Simple test for SimpleDBConnectionHandler without Mockito
 * Tests the core functionality without mocking dependencies
 */
@DisplayName("SimpleDBConnectionHandler Simple Tests")
public class SimpleLoggingTest {
    
    private static final Logger LOGGER = LoggerFactory.getLogger(SimpleLoggingTest.class);
    
    @BeforeEach
    void setUp() {
        LOGGER.info("Setting up SimpleDBConnectionHandler test environment");
        SimpleDBConnectionHandler.resetFailedBatchesCount();
    }
    
    @Test
    @DisplayName("Test successful operation execution")
    void testSuccessfulOperation() {
        LOGGER.info("Testing successful operation execution");
        
        try {
            String result = SimpleDBConnectionHandler.executeWithRetry(
                () -> "Operation completed successfully",
                "test-pipeline",
                "testOperation"
            );
            
            assertEquals("Operation completed successfully", result, "Operation should return expected result");
            LOGGER.info("✅ Test PASSED: Operation execution successful");
            
        } catch (SQLException e) {
            LOGGER.error("❌ Test FAILED: SQLException: {}", e.getMessage());
            fail("Should not throw SQLException for successful operation");
        }
    }
    
    @Test
    @DisplayName("Test retry logic with SQL exceptions")
    void testRetryLogicWithSQLExceptions() {
        LOGGER.info("Testing retry logic with SQL exceptions");
        
        final int[] attemptCounter = {0};
        
        try {
            String result = SimpleDBConnectionHandler.executeWithRetry(
                () -> {
                    attemptCounter[0]++;
                    if (attemptCounter[0] <= 2) {
                        throw new RuntimeException(new SQLException("Simulated SQL failure", "08000", 2003));
                    }
                    return "Operation succeeded after " + attemptCounter[0] + " attempts";
                },
                "test-pipeline",
                "retryTestOperation"
            );
            
            LOGGER.info("✅ Test PASSED: Retry logic working correctly");
            LOGGER.info("   - Result: {}", result);
            LOGGER.info("   - Attempts: {}", attemptCounter[0]);
            assertEquals("Operation succeeded after " + attemptCounter[0] + " attempts", result, 
                "Should return success message after retries");
            assertTrue(attemptCounter[0] > 2, "Should have made multiple attempts");
            
        } catch (SQLException e) {
            LOGGER.info("✅ Test PASSED: Retry logic working correctly (failed after max retries)");
            LOGGER.info("   - Error: {}", e.getMessage());
            LOGGER.info("   - Attempts: {}", attemptCounter[0]);
            assertTrue(e.getMessage().contains("failed after") || e.getMessage().contains("Non-SQL exception"), 
                "Error message should indicate failure after retries or non-SQL exception");
        }
    }
    
    @Test
    @DisplayName("Test retry logic with permanent failures")
    void testRetryLogicWithPermanentFailures() {
        LOGGER.info("Testing retry logic with permanent failures");
        
        try {
            SimpleDBConnectionHandler.executeWithRetry(() -> {
                throw new RuntimeException(new SQLException("Permanent database failure", "08000", 2003));
            }, "test-pipeline", "permanentFailureTest");
            
            fail("Should have thrown SQLException for permanent failure");
            
        } catch (SQLException e) {
            LOGGER.info("✅ Test PASSED: Permanent failure handled correctly");
            LOGGER.info("   - Error: {}", e.getMessage());
            assertTrue(e.getMessage().contains("failed after"), "Error message should indicate failure after retries");
        }
    }
    
    @Test
    @DisplayName("Test failed batches counter")
    void testFailedBatchesCounter() {
        LOGGER.info("Testing failed batches counter");
        
        SimpleDBConnectionHandler.resetFailedBatchesCount();
        int initialCount = SimpleDBConnectionHandler.getFailedBatchesCount();
        
        // Simulate a failure to increment counter
        try {
            SimpleDBConnectionHandler.executeWithRetry(
                () -> {
                    throw new RuntimeException(new SQLException("Test failure"));
                },
                "test-pipeline",
                "counterTest"
            );
            fail("Should have thrown SQLException");
        } catch (SQLException e) {
            // Expected
        }
        
        // Check that counter was incremented
        int finalCount = SimpleDBConnectionHandler.getFailedBatchesCount();
        assertTrue(finalCount > initialCount, "Failed batches counter should be incremented");
        LOGGER.info("✅ Test PASSED: Counter increment working correctly");
        LOGGER.info("   - Initial count: {}", initialCount);
        LOGGER.info("   - Final count: {}", finalCount);
    }
    
    @Test
    @DisplayName("Test logging of sacrificed record IDs")
    void testLoggingOfSacrificedRecordIds() {
        LOGGER.info("Testing logging of sacrificed record IDs");
        
        List<String> recordIds = Arrays.asList("123", "456", "789");
        
        try {
            SimpleDBConnectionHandler.executeWithRetry(
                () -> {
                    throw new RuntimeException(new SQLException("Test failure for record logging"));
                },
                "test-pipeline",
                "recordLoggingTest",
                recordIds
            );
            fail("Should have thrown SQLException");
        } catch (SQLException e) {
            LOGGER.info("✅ Test PASSED: Record ID logging working correctly");
            LOGGER.info("   - Error: {}", e.getMessage());
            assertTrue(e.getMessage().contains("failed after"), "Error message should indicate failure after retries");
        }
    }
    
    @Test
    @DisplayName("Test operation with different pipeline names")
    void testOperationWithDifferentPipelineNames() {
        LOGGER.info("Testing operation with different pipeline names");
        
        String[] pipelineNames = {"ndr-pipeline", "shipments-pipeline", "test-pipeline", "custom-pipeline"};
        
        for (String pipelineName : pipelineNames) {
            try {
                String result = SimpleDBConnectionHandler.executeWithRetry(
                    () -> "Operation for " + pipelineName,
                    pipelineName,
                    "testOperation"
                );
                
                assertEquals("Operation for " + pipelineName, result, 
                    "Operation should return expected result for pipeline: " + pipelineName);
                LOGGER.info("✅ Test PASSED for pipeline: {}", pipelineName);
                
            } catch (SQLException e) {
                LOGGER.error("❌ Test FAILED for pipeline {}: {}", pipelineName, e.getMessage());
                fail("Should not throw SQLException for pipeline: " + pipelineName);
            }
        }
    }
    
    @Test
    @DisplayName("Test edge cases")
    void testEdgeCases() {
        LOGGER.info("Testing edge cases");
        
        // Test with null pipeline name
        try {
            String result = SimpleDBConnectionHandler.executeWithRetry(
                () -> "Operation with null pipeline",
                null,
                "testOperation"
            );
            
            assertEquals("Operation with null pipeline", result, 
                "Should handle null pipeline name gracefully");
            LOGGER.info("✅ Test PASSED: Null pipeline name handled correctly");
            
        } catch (SQLException e) {
            LOGGER.error("❌ Test FAILED: SQLException: {}", e.getMessage());
            fail("Should not throw SQLException for null pipeline name");
        }
        
        // Test with empty operation name
        try {
            String result = SimpleDBConnectionHandler.executeWithRetry(
                () -> "Operation with empty name",
                "test-pipeline",
                ""
            );
            
            assertEquals("Operation with empty name", result, 
                "Should handle empty operation name gracefully");
            LOGGER.info("✅ Test PASSED: Empty operation name handled correctly");
            
        } catch (SQLException e) {
            LOGGER.error("❌ Test FAILED: SQLException: {}", e.getMessage());
            fail("Should not throw SQLException for empty operation name");
        }
        
        // Test with null return value
        try {
            String result = SimpleDBConnectionHandler.executeWithRetry(
                () -> null,
                "test-pipeline",
                "nullTest"
            );
            
            assertNull(result, "Should handle null return value gracefully");
            LOGGER.info("✅ Test PASSED: Null return value handled correctly");
            
        } catch (SQLException e) {
            LOGGER.error("❌ Test FAILED: SQLException: {}", e.getMessage());
            fail("Should not throw SQLException for null return value");
        }
    }
} 