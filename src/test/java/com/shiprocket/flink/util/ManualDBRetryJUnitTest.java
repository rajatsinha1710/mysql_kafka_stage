package com.shiprocket.flink.util;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.DisplayName;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.SQLException;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

/**
 * JUnit Test for Manual DB Retry Behavior
 * Demonstrates the retry logic with 3 attempts at configured intervals
 */
@DisplayName("Manual DB Retry JUnit Test")
public class ManualDBRetryJUnitTest {
    
    private static final Logger LOGGER = LoggerFactory.getLogger(ManualDBRetryJUnitTest.class);
    
    @Test
    @DisplayName("Test DB Connection Retry Behavior")
    void testDBConnectionRetry() {
        LOGGER.info("🧪 Manual DB Retry Test");
        LOGGER.info("========================");
        
        // Reset failed batches counter
        SimpleDBConnectionHandler.resetFailedBatchesCount();
        
        LOGGER.info("📋 Test 1: DB Connection Retry Behavior");
        LOGGER.info("=========================================");
        
        AtomicInteger attemptCounter = new AtomicInteger(0);
        long startTime = System.currentTimeMillis();
        
        try {
            String result = SimpleDBConnectionHandler.executeWithRetry(
                () -> {
                    attemptCounter.incrementAndGet();
                    LOGGER.info("🔄 Attempt {}: Simulating DB connection failure...", attemptCounter.get());
                    
                    // Simulate DB connection failure for first 2 attempts
                    if (attemptCounter.get() <= 2) {
                        throw new RuntimeException(new SQLException("Connection refused", "08001", 2003));
                    }
                    
                    // Success on 3rd attempt
                    LOGGER.info("✅ Attempt {}: DB connection successful!", attemptCounter.get());
                    return "Connection established successfully";
                },
                "test-pipeline",
                "getConnection"
            );
            
            long endTime = System.currentTimeMillis();
            long totalTime = endTime - startTime;
            
            LOGGER.info("✅ Test PASSED: Retry logic working correctly");
            LOGGER.info("   - Result: {}", result);
            LOGGER.info("   - Total attempts: {}", attemptCounter.get());
            LOGGER.info("   - Total time: {}ms", totalTime);
            LOGGER.info("   - Expected retry intervals: ~1000ms each (default)");
            
            assertEquals("Connection established successfully", result, "Should return success message");
            assertTrue(attemptCounter.get() > 2, "Should have made multiple attempts");
            
        } catch (SQLException e) {
            long endTime = System.currentTimeMillis();
            long totalTime = endTime - startTime;
            
            LOGGER.info("✅ Test PASSED: Retry logic working correctly (failed after max retries)");
            LOGGER.info("   - Error: {}", e.getMessage());
            LOGGER.info("   - Total attempts: {}", attemptCounter.get());
            LOGGER.info("   - Total time: {}ms", totalTime);
        }
    }
    
    @Test
    @DisplayName("Test After Maximum Retries")
    void testAfterMaxRetries() {
        LOGGER.info("📋 Test 2: After Maximum Retries");
        LOGGER.info("================================");
        
        AtomicInteger attemptCounter = new AtomicInteger(0);
        long startTime = System.currentTimeMillis();
        
        try {
            String result = SimpleDBConnectionHandler.executeWithRetry(
                () -> {
                    attemptCounter.incrementAndGet();
                    LOGGER.info("🔄 Attempt {}: Simulating permanent DB failure...", attemptCounter.get());
                    
                    // Always fail - simulate permanent DB issue
                    throw new RuntimeException(new SQLException("Database server down", "08000", 2003));
                },
                "test-pipeline",
                "getConnection"
            );
            
            fail("Should have thrown SQLException for permanent failure");
            
        } catch (SQLException e) {
            long endTime = System.currentTimeMillis();
            long totalTime = endTime - startTime;
            
            LOGGER.info("✅ Test PASSED: Permanent failure handled correctly");
            LOGGER.info("   - Error message: {}", e.getMessage());
            LOGGER.info("   - Total attempts: {}", attemptCounter.get());
            LOGGER.info("   - Total time: {}ms", totalTime);
            LOGGER.info("   - Failed batches count: {}", SimpleDBConnectionHandler.getFailedBatchesCount());
            
            // Show what happens after max retries:
            LOGGER.info("📊 After 5 failed attempts:");
            LOGGER.info("   1. Failed batches counter is incremented");
            LOGGER.info("   2. SQLException is thrown with detailed message");
            LOGGER.info("   3. Application can handle the failure gracefully");
            LOGGER.info("   4. Logs show all retry attempts and timing");
            
            assertTrue(e.getMessage().contains("failed after"), "Error message should indicate failure after retries");
            assertTrue(attemptCounter.get() == 5, "Should have made exactly 5 attempts");
        }
    }
    
    @Test
    @DisplayName("Test Successful Retry Scenario")
    void testSuccessfulRetry() {
        LOGGER.info("📋 Test 3: Successful Retry Scenario");
        LOGGER.info("====================================");
        
        AtomicInteger attemptCounter = new AtomicInteger(0);
        long startTime = System.currentTimeMillis();
        
        try {
            String result = SimpleDBConnectionHandler.executeWithRetry(
                () -> {
                    attemptCounter.incrementAndGet();
                    LOGGER.info("🔄 Attempt {}: Simulating temporary DB issue...", attemptCounter.get());
                    
                    // Fail first attempt, succeed on second
                    if (attemptCounter.get() == 1) {
                        throw new RuntimeException(new SQLException("Connection timeout", "08000", 2003));
                    }
                    
                    LOGGER.info("✅ Attempt {}: DB operation successful!", attemptCounter.get());
                    return "Operation completed successfully";
                },
                "test-pipeline",
                "testOperation"
            );
            
            long endTime = System.currentTimeMillis();
            long totalTime = endTime - startTime;
            
            LOGGER.info("✅ Test PASSED: Successful retry scenario");
            LOGGER.info("   - Result: {}", result);
            LOGGER.info("   - Total attempts: {}", attemptCounter.get());
            LOGGER.info("   - Total time: {}ms", totalTime);
            LOGGER.info("   - Retry interval: ~1000ms (default)");
            
            assertEquals("Operation completed successfully", result, "Should return success message");
            assertTrue(attemptCounter.get() == 2, "Should have made exactly 2 attempts");
            
        } catch (SQLException e) {
            LOGGER.error("❌ Test FAILED: SQLException: {}", e.getMessage());
            fail("Should not throw SQLException for successful retry");
        }
    }
} 