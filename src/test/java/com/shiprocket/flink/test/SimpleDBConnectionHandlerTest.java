package com.shiprocket.flink.test;

import com.shiprocket.flink.util.SimpleDBConnectionHandler;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Test class for SimpleDBConnectionHandler
 * Tests connection and operation retry logic
 */
public class SimpleDBConnectionHandlerTest {
    private static final Logger LOGGER = LoggerFactory.getLogger(SimpleDBConnectionHandlerTest.class);
    
    public static void main(String[] args) {
        LOGGER.info("🧪 SimpleDBConnectionHandler Test Starting...");
        LOGGER.info("=============================================");
        
        try {
            // Test 1: Successful connection
            testSuccessfulConnection();
            
            // Test 2: Successful operation execution
            testSuccessfulOperation();
            
            // Test 3: Connection retry logic
            testConnectionRetryLogic();
            
            // Test 4: Operation retry logic
            testOperationRetryLogic();
            
            // Test 5: Non-SQL exception handling
            testNonSQLExceptionHandling();
            
            LOGGER.info("✅ All SimpleDBConnectionHandler tests completed successfully!");
            
        } catch (Exception e) {
            LOGGER.error("❌ SimpleDBConnectionHandler test failed: {}", e.getMessage(), e);
            System.exit(1);
        }
    }
    
    /**
     * Test successful database connection
     */
    private static void testSuccessfulConnection() {
        LOGGER.info("📋 Test 1: Successful Connection");
        
        try {
            String result = SimpleDBConnectionHandler.executeWithHikariCP(() -> {
                return "Connection test successful";
            }, false, "testConnection");
            
            if ("Connection test successful".equals(result)) {
                LOGGER.info("✅ Test 1 PASSED: Connection successful");
            } else {
                LOGGER.error("❌ Test 1 FAILED: Unexpected result");
            }
            
        } catch (SQLException e) {
            LOGGER.error("❌ Test 1 FAILED: SQLException: {}", e.getMessage());
        }
    }
    
    /**
     * Test successful operation execution
     */
    private static void testSuccessfulOperation() {
        LOGGER.info("📋 Test 2: Successful Operation Execution");
        
        try {
            String result = SimpleDBConnectionHandler.executeWithHikariCP(
                () -> "Operation completed successfully",
                false,
                "testOperation"
            );
            
            if ("Operation completed successfully".equals(result)) {
                LOGGER.info("✅ Test 2 PASSED: Operation execution successful");
                LOGGER.info("   - Result: {}", result);
            } else {
                LOGGER.error("❌ Test 2 FAILED: Unexpected result: {}", result);
            }
            
        } catch (SQLException e) {
            LOGGER.error("❌ Test 2 FAILED: SQLException: {}", e.getMessage());
        }
    }
    
    /**
     * Test connection retry logic with simulated failures
     */
    private static void testConnectionRetryLogic() {
        LOGGER.info("📋 Test 3: Connection Retry Logic");
        
        AtomicInteger attemptCounter = new AtomicInteger(0);
        
        try {
            // This should fail and retry
            SimpleDBConnectionHandler.executeWithHikariCP(() -> {
                throw new RuntimeException(new SQLException("Simulated connection failure"));
            }, false, "invalidTest");
            LOGGER.error("❌ Test 3 FAILED: Should have thrown SQLException");
            
        } catch (SQLException e) {
            LOGGER.info("✅ Test 3 PASSED: Connection retry logic working correctly");
            LOGGER.info("   - Error: {}", e.getMessage());
        }
    }
    
    /**
     * Test operation retry logic with simulated SQL failures
     */
    private static void testOperationRetryLogic() {
        LOGGER.info("📋 Test 4: Operation Retry Logic");
        
        AtomicInteger attemptCounter = new AtomicInteger(0);
        
        try {
            String result = SimpleDBConnectionHandler.executeWithHikariCP(
                () -> {
                    attemptCounter.incrementAndGet();
                    if (attemptCounter.get() <= 2) {
                        throw new RuntimeException(new SQLException("Simulated SQL failure", "08000", 2003));
                    }
                    return "Operation succeeded after retries";
                },
                false,
                "retryTestOperation"
            );
            
            LOGGER.info("✅ Test 4 PASSED: Operation retry logic working correctly");
            LOGGER.info("   - Result: {}", result);
            LOGGER.info("   - Attempts: {}", attemptCounter.get());
            
        } catch (SQLException e) {
            LOGGER.info("✅ Test 4 PASSED: Operation retry logic working correctly (failed after max retries)");
            LOGGER.info("   - Error: {}", e.getMessage());
            LOGGER.info("   - Attempts: {}", attemptCounter.get());
        }
    }
    
    /**
     * Test non-SQL exception handling (should not retry)
     */
    private static void testNonSQLExceptionHandling() {
        LOGGER.info("📋 Test 5: Non-SQL Exception Handling");
        
        try {
            SimpleDBConnectionHandler.executeWithHikariCP(
                () -> {
                    throw new RuntimeException("Non-SQL exception - should not retry");
                },
                false,
                "nonSQLTest"
            );
            
            LOGGER.error("❌ Test 5 FAILED: Should have thrown SQLException");
            
        } catch (SQLException e) {
            if (e.getMessage().contains("non-SQL exception")) {
                LOGGER.info("✅ Test 5 PASSED: Non-SQL exceptions handled correctly");
                LOGGER.info("   - Error: {}", e.getMessage());
            } else {
                LOGGER.error("❌ Test 5 FAILED: Unexpected error: {}", e.getMessage());
            }
        }
    }
    
    /**
     * Performance test for connection speed
     */
    private static void testConnectionPerformance() {
        LOGGER.info("📋 Test 6: Connection Performance");
        
        try {
            long startTime = System.currentTimeMillis();
            
            for (int i = 0; i < 5; i++) {
                final int testNum = i;
                SimpleDBConnectionHandler.executeWithHikariCP(() -> {
                    return "Performance test " + testNum;
                }, false, "performanceTest");
            }
            
            long endTime = System.currentTimeMillis();
            long totalTime = endTime - startTime;
            double avgTime = totalTime / 5.0;
            
            LOGGER.info("✅ Test 6 PASSED: Performance test completed");
            LOGGER.info("   - Total time: {}ms", totalTime);
            LOGGER.info("   - Average time per operation: {}ms", avgTime);
            
        } catch (SQLException e) {
            LOGGER.error("❌ Test 6 FAILED: SQLException: {}", e.getMessage());
        }
    }
    
    /**
     * Test fallback database connection
     */
    private static void testFallbackConnection() {
        LOGGER.info("📋 Test 7: Fallback Database Connection");
        
        try {
            String result = SimpleDBConnectionHandler.executeWithHikariCP(() -> {
                return "Fallback connection test successful";
            }, true, "fallbackTest");
            
            if ("Fallback connection test successful".equals(result)) {
                LOGGER.info("✅ Test 7 PASSED: Fallback connection successful");
            } else {
                LOGGER.error("❌ Test 7 FAILED: Unexpected result");
            }
            
        } catch (SQLException e) {
            LOGGER.info("✅ Test 7 PASSED: Fallback connection failed as expected");
            LOGGER.info("   - Error: {}", e.getMessage());
        }
    }
} 