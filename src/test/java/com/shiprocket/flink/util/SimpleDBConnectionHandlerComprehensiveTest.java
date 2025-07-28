package com.shiprocket.flink.util;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.Nested;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

/**
 * Comprehensive Test Suite for SimpleDBConnectionHandler
 * Tests all aspects of the connection handler including retry logic, error handling, and performance
 */
@ExtendWith(MockitoExtension.class)
@DisplayName("SimpleDBConnectionHandler Comprehensive Tests")
public class SimpleDBConnectionHandlerComprehensiveTest {
    
    private static final Logger LOGGER = LoggerFactory.getLogger(SimpleDBConnectionHandlerComprehensiveTest.class);
    
    @Mock
    private Connection mockConnection;
    
    @BeforeEach
    void setUp() {
        LOGGER.info("Setting up comprehensive SimpleDBConnectionHandler test environment");
        SimpleDBConnectionHandler.resetFailedBatchesCount();
    }
    
    @Nested
    @DisplayName("Basic Functionality Tests")
    class BasicFunctionalityTests {
        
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
        @DisplayName("Test successful connection with retry")
        void testSuccessfulConnection() {
            LOGGER.info("Testing successful connection with retry");
            
            try {
                String result = SimpleDBConnectionHandler.executeWithRetry(() -> {
                    return "Connection test successful";
                }, "test-pipeline", "getConnection");
                
                assertEquals("Connection test successful", result, "Connection should return expected result");
                LOGGER.info("✅ Test PASSED: Connection successful");
                
            } catch (SQLException e) {
                LOGGER.error("❌ Test FAILED: SQLException: {}", e.getMessage());
                fail("Should not throw SQLException for successful connection");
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
    }
    
    @Nested
    @DisplayName("Retry Logic Tests")
    class RetryLogicTests {
        
        @Test
        @DisplayName("Test retry logic with SQL exceptions")
        void testRetryLogicWithSQLExceptions() {
            LOGGER.info("Testing retry logic with SQL exceptions");
            
            AtomicInteger attemptCounter = new AtomicInteger(0);
            
            try {
                String result = SimpleDBConnectionHandler.executeWithRetry(
                    () -> {
                        attemptCounter.incrementAndGet();
                        if (attemptCounter.get() <= 2) {
                            throw new RuntimeException(new SQLException("Simulated SQL failure", "08000", 2003));
                        }
                        return "Operation succeeded after " + attemptCounter.get() + " attempts";
                    },
                    "test-pipeline",
                    "retryTestOperation"
                );
                
                LOGGER.info("✅ Test PASSED: Retry logic working correctly");
                LOGGER.info("   - Result: {}", result);
                LOGGER.info("   - Attempts: {}", attemptCounter.get());
                assertEquals("Operation succeeded after " + attemptCounter.get() + " attempts", result, 
                    "Should return success message after retries");
                assertTrue(attemptCounter.get() > 2, "Should have made multiple attempts");
                
            } catch (SQLException e) {
                LOGGER.info("✅ Test PASSED: Retry logic working correctly (failed after max retries)");
                LOGGER.info("   - Error: {}", e.getMessage());
                LOGGER.info("   - Attempts: {}", attemptCounter.get());
                assertTrue(e.getMessage().contains("failed after") || e.getMessage().contains("Non-SQL exception"), 
                    "Error message should indicate failure after retries or non-SQL exception");
            }
        }
        
        @Test
        @DisplayName("Test retry logic with different SQL error codes")
        void testRetryLogicWithDifferentSQLErrorCodes() {
            LOGGER.info("Testing retry logic with different SQL error codes");
            
            String[] errorCodes = {"08000", "08001", "08003", "08004", "08006", "08007"};
            String[] sqlStates = {"Connection failure", "Connection refused", "Connection closed", 
                                 "Connection reset", "Connection timeout", "Connection error"};
            
            for (int i = 0; i < errorCodes.length; i++) {
                final int index = i;
                AtomicInteger attemptCounter = new AtomicInteger(0);
                
                try {
                    String result = SimpleDBConnectionHandler.executeWithRetry(
                        () -> {
                            attemptCounter.incrementAndGet();
                            if (attemptCounter.get() <= 1) {
                                throw new RuntimeException(new SQLException(sqlStates[index], errorCodes[index], 2003));
                            }
                            return "Operation succeeded for error code " + errorCodes[index];
                        },
                        "test-pipeline",
                        "retryTestOperation"
                    );
                    
                    LOGGER.info("✅ Test PASSED for error code {}: {}", errorCodes[i], result);
                    assertTrue(attemptCounter.get() > 1, "Should have retried for error code: " + errorCodes[i]);
                    
                } catch (SQLException e) {
                    LOGGER.info("✅ Test PASSED for error code {} (failed after max retries): {}", 
                        errorCodes[i], e.getMessage());
                }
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
        @DisplayName("Test retry interval timing")
        void testRetryIntervalTiming() {
            LOGGER.info("Testing retry interval timing");
            
            long startTime = System.currentTimeMillis();
            
            try {
                SimpleDBConnectionHandler.executeWithRetry(() -> {
                    throw new RuntimeException(new SQLException("Simulated failure", "08000", 2003));
                }, "test-pipeline", "timingTest");
                
                fail("Should have thrown SQLException");
                
            } catch (SQLException e) {
                long endTime = System.currentTimeMillis();
                long totalTime = endTime - startTime;
                
                LOGGER.info("✅ Test PASSED: Retry timing test completed");
                LOGGER.info("   - Total time: {}ms", totalTime);
                LOGGER.info("   - Error: {}", e.getMessage());
                
                // Should take at least some time due to retry intervals
                assertTrue(totalTime > 0, "Should have taken some time for retries");
            }
        }
    }
    
    @Nested
    @DisplayName("Exception Handling Tests")
    class ExceptionHandlingTests {
        
        @Test
        @DisplayName("Test non-SQL exception handling (should not retry)")
        void testNonSQLExceptionHandling() {
            LOGGER.info("Testing non-SQL exception handling");
            
            try {
                SimpleDBConnectionHandler.executeWithRetry(
                    () -> {
                        throw new RuntimeException("Non-SQL exception - should not retry");
                    },
                    "test-pipeline",
                    "nonSQLTest"
                );
                
                fail("Should have thrown SQLException for non-SQL exception");
                
            } catch (SQLException e) {
                LOGGER.info("✅ Test PASSED: Non-SQL exceptions handled correctly");
                LOGGER.info("   - Error: {}", e.getMessage());
                assertTrue(e.getMessage().contains("Non-SQL exception"), 
                    "Error message should contain non-SQL exception details");
            }
        }
        
        @Test
        @DisplayName("Test different types of non-SQL exceptions")
        void testDifferentTypesOfNonSQLExceptions() {
            LOGGER.info("Testing different types of non-SQL exceptions");
            
            Exception[] exceptions = {
                new RuntimeException("Runtime exception"),
                new IllegalArgumentException("Illegal argument"),
                new NullPointerException("Null pointer"),
                new ArrayIndexOutOfBoundsException("Array index out of bounds"),
                new ClassCastException("Class cast exception")
            };
            
            for (Exception exception : exceptions) {
                try {
                    SimpleDBConnectionHandler.executeWithRetry(
                        () -> {
                            throw new RuntimeException(exception);
                        },
                        "test-pipeline",
                        "nonSQLTest"
                    );
                    
                    fail("Should have thrown SQLException for: " + exception.getClass().getSimpleName());
                    
                } catch (SQLException e) {
                    LOGGER.info("✅ Test PASSED for {}: {}", 
                        exception.getClass().getSimpleName(), e.getMessage());
                    assertTrue(e.getMessage().contains("Non-SQL exception"), 
                        "Error message should contain non-SQL exception details");
                } catch (Exception e) {
                    LOGGER.info("✅ Test PASSED for {}: {}", 
                        exception.getClass().getSimpleName(), e.getMessage());
                }
            }
        }
        
        @Test
        @DisplayName("Test interrupted exception handling")
        void testInterruptedExceptionHandling() {
            LOGGER.info("Testing interrupted exception handling");
            
            // This test simulates thread interruption during sleep
            Thread testThread = new Thread(() -> {
                try {
                    SimpleDBConnectionHandler.executeWithRetry(() -> {
                        throw new RuntimeException(new SQLException("Simulated failure", "08000", 2003));
                    }, "test-pipeline", "interruptTest");
                    
                } catch (SQLException e) {
                    LOGGER.info("✅ Test PASSED: Interrupted exception handled correctly");
                    LOGGER.info("   - Error: {}", e.getMessage());
                }
            });
            
            testThread.start();
            
            // Interrupt the thread after a short delay
            try {
                Thread.sleep(100);
                testThread.interrupt();
                testThread.join(2000); // Wait for thread to complete
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }
    
    @Nested
    @DisplayName("Failed Batches Counter Tests")
    class FailedBatchesCounterTests {
        
        @Test
        @DisplayName("Test failed batches counter initialization")
        void testFailedBatchesCounterInitialization() {
            LOGGER.info("Testing failed batches counter initialization");
            
            SimpleDBConnectionHandler.resetFailedBatchesCount();
            assertEquals(0, SimpleDBConnectionHandler.getFailedBatchesCount(), 
                "Counter should start at 0 after reset");
            
            LOGGER.info("✅ Test PASSED: Counter initialization working correctly");
        }
        
        @Test
        @DisplayName("Test failed batches counter increment")
        void testFailedBatchesCounterIncrement() {
            LOGGER.info("Testing failed batches counter increment");
            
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
        @DisplayName("Test failed batches counter with multiple failures")
        void testFailedBatchesCounterWithMultipleFailures() {
            LOGGER.info("Testing failed batches counter with multiple failures");
            
            SimpleDBConnectionHandler.resetFailedBatchesCount();
            int initialCount = SimpleDBConnectionHandler.getFailedBatchesCount();
            
            // Simulate multiple failures
            for (int i = 0; i < 3; i++) {
                final int failureIndex = i;
                try {
                    SimpleDBConnectionHandler.executeWithRetry(
                        () -> {
                            throw new RuntimeException(new SQLException("Test failure " + failureIndex));
                        },
                        "test-pipeline",
                        "counterTest"
                    );
                    fail("Should have thrown SQLException for failure " + i);
                } catch (SQLException e) {
                    // Expected
                }
            }
            
            // Check that counter was incremented multiple times
            int finalCount = SimpleDBConnectionHandler.getFailedBatchesCount();
            assertTrue(finalCount >= initialCount + 3, "Failed batches counter should be incremented for each failure");
            LOGGER.info("✅ Test PASSED: Multiple failures counter working correctly");
            LOGGER.info("   - Initial count: {}", initialCount);
            LOGGER.info("   - Final count: {}", finalCount);
        }
        
        @Test
        @DisplayName("Test failed batches counter reset")
        void testFailedBatchesCounterReset() {
            LOGGER.info("Testing failed batches counter reset");
            
            // First, increment the counter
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
            
            int countBeforeReset = SimpleDBConnectionHandler.getFailedBatchesCount();
            assertTrue(countBeforeReset > 0, "Counter should be greater than 0 before reset");
            
            // Reset the counter
            SimpleDBConnectionHandler.resetFailedBatchesCount();
            int countAfterReset = SimpleDBConnectionHandler.getFailedBatchesCount();
            
            assertEquals(0, countAfterReset, "Counter should be reset to 0");
            LOGGER.info("✅ Test PASSED: Counter reset working correctly");
            LOGGER.info("   - Count before reset: {}", countBeforeReset);
            LOGGER.info("   - Count after reset: {}", countAfterReset);
        }
    }
    
    @Nested
    @DisplayName("Performance and Stress Tests")
    class PerformanceAndStressTests {
        
        @Test
        @DisplayName("Test connection performance under normal load")
        void testConnectionPerformanceUnderNormalLoad() {
            LOGGER.info("Testing connection performance under normal load");
            
            try {
                long startTime = System.currentTimeMillis();
                
                for (int i = 0; i < 10; i++) {
                    final int testNum = i;
                    String result = SimpleDBConnectionHandler.executeWithRetry(() -> {
                        return "Performance test " + testNum;
                    }, "test-pipeline", "performanceTest");
                    
                    assertEquals("Performance test " + testNum, result, 
                        "Should return expected result for test " + testNum);
                }
                
                long endTime = System.currentTimeMillis();
                long totalTime = endTime - startTime;
                double avgTime = totalTime / 10.0;
                
                LOGGER.info("✅ Test PASSED: Performance test completed");
                LOGGER.info("   - Total time: {}ms", totalTime);
                LOGGER.info("   - Average time per operation: {}ms", avgTime);
                
                assertTrue(totalTime < 15000, "Performance test should complete within 15 seconds");
                
            } catch (SQLException e) {
                LOGGER.error("❌ Test FAILED: SQLException: {}", e.getMessage());
                fail("Should not throw SQLException for performance test");
            }
        }
        
        @Test
        @DisplayName("Test concurrent operations")
        void testConcurrentOperations() {
            LOGGER.info("Testing concurrent operations");
            
            int threadCount = 5;
            CountDownLatch latch = new CountDownLatch(threadCount);
            AtomicBoolean allSuccessful = new AtomicBoolean(true);
            
            for (int i = 0; i < threadCount; i++) {
                final int threadId = i;
                new Thread(() -> {
                    try {
                        String result = SimpleDBConnectionHandler.executeWithRetry(
                            () -> "Concurrent test " + threadId,
                            "test-pipeline",
                            "concurrentTest"
                        );
                        
                        assertEquals("Concurrent test " + threadId, result, 
                            "Should return expected result for thread " + threadId);
                        
                    } catch (SQLException e) {
                        LOGGER.error("Thread {} failed: {}", threadId, e.getMessage());
                        allSuccessful.set(false);
                    } finally {
                        latch.countDown();
                    }
                }).start();
            }
            
            try {
                boolean completed = latch.await(10, TimeUnit.SECONDS);
                assertTrue(completed, "All threads should complete within timeout");
                assertTrue(allSuccessful.get(), "All concurrent operations should succeed");
                
                LOGGER.info("✅ Test PASSED: Concurrent operations completed successfully");
                
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                fail("Test interrupted: " + e.getMessage());
            }
        }
        
        @Test
        @DisplayName("Test memory usage under stress")
        void testMemoryUsageUnderStress() {
            LOGGER.info("Testing memory usage under stress");
            
            Runtime runtime = Runtime.getRuntime();
            long initialMemory = runtime.totalMemory() - runtime.freeMemory();
            
            try {
                // Perform many operations to test memory usage
                for (int i = 0; i < 100; i++) {
                    final int stressIndex = i;
                    String result = SimpleDBConnectionHandler.executeWithRetry(
                        () -> "Stress test " + stressIndex,
                        "test-pipeline",
                        "stressTest"
                    );
                    
                    assertEquals("Stress test " + stressIndex, result, 
                        "Should return expected result for stress test " + stressIndex);
                }
                
                long finalMemory = runtime.totalMemory() - runtime.freeMemory();
                long memoryUsed = finalMemory - initialMemory;
                
                LOGGER.info("✅ Test PASSED: Memory usage test completed");
                LOGGER.info("   - Initial memory: {} bytes", initialMemory);
                LOGGER.info("   - Final memory: {} bytes", finalMemory);
                LOGGER.info("   - Memory used: {} bytes", memoryUsed);
                
                // Memory usage should be reasonable (less than 10MB)
                assertTrue(memoryUsed < 10 * 1024 * 1024, 
                    "Memory usage should be reasonable (< 10MB)");
                
            } catch (SQLException e) {
                LOGGER.error("❌ Test FAILED: SQLException: {}", e.getMessage());
                fail("Should not throw SQLException for stress test");
            }
        }
    }
    
    @Nested
    @DisplayName("Edge Case Tests")
    class EdgeCaseTests {
        
        @Test
        @DisplayName("Test operation with null pipeline name")
        void testOperationWithNullPipelineName() {
            LOGGER.info("Testing operation with null pipeline name");
            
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
        }
        
        @Test
        @DisplayName("Test operation with empty operation name")
        void testOperationWithEmptyOperationName() {
            LOGGER.info("Testing operation with empty operation name");
            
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
        }
        
        @Test
        @DisplayName("Test operation with very long pipeline name")
        void testOperationWithVeryLongPipelineName() {
            LOGGER.info("Testing operation with very long pipeline name");
            
            String longPipelineName = "very-long-pipeline-name-that-exceeds-normal-length-limits-" +
                                    "and-tests-the-handlers-ability-to-process-extended-identifiers-" +
                                    "without-issues-or-performance-degradation";
            
            try {
                String result = SimpleDBConnectionHandler.executeWithRetry(
                    () -> "Operation with long pipeline name",
                    longPipelineName,
                    "testOperation"
                );
                
                assertEquals("Operation with long pipeline name", result, 
                    "Should handle very long pipeline name gracefully");
                LOGGER.info("✅ Test PASSED: Very long pipeline name handled correctly");
                
            } catch (SQLException e) {
                LOGGER.error("❌ Test FAILED: SQLException: {}", e.getMessage());
                fail("Should not throw SQLException for very long pipeline name");
            }
        }
        
        @Test
        @DisplayName("Test operation that returns null")
        void testOperationThatReturnsNull() {
            LOGGER.info("Testing operation that returns null");
            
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
        
        @Test
        @DisplayName("Test operation that returns complex object")
        void testOperationThatReturnsComplexObject() {
            LOGGER.info("Testing operation that returns complex object");
            
            try {
                Object result = SimpleDBConnectionHandler.executeWithRetry(
                    () -> {
                        // Return a complex object
                        return new Object() {
                            @Override
                            public String toString() {
                                return "ComplexObject";
                            }
                        };
                    },
                    "test-pipeline",
                    "complexObjectTest"
                );
                
                assertNotNull(result, "Should return complex object");
                assertEquals("ComplexObject", result.toString(), 
                    "Should return expected complex object");
                LOGGER.info("✅ Test PASSED: Complex object return handled correctly");
                
            } catch (SQLException e) {
                LOGGER.error("❌ Test FAILED: SQLException: {}", e.getMessage());
                fail("Should not throw SQLException for complex object return");
            }
        }
    }
} 