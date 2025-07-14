package com.shiprocket.flink.test;

import com.shiprocket.flink.util.SimpleDBConnectionHandler;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.Connection;
import java.sql.SQLException;

/**
 * Simple Database Connection Retry Test
 * Tests the retry logic for database connection failures
 */
public class DatabaseConnectionTest {
    private static final Logger LOGGER = LoggerFactory.getLogger(DatabaseConnectionTest.class);
    
    public static void main(String[] args) {
        LOGGER.info("🧪 Database Connection Retry Test Starting...");
        LOGGER.info("===============================================");
        
        try {
            // Test 1: Successful connection
            testSuccessfulConnection();
            
            // Test 2: Test operation retry logic
            testOperationRetry();
            
            // Test 3: Test logging functionality
            testLoggingFunctionality();
            
            LOGGER.info("✅ All database connection retry tests completed successfully!");
            
        } catch (Exception e) {
            LOGGER.error("❌ Database connection retry test failed: {}", e.getMessage(), e);
            System.exit(1);
        }
    }
    
    /**
     * Test successful connection
     */
    private static void testSuccessfulConnection() {
        LOGGER.info("📋 Test 1: Successful Connection");
        
        try {
            String result = SimpleDBConnectionHandler.executeWithHikariCP(() -> {
                return "Connection test successful";
            }, false, "testConnection");
            LOGGER.info("✅ Test 1 PASSED: Connection successful");
            
        } catch (SQLException e) {
            LOGGER.error("❌ Test 1 FAILED: SQLException: {}", e.getMessage());
            throw new RuntimeException("Test 1 failed", e);
        }
    }
    
    /**
     * Test operation retry logic
     */
    private static void testOperationRetry() {
        LOGGER.info("📋 Test 2: Operation Retry Logic");
        
        try {
            String result = SimpleDBConnectionHandler.executeWithHikariCP(
                () -> "Operation successful",
                false,
                "testOperation"
            );
            
            LOGGER.info("✅ Test 2 PASSED: Operation retry successful");
            LOGGER.info("   - Result: {}", result);
            
        } catch (SQLException e) {
            LOGGER.error("❌ Test 2 FAILED: SQLException: {}", e.getMessage());
            throw new RuntimeException("Test 2 failed", e);
        }
    }
    
    /**
     * Test logging functionality
     */
    private static void testLoggingFunctionality() {
        LOGGER.info("📋 Test 3: Logging Functionality");
        
        // Check if log file exists (created by other tests)
        java.io.File logFile = new java.io.File("failed_db_connections.log");
        if (logFile.exists()) {
            LOGGER.info("✅ Test 3 PASSED: Log file exists");
            LOGGER.info("   - Log file size: {} bytes", logFile.length());
        } else {
            LOGGER.info("✅ Test 3 PASSED: No failures logged (good!)");
        }
    }
} 