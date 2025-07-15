package com.shiprocket.flink.util;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.DisplayName;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.Connection;
import java.sql.SQLException;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Test to check actual DB connection with current configuration
 */
@DisplayName("DB Connection Test")
public class DBConnectionTest {
    
    private static final Logger LOGGER = LoggerFactory.getLogger(DBConnectionTest.class);
    
    @Test
    @DisplayName("Test Actual DB Connection")
    void testActualDBConnection() {
        LOGGER.info("🧪 Testing Actual DB Connection");
        LOGGER.info("=================================");
        
        try {
            // Test shipments pipeline connection
            LOGGER.info("Testing shipments pipeline connection...");
            Connection conn = SimpleDBConnectionHandler.getConnectionWithRetry("shipments", false);
            LOGGER.info("✅ Shipments pipeline connection successful");
            conn.close();
            
        } catch (SQLException e) {
            LOGGER.error("❌ Shipments pipeline connection failed: {}", e.getMessage());
            LOGGER.error("   - SQL State: {}", e.getSQLState());
            LOGGER.error("   - Error Code: {}", e.getErrorCode());
            fail("DB connection failed: " + e.getMessage());
        }
        
        try {
            // Test NDR pipeline connection
            LOGGER.info("Testing NDR pipeline connection...");
            Connection conn = SimpleDBConnectionHandler.getConnectionWithRetry("ndr", false);
            LOGGER.info("✅ NDR pipeline connection successful");
            conn.close();
            
        } catch (SQLException e) {
            LOGGER.error("❌ NDR pipeline connection failed: {}", e.getMessage());
            LOGGER.error("   - SQL State: {}", e.getSQLState());
            LOGGER.error("   - Error Code: {}", e.getErrorCode());
            fail("DB connection failed: " + e.getMessage());
        }
        
        LOGGER.info("✅ All DB connections successful!");
    }
} 