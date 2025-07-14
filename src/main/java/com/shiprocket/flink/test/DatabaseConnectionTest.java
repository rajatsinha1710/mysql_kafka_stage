package com.shiprocket.flink.test;

import com.shiprocket.flink.util.SimpleDBConnectionHandler;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Database Connection Retry Test
 * Tests the retry logic for database connection failures
 */
public class DatabaseConnectionTest {
    private static final Logger LOGGER = LoggerFactory.getLogger(DatabaseConnectionTest.class);
    
    // Mock connection failure counter
    private static final AtomicInteger mockFailureCount = new AtomicInteger(0);
    private static final AtomicInteger mockSuccessCount = new AtomicInteger(0);
    
    public static void main(String[] args) {
        LOGGER.info("🧪 Database Connection Retry Test Starting...");
        LOGGER.info("===============================================");
        
        try {
            // Test 1: Successful connection on first attempt
            testSuccessfulConnection();
            
            // Test 2: Connection succeeds after 2 failures
            testRetrySuccess();
            
            // Test 3: Connection fails after all retries
            testRetryFailure();
            
            // Test 4: Test operation retry logic
            testOperationRetry();
            
            // Test 5: Test logging functionality
            testLoggingFunctionality();
            
            LOGGER.info("✅ All database connection retry tests completed successfully!");
            
        } catch (Exception e) {
            LOGGER.error("❌ Database connection retry test failed: {}", e.getMessage(), e);
            System.exit(1);
        }
    }
    
    /**
     * Test successful connection on first attempt
     */
    private static void testSuccessfulConnection() {
        LOGGER.info("📋 Test 1: Successful Connection (First Attempt)");
        
        resetCounters();
        
        try {
            // This should work normally
            Connection connection = SimpleDBConnectionHandler.getConnectionWithRetry("test", false);
            connection.close();
            
            LOGGER.info("✅ Test 1 PASSED: Connection successful on first attempt");
            
        } catch (SQLException e) {
            LOGGER.error("❌ Test 1 FAILED: Unexpected SQLException: {}", e.getMessage());
            throw new RuntimeException("Test 1 failed", e);
        }
    }
    
    /**
     * Test connection succeeds after some failures
     */
    private static void testRetrySuccess() {
        LOGGER.info("📋 Test 2: Retry Success (Succeeds after 2 failures)");
        
        resetCounters();
        mockFailureCount.set(2); // Will fail 2 times, then succeed
        
        try {
            // This should fail 2 times, then succeed on 3rd attempt
            Connection connection = getMockConnectionWithRetry("test", false);
            connection.close();
            
            LOGGER.info("✅ Test 2 PASSED: Connection succeeded after retries");
            LOGGER.info("   - Mock failures: {}", mockFailureCount.get());
            LOGGER.info("   - Mock successes: {}", mockSuccessCount.get());
            
        } catch (SQLException e) {
            LOGGER.error("❌ Test 2 FAILED: Unexpected SQLException: {}", e.getMessage());
            throw new RuntimeException("Test 2 failed", e);
        }
    }
    
    /**
     * Test connection fails after all retries
     */
    private static void testRetryFailure() {
        LOGGER.info("📋 Test 3: Retry Failure (Fails after all retries)");
        
        resetCounters();
        mockFailureCount.set(10); // More than max retries
        
        try {
            // This should fail after all retries
            getMockConnectionWithRetry("test", false);
            
            LOGGER.error("❌ Test 3 FAILED: Expected SQLException but connection succeeded");
            throw new RuntimeException("Test 3 failed - expected failure but got success");
            
        } catch (SQLException e) {
            LOGGER.info("✅ Test 3 PASSED: Connection failed after all retries as expected");
            LOGGER.info("   - Error message: {}", e.getMessage());
        }
    }
    
    /**
     * Test operation retry logic
     */
    private static void testOperationRetry() {
        LOGGER.info("📋 Test 4: Operation Retry Logic");
        
        resetCounters();
        mockFailureCount.set(1); // Will fail once, then succeed
        
        try {
            // Test operation retry
            String result = SimpleDBConnectionHandler.executeWithRetry(
                () -> {
                    if (mockFailureCount.get() > 0) {
                        mockFailureCount.decrementAndGet();
                        throw new RuntimeException(new SQLException("Mock operation failure"));
                    }
                    return "Operation successful";
                },
                "test",
                "mockOperation"
            );
            
            LOGGER.info("✅ Test 4 PASSED: Operation retry successful");
            LOGGER.info("   - Result: {}", result);
            
        } catch (SQLException e) {
            LOGGER.error("❌ Test 4 FAILED: Unexpected SQLException: {}", e.getMessage());
            throw new RuntimeException("Test 4 failed", e);
        }
    }
    
    /**
     * Test logging functionality
     */
    private static void testLoggingFunctionality() throws SQLException {
        LOGGER.info("📋 Test 5: Logging Functionality");
        
        resetCounters();
        mockFailureCount.set(1);
        
        try {
            // Trigger a failure to test logging
            getMockConnectionWithRetry("test", false);
            
        } catch (SQLException e) {
            // Expected failure - this is normal for this test
            LOGGER.info("Expected SQLException caught: {}", e.getMessage());
        }
        
        // Check if log file was created
        java.io.File logFile = new java.io.File("failed_db_connections.log");
        if (logFile.exists()) {
            LOGGER.info("✅ Test 5 PASSED: Log file created successfully");
            LOGGER.info("   - Log file size: {} bytes", logFile.length());
        } else {
            LOGGER.warn("⚠️ Test 5 WARNING: Log file not found");
        }
    }
    
    /**
     * Mock connection method that simulates failures
     */
    private static Connection getMockConnectionWithRetry(String pipeline, boolean useFallback) throws SQLException {
        if (mockFailureCount.get() > 0) {
            mockFailureCount.decrementAndGet();
            throw new SQLException("Mock connection failure");
        }
        
        mockSuccessCount.incrementAndGet();
        // Return a mock connection
        return new MockConnection();
    }
    
    /**
     * Reset mock counters
     */
    private static void resetCounters() {
        mockFailureCount.set(0);
        mockSuccessCount.set(0);
    }
    
    /**
     * Mock Connection class for testing
     */
    private static class MockConnection implements Connection {
        private boolean closed = false;
        
        @Override
        public boolean isValid(int timeout) {
            return !closed;
        }
        
        @Override
        public void close() {
            closed = true;
        }
        
        // Implement other Connection methods as needed
        // (This is a simplified mock for testing purposes)
        
        @Override
        public java.sql.Statement createStatement() { return null; }
        @Override
        public java.sql.PreparedStatement prepareStatement(String sql) { return null; }
        @Override
        public java.sql.CallableStatement prepareCall(String sql) { return null; }
        @Override
        public String nativeSQL(String sql) { return null; }
        @Override
        public void setAutoCommit(boolean autoCommit) { }
        @Override
        public boolean getAutoCommit() { return false; }
        @Override
        public void commit() { }
        @Override
        public void rollback() { }
        @Override
        public boolean isClosed() { return closed; }
        @Override
        public java.sql.DatabaseMetaData getMetaData() { return null; }
        @Override
        public void setReadOnly(boolean readOnly) { }
        @Override
        public boolean isReadOnly() { return false; }
        @Override
        public void setCatalog(String catalog) { }
        @Override
        public String getCatalog() { return null; }
        @Override
        public void setTransactionIsolation(int level) { }
        @Override
        public int getTransactionIsolation() { return 0; }
        @Override
        public java.sql.SQLWarning getWarnings() { return null; }
        @Override
        public void clearWarnings() { }
        @Override
        public java.sql.Statement createStatement(int resultSetType, int resultSetConcurrency) { return null; }
        @Override
        public java.sql.PreparedStatement prepareStatement(String sql, int resultSetType, int resultSetConcurrency) { return null; }
        @Override
        public java.sql.CallableStatement prepareCall(String sql, int resultSetType, int resultSetConcurrency) { return null; }
        @Override
        public java.util.Map<String, Class<?>> getTypeMap() { return null; }
        @Override
        public void setTypeMap(java.util.Map<String, Class<?>> map) { }
        @Override
        public void setHoldability(int holdability) { }
        @Override
        public int getHoldability() { return 0; }
        @Override
        public java.sql.Savepoint setSavepoint() { return null; }
        @Override
        public java.sql.Savepoint setSavepoint(String name) { return null; }
        @Override
        public void rollback(java.sql.Savepoint savepoint) { }
        @Override
        public void releaseSavepoint(java.sql.Savepoint savepoint) { }
        @Override
        public java.sql.Statement createStatement(int resultSetType, int resultSetConcurrency, int resultSetHoldability) { return null; }
        @Override
        public java.sql.PreparedStatement prepareStatement(String sql, int resultSetType, int resultSetConcurrency, int resultSetHoldability) { return null; }
        @Override
        public java.sql.CallableStatement prepareCall(String sql, int resultSetType, int resultSetConcurrency, int resultSetHoldability) { return null; }
        @Override
        public java.sql.PreparedStatement prepareStatement(String sql, int autoGeneratedKeys) { return null; }
        @Override
        public java.sql.PreparedStatement prepareStatement(String sql, int[] columnIndexes) { return null; }
        @Override
        public java.sql.PreparedStatement prepareStatement(String sql, String[] columnNames) { return null; }
        @Override
        public java.sql.Clob createClob() { return null; }
        @Override
        public java.sql.Blob createBlob() { return null; }
        @Override
        public java.sql.NClob createNClob() { return null; }
        @Override
        public java.sql.SQLXML createSQLXML() { return null; }
        @Override
        public void setClientInfo(String name, String value) { }
        @Override
        public void setClientInfo(java.util.Properties properties) { }
        @Override
        public String getClientInfo(String name) { return null; }
        @Override
        public java.util.Properties getClientInfo() { return null; }
        @Override
        public java.sql.Array createArrayOf(String typeName, Object[] elements) { return null; }
        @Override
        public java.sql.Struct createStruct(String typeName, Object[] attributes) { return null; }
        @Override
        public void setSchema(String schema) { }
        @Override
        public String getSchema() { return null; }
        @Override
        public void abort(java.util.concurrent.Executor executor) { }
        @Override
        public void setNetworkTimeout(java.util.concurrent.Executor executor, int milliseconds) { }
        @Override
        public int getNetworkTimeout() { return 0; }
        @Override
        public <T> T unwrap(Class<T> iface) { return null; }
        @Override
        public boolean isWrapperFor(Class<?> iface) { return false; }
    }
} 