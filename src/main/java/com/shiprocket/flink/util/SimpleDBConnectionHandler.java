package com.shiprocket.flink.util;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;

import static com.shiprocket.flink.config.Config.*;

public class SimpleDBConnectionHandler {
    private static final Logger LOGGER = LoggerFactory.getLogger(SimpleDBConnectionHandler.class);
    private static final int MAX_RETRIES = getDBConnMaxRetries();
    private static final int RETRY_INTERVAL_MS = getDBConnRetryIntervalMs();
    private static final AtomicInteger failedBatches = new AtomicInteger();
    
    /**
     * Gets a DB connection using retry logic.
     */
    public static Connection getConnectionWithRetry(String pipeline, boolean useFallback) throws SQLException {
        return executeWithRetry(() -> {
            try {
                return com.shiprocket.flink.db.MultiDatabaseManager.getConnection(pipeline, useFallback);
            } catch (SQLException e) {
                throw new RuntimeException(e);
            }
        }, pipeline, "getConnection");
    }
    
    /**
     * Executes any DB operation with retry logic using HikariCP.
     */
    public static <T> T executeWithHikariCP(Supplier<T> operation, boolean useFallback, String operationName) throws SQLException {
        return executeWithRetry(() -> {
            try {
                return operation.get();
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
        }, "hikaricp", operationName);
    }
    
    /**
     * Executes any DB operation with retry logic.
     */
    public static <T> T executeWithRetry(Supplier<T> operation, String pipeline, String operationName) throws SQLException {
        SQLException lastException = null;
        
        for (int attempt = 1; attempt <= MAX_RETRIES; attempt++) {
            try {
                LOGGER.info("{} '{}' for pipeline '{}' (attempt {}/{})",
                        operationName.equals("getConnection") ? "Connecting" : "Executing",
                        operationName, pipeline, attempt, MAX_RETRIES);
                return operation.get();
            } catch (Exception e) {
                SQLException sqlEx = unwrapSQLException(e);
                if (sqlEx == null) throw new SQLException("Non-SQL exception during operation", e);
                lastException = sqlEx;
                LOGGER.warn("Failed '{}' for pipeline '{}' on attempt {}: {}",
                        operationName, pipeline, attempt, sqlEx.getMessage());
                if (attempt < MAX_RETRIES) sleep();
            }
        }
        
        failedBatches.incrementAndGet();
        throw new SQLException(String.format("'%s' for pipeline '%s' failed after %d attempts",
                operationName, pipeline, MAX_RETRIES), lastException);
    }
    
    private static SQLException unwrapSQLException(Exception e) {
        if (e instanceof SQLException) return (SQLException) e;
        if (e instanceof RuntimeException && e.getCause() instanceof SQLException) return (SQLException) e.getCause();
        return null;
    }
    
    private static void sleep() throws SQLException {
        try {
            Thread.sleep(RETRY_INTERVAL_MS);
        } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
            throw new SQLException("Retry interrupted", ie);
        }
    }
    
    public static int getFailedBatchesCount() {
        return failedBatches.get();
    }
    
    public static void resetFailedBatchesCount() {
        failedBatches.set(0);
    }
} 