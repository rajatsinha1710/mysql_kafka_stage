package com.shiprocket.flink.util;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.FileWriter;
import java.io.IOException;
import java.io.PrintWriter;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Simple Database Connection Handler
 * Handles only database connection issues with basic retry logic
 */
public class SimpleDBConnectionHandler {
    private static final Logger LOGGER = LoggerFactory.getLogger(SimpleDBConnectionHandler.class);
    
    // Simple retry configuration
    private static final int MAX_RETRIES = com.shiprocket.flink.config.Config.getDBConnMaxRetries();
    private static final int RETRY_INTERVAL_MS = com.shiprocket.flink.config.Config.getDBConnRetryIntervalMs();       
    
    // Counter for failed batches
    private static final AtomicInteger failedBatches = new AtomicInteger(0);
    
    // Log file for failed connections
    private static final String FAILED_CONNECTIONS_LOG = "failed_db_connections.log";
    
    /**
     * Get database connection with simple retry logic
     * 
     * @param pipeline Pipeline name (ndr, shipments, etc.)
     * @param useFallback Whether to use fallback database
     * @return Database connection
     * @throws SQLException If connection fails after all retries
     */
    public static Connection getConnectionWithRetry(String pipeline, boolean useFallback) throws SQLException {
        SQLException lastException = null;
        
        for (int attempt = 1; attempt <= MAX_RETRIES; attempt++) {
            try {
                LOGGER.info("Attempting database connection for pipeline '{}' (attempt {}/{})", pipeline, attempt, MAX_RETRIES);
                
                Connection connection = com.shiprocket.flink.db.MultiDatabaseManager.getConnection(pipeline, useFallback);
                
                // Test if connection is valid
                if (connection.isValid(5)) {
                    LOGGER.info("Database connection successful for pipeline '{}' on attempt {}", pipeline, attempt);
                    return connection;
                } else {
                    connection.close();
                    throw new SQLException("Connection validation failed", "08000", 0);
                }
                
            } catch (SQLException e) {
                lastException = e;
                LOGGER.warn("Database connection failed for pipeline '{}' on attempt {}: {}", 
                           pipeline, attempt, e.getMessage());
                
                // Log failed connection
                logFailedConnection(pipeline, attempt, e.getMessage());
                
                if (attempt < MAX_RETRIES) {
                    LOGGER.info("Retrying connection in {}ms...", RETRY_INTERVAL_MS);
                    try {
                        Thread.sleep(RETRY_INTERVAL_MS);
                    } catch (InterruptedException ie) {
                        Thread.currentThread().interrupt();
                        throw new SQLException("Connection retry interrupted", ie);
                    }
                }
            }
        }
        
        // All retries failed
        failedBatches.incrementAndGet();
        LOGGER.error("Database connection failed for pipeline '{}' after {} attempts", pipeline, MAX_RETRIES);
        throw new SQLException("Database connection failed after " + MAX_RETRIES + " attempts", lastException);
    }
    
    /**
     * Execute database operation with simple retry logic
     * 
     * @param operation Database operation to execute
     * @param pipeline Pipeline name
     * @param operationName Name of the operation for logging
     * @param <T> Return type of the operation
     * @return Result of the database operation
     * @throws SQLException If operation fails after all retries
     */
    public static <T> T executeWithRetry(java.util.function.Supplier<T> operation, String pipeline, String operationName) throws SQLException {
        SQLException lastException = null;
        
        for (int attempt = 1; attempt <= MAX_RETRIES; attempt++) {
            try {
                LOGGER.info("Executing database operation '{}' for pipeline '{}' (attempt {}/{})", 
                           operationName, pipeline, attempt, MAX_RETRIES);
                
                T result = operation.get();
                LOGGER.info("Database operation '{}' for pipeline '{}' completed successfully", operationName, pipeline);
                return result;
                
            } catch (Exception e) {
                SQLException sqlException = null;
                
                if (e instanceof SQLException) {
                    sqlException = (SQLException) e;
                } else if (e instanceof RuntimeException && e.getCause() instanceof SQLException) {
                    sqlException = (SQLException) e.getCause();
                }
                
                if (sqlException != null) {
                    lastException = sqlException;
                    LOGGER.warn("Database operation '{}' for pipeline '{}' failed on attempt {}: {}", 
                               operationName, pipeline, attempt, sqlException.getMessage());
                    
                    // Log failed operation
                    logFailedOperation(pipeline, operationName, attempt, sqlException.getMessage());
                    
                    if (attempt < MAX_RETRIES) {
                        LOGGER.info("Retrying operation in {}ms...", RETRY_INTERVAL_MS);
                        try {
                            Thread.sleep(RETRY_INTERVAL_MS);
                        } catch (InterruptedException ie) {
                            Thread.currentThread().interrupt();
                            throw new SQLException("Operation retry interrupted", ie);
                        }
                    }
                } else {
                    // Non-SQL exceptions should not be retried
                    LOGGER.error("Non-SQL exception in database operation '{}' for pipeline '{}': {}", 
                               operationName, pipeline, e.getMessage());
                    throw new SQLException("Database operation failed with non-SQL exception", e);
                }
            }
        }
        
        // All retries failed
        failedBatches.incrementAndGet();
        LOGGER.error("Database operation '{}' for pipeline '{}' failed after {} attempts", 
                   operationName, pipeline, MAX_RETRIES);
        throw new SQLException("Database operation failed after " + MAX_RETRIES + " attempts", lastException);
    }
    
    /**
     * Log failed connection to file
     */
    private static void logFailedConnection(String pipeline, int attempt, String errorMessage) {
        try (PrintWriter writer = new PrintWriter(new FileWriter(FAILED_CONNECTIONS_LOG, true))) {
            String timestamp = LocalDateTime.now().format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss"));
            writer.println(String.format("[%s] CONNECTION_FAILED - Pipeline: %s, Attempt: %d, Error: %s", 
                                       timestamp, pipeline, attempt, errorMessage));
        } catch (IOException e) {
            LOGGER.error("Failed to write to connection log file: {}", e.getMessage());
        }
    }
    
    /**
     * Log failed operation to file
     */
    private static void logFailedOperation(String pipeline, String operationName, int attempt, String errorMessage) {
        try (PrintWriter writer = new PrintWriter(new FileWriter(FAILED_CONNECTIONS_LOG, true))) {
            String timestamp = LocalDateTime.now().format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss"));
            writer.println(String.format("[%s] OPERATION_FAILED - Pipeline: %s, Operation: %s, Attempt: %d, Error: %s", 
                                       timestamp, pipeline, operationName, attempt, errorMessage));
        } catch (IOException e) {
            LOGGER.error("Failed to write to connection log file: {}", e.getMessage());
        }
    }
    
    /**
     * Get count of failed batches
     */
    public static int getFailedBatchesCount() {
        return failedBatches.get();
    }
    
    /**
     * Reset failed batches counter
     */
    public static void resetFailedBatchesCount() {
        failedBatches.set(0);
    }
} 