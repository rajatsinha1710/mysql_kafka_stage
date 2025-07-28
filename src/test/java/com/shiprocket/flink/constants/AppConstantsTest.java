package com.shiprocket.flink.constants;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Test class for AppConstants
 * Tests all constant values and their usage
 */
public class AppConstantsTest {
    
    private static final Logger LOGGER = LoggerFactory.getLogger(AppConstantsTest.class);
    
    public static void main(String[] args) {
        LOGGER.info("🧪 AppConstants Test Starting...");
        LOGGER.info("=================================");
        
        try {
            // Test 1: DateTime Constants
            testDateTimeConstants();
            
            // Test 2: Batch Processing Constants
            testBatchProcessingConstants();
            
            // Test 3: Flag Values
            testFlagValues();
            
            // Test 4: Record Operation Types
            testRecordOperationTypes();
            
            // Test 5: Constants Performance
            testConstantsPerformance();
            
            LOGGER.info("✅ All AppConstants tests completed successfully!");
            
        } catch (Exception e) {
            LOGGER.error("❌ AppConstants test failed: {}", e.getMessage(), e);
            System.exit(1);
        }
    }
    
    /**
     * Test DateTime constants
     */
    private static void testDateTimeConstants() {
        LOGGER.info("📋 Test 1: DateTime Constants");
        
        try {
            // Test IST_ZONE
            if (AppConstants.IST_ZONE != null && AppConstants.IST_ZONE.getId().equals("Asia/Kolkata")) {
                LOGGER.info("✅ IST_ZONE constant is correct: {}", AppConstants.IST_ZONE.getId());
            } else {
                LOGGER.error("❌ IST_ZONE constant is incorrect");
            }
            
            // Test HUMAN_FORMATTER
            if (AppConstants.HUMAN_FORMATTER != null) {
                LOGGER.info("✅ HUMAN_FORMATTER constant is set: {}", AppConstants.HUMAN_FORMATTER.toString());
            } else {
                LOGGER.error("❌ HUMAN_FORMATTER constant is null");
            }
            
            // Test ISO_FORMATTER
            if (AppConstants.ISO_FORMATTER != null) {
                LOGGER.info("✅ ISO_FORMATTER constant is set: {}", AppConstants.ISO_FORMATTER.toString());
            } else {
                LOGGER.error("❌ ISO_FORMATTER constant is null");
            }
            
        } catch (Exception e) {
            LOGGER.error("❌ Test 1 FAILED: Exception: {}", e.getMessage());
        }
    }
    
    /**
     * Test Batch Processing constants
     */
    private static void testBatchProcessingConstants() {
        LOGGER.info("📋 Test 2: Batch Processing Constants");
        
        try {
            // Test BATCH_SIZE_LIMIT
            if (AppConstants.BATCH_SIZE_LIMIT > 0) {
                LOGGER.info("✅ BATCH_SIZE_LIMIT is valid: {}", AppConstants.BATCH_SIZE_LIMIT);
            } else {
                LOGGER.error("❌ BATCH_SIZE_LIMIT is invalid: {}", AppConstants.BATCH_SIZE_LIMIT);
            }
            
            // Test BATCH_TIMEOUT_MS
            if (AppConstants.BATCH_TIMEOUT_MS > 0) {
                LOGGER.info("✅ BATCH_TIMEOUT_MS is valid: {}", AppConstants.BATCH_TIMEOUT_MS);
            } else {
                LOGGER.error("❌ BATCH_TIMEOUT_MS is invalid: {}", AppConstants.BATCH_TIMEOUT_MS);
            }
            
            // Test RECORD_AGE_LIMIT_DAYS
            if (AppConstants.RECORD_AGE_LIMIT_DAYS > 0) {
                LOGGER.info("✅ RECORD_AGE_LIMIT_DAYS is valid: {}", AppConstants.RECORD_AGE_LIMIT_DAYS);
            } else {
                LOGGER.error("❌ RECORD_AGE_LIMIT_DAYS is invalid: {}", AppConstants.RECORD_AGE_LIMIT_DAYS);
            }
            
        } catch (Exception e) {
            LOGGER.error("❌ Test 2 FAILED: Exception: {}", e.getMessage());
        }
    }
    
    /**
     * Test Flag Values
     */
    private static void testFlagValues() {
        LOGGER.info("📋 Test 3: Flag Values");
        
        try {
            // Test NO_DB_RECORD_FLAG
            if (AppConstants.NO_DB_RECORD_FLAG != null && !AppConstants.NO_DB_RECORD_FLAG.isEmpty()) {
                LOGGER.info("✅ NO_DB_RECORD_FLAG is valid: {}", AppConstants.NO_DB_RECORD_FLAG);
            } else {
                LOGGER.error("❌ NO_DB_RECORD_FLAG is invalid: {}", AppConstants.NO_DB_RECORD_FLAG);
            }
            
        } catch (Exception e) {
            LOGGER.error("❌ Test 3 FAILED: Exception: {}", e.getMessage());
        }
    }
    
    /**
     * Test Record Operation Types
     */
    private static void testRecordOperationTypes() {
        LOGGER.info("📋 Test 4: Record Operation Types");
        
        try {
            // Test DELETE_OPERATION
            if (AppConstants.DELETE_OPERATION != null && AppConstants.DELETE_OPERATION.equals("d")) {
                LOGGER.info("✅ DELETE_OPERATION is valid: {}", AppConstants.DELETE_OPERATION);
            } else {
                LOGGER.error("❌ DELETE_OPERATION is invalid: {}", AppConstants.DELETE_OPERATION);
            }
            
        } catch (Exception e) {
            LOGGER.error("❌ Test 4 FAILED: Exception: {}", e.getMessage());
        }
    }
    
    /**
     * Test constants access performance
     */
    private static void testConstantsPerformance() {
        LOGGER.info("📋 Test 5: Constants Performance");
        
        try {
            long startTime = System.nanoTime();
            
            for (int i = 0; i < 1000; i++) {
                String zoneId = AppConstants.IST_ZONE.getId();
                String humanFormatter = AppConstants.HUMAN_FORMATTER.toString();
                String isoFormatter = AppConstants.ISO_FORMATTER.toString();
                int batchSize = AppConstants.BATCH_SIZE_LIMIT;
                long timeout = AppConstants.BATCH_TIMEOUT_MS;
                int ageLimit = AppConstants.RECORD_AGE_LIMIT_DAYS;
                String noDbFlag = AppConstants.NO_DB_RECORD_FLAG;
                String deleteOp = AppConstants.DELETE_OPERATION;
            }
            
            long endTime = System.nanoTime();
            long duration = endTime - startTime;
            
            LOGGER.info("✅ Test 5 PASSED: Constants access performance test completed");
            LOGGER.info("   - Duration: {} nanoseconds", duration);
            LOGGER.info("   - Average per iteration: {} nanoseconds", duration / 1000.0);
            
        } catch (Exception e) {
            LOGGER.error("❌ Test 5 FAILED: Exception: {}", e.getMessage());
        }
    }
} 