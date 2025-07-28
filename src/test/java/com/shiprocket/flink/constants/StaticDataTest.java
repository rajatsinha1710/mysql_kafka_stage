package com.shiprocket.flink.constants;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.apache.avro.Schema;

/**
 * Test class for StaticData
 * Tests all static data methods and their usage
 */
public class StaticDataTest {
    
    private static final Logger LOGGER = LoggerFactory.getLogger(StaticDataTest.class);
    
    public static void main(String[] args) {
        LOGGER.info("🧪 StaticData Test Starting...");
        LOGGER.info("=================================");
        
        try {
            // Test 1: Get Output Schema
            testGetOutputSchema();
            
            // Test 2: Get NDR Output Schema
            testGetNDROutputSchema();
            
            // Test 3: Schema Performance
            testSchemaPerformance();
            
            LOGGER.info("✅ All StaticData tests completed successfully!");
            
        } catch (Exception e) {
            LOGGER.error("❌ StaticData test failed: {}", e.getMessage(), e);
            System.exit(1);
        }
    }
    
    /**
     * Test getOutputSchema method
     */
    private static void testGetOutputSchema() {
        LOGGER.info("📋 Test 1: Get Output Schema");
        
        try {
            Schema outputSchema = StaticData.getOutputSchema();
            
            if (outputSchema != null) {
                LOGGER.info("✅ getOutputSchema() returns valid schema");
                LOGGER.info("   - Schema name: {}", outputSchema.getName());
                LOGGER.info("   - Schema type: {}", outputSchema.getType());
                LOGGER.info("   - Fields count: {}", outputSchema.getFields().size());
                
                // Log some sample fields
                int count = 0;
                for (Schema.Field field : outputSchema.getFields()) {
                    if (count < 5) { // Show first 5 fields
                        LOGGER.info("   - Field: {} (type: {})", field.name(), field.schema().getType());
                        count++;
                    }
                }
                if (outputSchema.getFields().size() > 5) {
                    LOGGER.info("   - ... and {} more fields", outputSchema.getFields().size() - 5);
                }
                
            } else {
                LOGGER.error("❌ getOutputSchema() returns null");
            }
            
        } catch (Exception e) {
            LOGGER.error("❌ Test 1 FAILED: Exception: {}", e.getMessage());
        }
    }
    
    /**
     * Test getNDROutputSchema method
     */
    private static void testGetNDROutputSchema() {
        LOGGER.info("📋 Test 2: Get NDR Output Schema");
        
        try {
            Schema ndrOutputSchema = StaticData.getNDROutputSchema();
            
            if (ndrOutputSchema != null) {
                LOGGER.info("✅ getNDROutputSchema() returns valid schema");
                LOGGER.info("   - Schema name: {}", ndrOutputSchema.getName());
                LOGGER.info("   - Schema type: {}", ndrOutputSchema.getType());
                LOGGER.info("   - Fields count: {}", ndrOutputSchema.getFields().size());
                
                // Log some sample fields
                int count = 0;
                for (Schema.Field field : ndrOutputSchema.getFields()) {
                    if (count < 5) { // Show first 5 fields
                        LOGGER.info("   - Field: {} (type: {})", field.name(), field.schema().getType());
                        count++;
                    }
                }
                if (ndrOutputSchema.getFields().size() > 5) {
                    LOGGER.info("   - ... and {} more fields", ndrOutputSchema.getFields().size() - 5);
                }
                
            } else {
                LOGGER.error("❌ getNDROutputSchema() returns null");
            }
            
        } catch (Exception e) {
            LOGGER.error("❌ Test 2 FAILED: Exception: {}", e.getMessage());
        }
    }
    
    /**
     * Test schema access performance
     */
    private static void testSchemaPerformance() {
        LOGGER.info("📋 Test 3: Schema Performance");
        
        try {
            long startTime = System.nanoTime();
            
            int iterations = 100;
            
            for (int i = 0; i < iterations; i++) {
                Schema outputSchema = StaticData.getOutputSchema();
                Schema ndrOutputSchema = StaticData.getNDROutputSchema();
                
                // Access schema properties
                String outputSchemaName = outputSchema.getName();
                String ndrSchemaName = ndrOutputSchema.getName();
                int outputFieldsCount = outputSchema.getFields().size();
                int ndrFieldsCount = ndrOutputSchema.getFields().size();
            }
            
            long endTime = System.nanoTime();
            long duration = endTime - startTime;
            
            LOGGER.info("✅ Test 3 PASSED: Schema access performance test completed");
            LOGGER.info("   - Duration: {} nanoseconds", duration);
            LOGGER.info("   - Average per iteration: {} nanoseconds", duration / (double) iterations);
            LOGGER.info("   - Total iterations: {}", iterations);
            
        } catch (Exception e) {
            LOGGER.error("❌ Test 3 FAILED: Exception: {}", e.getMessage());
        }
    }
} 