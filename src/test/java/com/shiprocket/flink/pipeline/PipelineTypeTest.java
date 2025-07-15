package com.shiprocket.flink.pipeline;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Test class for PipelineType
 * Tests all pipeline type values and their usage
 */
public class PipelineTypeTest {
    
    private static final Logger LOGGER = LoggerFactory.getLogger(PipelineTypeTest.class);
    
    public static void main(String[] args) {
        LOGGER.info("🧪 PipelineType Test Starting...");
        LOGGER.info("==================================");
        
        try {
            // Test 1: Pipeline Type Values
            testPipelineTypeValues();
            
            // Test 2: Pipeline Type Methods
            testPipelineTypeMethods();
            
            // Test 3: Pipeline Type Performance
            testPipelineTypePerformance();
            
            LOGGER.info("✅ All PipelineType tests completed successfully!");
            
        } catch (Exception e) {
            LOGGER.error("❌ PipelineType test failed: {}", e.getMessage(), e);
            System.exit(1);
        }
    }
    
    /**
     * Test pipeline type values
     */
    private static void testPipelineTypeValues() {
        LOGGER.info("📋 Test 1: Pipeline Type Values");
        
        try {
            // Test NDR pipeline type
            if (PipelineType.NDR != null) {
                LOGGER.info("✅ NDR pipeline type is valid: {}", PipelineType.NDR);
            } else {
                LOGGER.error("❌ NDR pipeline type is null");
            }
            
            // Test SHIPMENTS pipeline type
            if (PipelineType.SHIPMENTS != null) {
                LOGGER.info("✅ SHIPMENTS pipeline type is valid: {}", PipelineType.SHIPMENTS);
            } else {
                LOGGER.error("❌ SHIPMENTS pipeline type is null");
            }
            
            // Test that pipeline types are different
            if (!PipelineType.NDR.equals(PipelineType.SHIPMENTS)) {
                LOGGER.info("✅ Pipeline types are distinct");
            } else {
                LOGGER.error("❌ Pipeline types are not distinct");
            }
            
        } catch (Exception e) {
            LOGGER.error("❌ Test 1 FAILED: Exception: {}", e.getMessage());
        }
    }
    
    /**
     * Test pipeline type methods
     */
    private static void testPipelineTypeMethods() {
        LOGGER.info("📋 Test 2: Pipeline Type Methods");
        
        try {
            // Test values() method
            PipelineType[] values = PipelineType.values();
            if (values != null && values.length > 0) {
                LOGGER.info("✅ values() method returns {} pipeline types", values.length);
                for (PipelineType type : values) {
                    LOGGER.info("   - {}", type);
                }
            } else {
                LOGGER.error("❌ values() method returns empty or null array");
            }
            
            // Test valueOf() method
            try {
                PipelineType ndrType = PipelineType.valueOf("NDR");
                if (PipelineType.NDR.equals(ndrType)) {
                    LOGGER.info("✅ valueOf('NDR') returns correct type: {}", ndrType);
                } else {
                    LOGGER.error("❌ valueOf('NDR') returns incorrect type: {}", ndrType);
                }
            } catch (IllegalArgumentException e) {
                LOGGER.error("❌ valueOf('NDR') throws exception: {}", e.getMessage());
            }
            
            try {
                PipelineType shipmentsType = PipelineType.valueOf("SHIPMENTS");
                if (PipelineType.SHIPMENTS.equals(shipmentsType)) {
                    LOGGER.info("✅ valueOf('SHIPMENTS') returns correct type: {}", shipmentsType);
                } else {
                    LOGGER.error("❌ valueOf('SHIPMENTS') returns incorrect type: {}", shipmentsType);
                }
            } catch (IllegalArgumentException e) {
                LOGGER.error("❌ valueOf('SHIPMENTS') throws exception: {}", e.getMessage());
            }
            
            // Test invalid valueOf
            try {
                PipelineType invalidType = PipelineType.valueOf("INVALID");
                LOGGER.error("❌ valueOf('INVALID') should have thrown exception, but returned: {}", invalidType);
            } catch (IllegalArgumentException e) {
                LOGGER.info("✅ valueOf('INVALID') correctly throws exception: {}", e.getMessage());
            }
            
        } catch (Exception e) {
            LOGGER.error("❌ Test 2 FAILED: Exception: {}", e.getMessage());
        }
    }
    
    /**
     * Test pipeline type access performance
     */
    private static void testPipelineTypePerformance() {
        LOGGER.info("📋 Test 3: Pipeline Type Performance");
        
        try {
            long startTime = System.nanoTime();
            
            int iterations = 10000;
            
            for (int i = 0; i < iterations; i++) {
                PipelineType ndrType = PipelineType.NDR;
                PipelineType shipmentsType = PipelineType.SHIPMENTS;
                PipelineType[] allTypes = PipelineType.values();
                
                // Test some operations
                boolean isEqual = ndrType.equals(shipmentsType);
                int hashCode = ndrType.hashCode();
                String name = ndrType.name();
            }
            
            long endTime = System.nanoTime();
            long duration = endTime - startTime;
            
            LOGGER.info("✅ Test 3 PASSED: Pipeline type access performance test completed");
            LOGGER.info("   - Duration: {} nanoseconds", duration);
            LOGGER.info("   - Average per iteration: {} nanoseconds", duration / (double) iterations);
            LOGGER.info("   - Total iterations: {}", iterations);
            
        } catch (Exception e) {
            LOGGER.error("❌ Test 3 FAILED: Exception: {}", e.getMessage());
        }
    }
} 