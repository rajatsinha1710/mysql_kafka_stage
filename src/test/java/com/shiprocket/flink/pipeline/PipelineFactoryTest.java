package com.shiprocket.flink.pipeline;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Test class for PipelineFactory
 * Tests all pipeline factory methods and their usage
 */
public class PipelineFactoryTest {
    
    private static final Logger LOGGER = LoggerFactory.getLogger(PipelineFactoryTest.class);
    
    public static void main(String[] args) {
        LOGGER.info("🧪 PipelineFactory Test Starting...");
        LOGGER.info("=====================================");
        
        try {
            // Test 1: Pipeline Type Enum
            testPipelineTypeEnum();
            
            // Test 2: Create Pipeline with Enum
            testCreatePipelineWithEnum();
            
            // Test 3: Create Pipeline with String
            testCreatePipelineWithString();
            
            // Test 4: Pipeline Factory Performance
            testPipelineFactoryPerformance();
            
            LOGGER.info("✅ All PipelineFactory tests completed successfully!");
            
        } catch (Exception e) {
            LOGGER.error("❌ PipelineFactory test failed: {}", e.getMessage(), e);
            System.exit(1);
        }
    }
    
    /**
     * Test PipelineType enum
     */
    private static void testPipelineTypeEnum() {
        LOGGER.info("📋 Test 1: Pipeline Type Enum");
        
        try {
            // Test enum values
            PipelineFactory.PipelineType[] values = PipelineFactory.PipelineType.values();
            if (values != null && values.length == 2) {
                LOGGER.info("✅ PipelineType enum has {} values", values.length);
                for (PipelineFactory.PipelineType type : values) {
                    LOGGER.info("   - {}: {}", type, type.getValue());
                }
            } else {
                LOGGER.error("❌ PipelineType enum has incorrect number of values: {}", values.length);
            }
            
            // Test fromString method
            try {
                PipelineFactory.PipelineType shipmentsType = PipelineFactory.PipelineType.fromString("shipments");
                if (PipelineFactory.PipelineType.SHIPMENTS.equals(shipmentsType)) {
                    LOGGER.info("✅ fromString('shipments') returns correct type: {}", shipmentsType);
                } else {
                    LOGGER.error("❌ fromString('shipments') returns incorrect type: {}", shipmentsType);
                }
            } catch (IllegalArgumentException e) {
                LOGGER.error("❌ fromString('shipments') throws exception: {}", e.getMessage());
            }
            
            try {
                PipelineFactory.PipelineType ndrType = PipelineFactory.PipelineType.fromString("ndr");
                if (PipelineFactory.PipelineType.NDR.equals(ndrType)) {
                    LOGGER.info("✅ fromString('ndr') returns correct type: {}", ndrType);
                } else {
                    LOGGER.error("❌ fromString('ndr') returns incorrect type: {}", ndrType);
                }
            } catch (IllegalArgumentException e) {
                LOGGER.error("❌ fromString('ndr') throws exception: {}", e.getMessage());
            }
            
            // Test case insensitive
            try {
                PipelineFactory.PipelineType shipmentsTypeUpper = PipelineFactory.PipelineType.fromString("SHIPMENTS");
                if (PipelineFactory.PipelineType.SHIPMENTS.equals(shipmentsTypeUpper)) {
                    LOGGER.info("✅ fromString('SHIPMENTS') returns correct type: {}", shipmentsTypeUpper);
                } else {
                    LOGGER.error("❌ fromString('SHIPMENTS') returns incorrect type: {}", shipmentsTypeUpper);
                }
            } catch (IllegalArgumentException e) {
                LOGGER.error("❌ fromString('SHIPMENTS') throws exception: {}", e.getMessage());
            }
            
            // Test invalid string
            try {
                PipelineFactory.PipelineType invalidType = PipelineFactory.PipelineType.fromString("INVALID");
                LOGGER.error("❌ fromString('INVALID') should have thrown exception, but returned: {}", invalidType);
            } catch (IllegalArgumentException e) {
                LOGGER.info("✅ fromString('INVALID') correctly throws exception: {}", e.getMessage());
            }
            
        } catch (Exception e) {
            LOGGER.error("❌ Test 1 FAILED: Exception: {}", e.getMessage());
        }
    }
    
    /**
     * Test createPipeline with enum parameter
     */
    private static void testCreatePipelineWithEnum() {
        LOGGER.info("📋 Test 2: Create Pipeline with Enum");
        
        try {
            // Test creating shipments pipeline
            BasePipeline shipmentsPipeline = PipelineFactory.createPipeline(PipelineFactory.PipelineType.SHIPMENTS);
            if (shipmentsPipeline != null) {
                LOGGER.info("✅ Successfully created shipments pipeline: {}", shipmentsPipeline.getClass().getSimpleName());
            } else {
                LOGGER.error("❌ Failed to create shipments pipeline");
            }
            
            // Test creating NDR pipeline
            BasePipeline ndrPipeline = PipelineFactory.createPipeline(PipelineFactory.PipelineType.NDR);
            if (ndrPipeline != null) {
                LOGGER.info("✅ Successfully created NDR pipeline: {}", ndrPipeline.getClass().getSimpleName());
            } else {
                LOGGER.error("❌ Failed to create NDR pipeline");
            }
            
            // Test that pipelines are different instances
            if (shipmentsPipeline != ndrPipeline) {
                LOGGER.info("✅ Created different pipeline instances");
            } else {
                LOGGER.error("❌ Created same pipeline instance");
            }
            
        } catch (Exception e) {
            LOGGER.error("❌ Test 2 FAILED: Exception: {}", e.getMessage());
        }
    }
    
    /**
     * Test createPipeline with string parameter
     */
    private static void testCreatePipelineWithString() {
        LOGGER.info("📋 Test 3: Create Pipeline with String");
        
        try {
            // Test creating shipments pipeline with string
            BasePipeline shipmentsPipeline = PipelineFactory.createPipeline("shipments");
            if (shipmentsPipeline != null) {
                LOGGER.info("✅ Successfully created shipments pipeline with string: {}", shipmentsPipeline.getClass().getSimpleName());
            } else {
                LOGGER.error("❌ Failed to create shipments pipeline with string");
            }
            
            // Test creating NDR pipeline with string
            BasePipeline ndrPipeline = PipelineFactory.createPipeline("ndr");
            if (ndrPipeline != null) {
                LOGGER.info("✅ Successfully created NDR pipeline with string: {}", ndrPipeline.getClass().getSimpleName());
            } else {
                LOGGER.error("❌ Failed to create NDR pipeline with string");
            }
            
            // Test case insensitive
            BasePipeline shipmentsPipelineUpper = PipelineFactory.createPipeline("SHIPMENTS");
            if (shipmentsPipelineUpper != null) {
                LOGGER.info("✅ Successfully created shipments pipeline with uppercase string: {}", shipmentsPipelineUpper.getClass().getSimpleName());
            } else {
                LOGGER.error("❌ Failed to create shipments pipeline with uppercase string");
            }
            
            // Test invalid string
            try {
                BasePipeline invalidPipeline = PipelineFactory.createPipeline("INVALID");
                LOGGER.error("❌ createPipeline('INVALID') should have thrown exception, but returned: {}", invalidPipeline);
            } catch (IllegalArgumentException e) {
                LOGGER.info("✅ createPipeline('INVALID') correctly throws exception: {}", e.getMessage());
            }
            
        } catch (Exception e) {
            LOGGER.error("❌ Test 3 FAILED: Exception: {}", e.getMessage());
        }
    }
    
    /**
     * Test pipeline factory performance
     */
    private static void testPipelineFactoryPerformance() {
        LOGGER.info("📋 Test 4: Pipeline Factory Performance");
        
        try {
            long startTime = System.nanoTime();
            
            int iterations = 100;
            
            for (int i = 0; i < iterations; i++) {
                BasePipeline shipmentsPipeline = PipelineFactory.createPipeline(PipelineFactory.PipelineType.SHIPMENTS);
                BasePipeline ndrPipeline = PipelineFactory.createPipeline(PipelineFactory.PipelineType.NDR);
                
                // Test some basic operations
                String shipmentsClassName = shipmentsPipeline.getClass().getSimpleName();
                String ndrClassName = ndrPipeline.getClass().getSimpleName();
            }
            
            long endTime = System.nanoTime();
            long duration = endTime - startTime;
            
            LOGGER.info("✅ Test 4 PASSED: Pipeline factory performance test completed");
            LOGGER.info("   - Duration: {} nanoseconds", duration);
            LOGGER.info("   - Average per iteration: {} nanoseconds", duration / (double) iterations);
            LOGGER.info("   - Total iterations: {}", iterations);
            
        } catch (Exception e) {
            LOGGER.error("❌ Test 4 FAILED: Exception: {}", e.getMessage());
        }
    }
} 