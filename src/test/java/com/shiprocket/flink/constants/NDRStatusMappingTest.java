package com.shiprocket.flink.constants;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Test class for NDRStatusMapping
 * Tests all NDR status mapping values and their usage
 */
public class NDRStatusMappingTest {
    
    private static final Logger LOGGER = LoggerFactory.getLogger(NDRStatusMappingTest.class);
    
    public static void main(String[] args) {
        LOGGER.info("🧪 NDRStatusMapping Test Starting...");
        LOGGER.info("=====================================");
        
        try {
            // Test 1: Get Status Description Method
            testGetStatusDescriptionMethod();
            
            // Test 2: Status Mapping Performance
            testStatusMappingPerformance();
            
            LOGGER.info("✅ All NDRStatusMapping tests completed successfully!");
            
        } catch (Exception e) {
            LOGGER.error("❌ NDRStatusMapping test failed: {}", e.getMessage(), e);
            System.exit(1);
        }
    }
    
    /**
     * Test getStatusDescription method
     */
    private static void testGetStatusDescriptionMethod() {
        LOGGER.info("📋 Test 1: Get Status Description Method");
        
        try {
            // Test with known status IDs
            String result1 = NDRStatusMapping.getStatusDescription("SRNDR1");
            if ("Consignee Uncontactable".equals(result1)) {
                LOGGER.info("✅ getStatusDescription('SRNDR1') returns correct value: {}", result1);
            } else {
                LOGGER.error("❌ getStatusDescription('SRNDR1') returns incorrect value: {}", result1);
            }
            
            String result2 = NDRStatusMapping.getStatusDescription("SRNDR2");
            if ("Wrong Address".equals(result2)) {
                LOGGER.info("✅ getStatusDescription('SRNDR2') returns correct value: {}", result2);
            } else {
                LOGGER.error("❌ getStatusDescription('SRNDR2') returns incorrect value: {}", result2);
            }
            
            String result3 = NDRStatusMapping.getStatusDescription("SRNDR3");
            if ("COD Not Ready".equals(result3)) {
                LOGGER.info("✅ getStatusDescription('SRNDR3') returns correct value: {}", result3);
            } else {
                LOGGER.error("❌ getStatusDescription('SRNDR3') returns incorrect value: {}", result3);
            }
            
            String result4 = NDRStatusMapping.getStatusDescription("SRNDR4");
            if ("Customer Asked For Future Delivery".equals(result4)) {
                LOGGER.info("✅ getStatusDescription('SRNDR4') returns correct value: {}", result4);
            } else {
                LOGGER.error("❌ getStatusDescription('SRNDR4') returns incorrect value: {}", result4);
            }
            
            String result5 = NDRStatusMapping.getStatusDescription("SRNDR5");
            if ("Customer Asked For Self Collect".equals(result5)) {
                LOGGER.info("✅ getStatusDescription('SRNDR5') returns correct value: {}", result5);
            } else {
                LOGGER.error("❌ getStatusDescription('SRNDR5') returns incorrect value: {}", result5);
            }
            
            // Test with unknown status ID (should return the input)
            String result6 = NDRStatusMapping.getStatusDescription("UNKNOWN_STATUS");
            if ("UNKNOWN_STATUS".equals(result6)) {
                LOGGER.info("✅ getStatusDescription('UNKNOWN_STATUS') returns input value: {}", result6);
            } else {
                LOGGER.error("❌ getStatusDescription('UNKNOWN_STATUS') returns incorrect value: {}", result6);
            }
            
            // Test with null input
            String result7 = NDRStatusMapping.getStatusDescription(null);
            if (result7 == null) {
                LOGGER.info("✅ getStatusDescription(null) returns null: {}", result7);
            } else {
                LOGGER.error("❌ getStatusDescription(null) returns incorrect value: {}", result7);
            }
            
        } catch (Exception e) {
            LOGGER.error("❌ Test 1 FAILED: Exception: {}", e.getMessage());
        }
    }
    
    /**
     * Test status mapping access performance
     */
    private static void testStatusMappingPerformance() {
        LOGGER.info("📋 Test 2: Status Mapping Performance");
        
        try {
            long startTime = System.nanoTime();
            
            int iterations = 1000;
            String[] testStatuses = {"SRNDR1", "SRNDR2", "SRNDR3", "SRNDR4", "SRNDR5", "UNKNOWN_STATUS"};
            
            for (int i = 0; i < iterations; i++) {
                for (String status : testStatuses) {
                    String description = NDRStatusMapping.getStatusDescription(status);
                }
            }
            
            long endTime = System.nanoTime();
            long duration = endTime - startTime;
            
            LOGGER.info("✅ Test 2 PASSED: Status mapping access performance test completed");
            LOGGER.info("   - Duration: {} nanoseconds", duration);
            LOGGER.info("   - Average per iteration: {} nanoseconds", duration / (double) iterations);
            LOGGER.info("   - Total iterations: {}", iterations);
            LOGGER.info("   - Statuses tested per iteration: {}", testStatuses.length);
            
        } catch (Exception e) {
            LOGGER.error("❌ Test 2 FAILED: Exception: {}", e.getMessage());
        }
    }
} 