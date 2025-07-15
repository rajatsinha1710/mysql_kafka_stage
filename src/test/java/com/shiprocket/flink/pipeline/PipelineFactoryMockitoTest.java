package com.shiprocket.flink.pipeline;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.MockedStatic;
import org.mockito.junit.jupiter.MockitoExtension;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

/**
 * Comprehensive Mockito test example for PipelineFactory
 * Demonstrates advanced mocking techniques for your Flink/Kafka project
 */
@ExtendWith(MockitoExtension.class)
@DisplayName("PipelineFactory Mockito Tests")
public class PipelineFactoryMockitoTest {
    
    private static final Logger LOGGER = LoggerFactory.getLogger(PipelineFactoryMockitoTest.class);
    
    @Mock
    private BasePipeline mockShipmentsPipeline;
    
    @Mock
    private BasePipeline mockNDRPipeline;
    
    @BeforeEach
    void setUp() {
        LOGGER.info("Setting up PipelineFactory Mockito test environment");
    }
    
    @Test
    @DisplayName("Test pipeline creation with enum using Mockito")
    void testCreatePipelineWithEnum() {
        LOGGER.info("Testing pipeline creation with enum parameter");
        
        // Test creating shipments pipeline
        BasePipeline shipmentsPipeline = PipelineFactory.createPipeline(PipelineFactory.PipelineType.SHIPMENTS);
        
        assertNotNull(shipmentsPipeline, "Shipments pipeline should not be null");
        assertEquals("ShipmentsPipeline", shipmentsPipeline.getClass().getSimpleName(), 
                    "Should create ShipmentsPipeline instance");
        
        LOGGER.info("✅ Test PASSED: Successfully created shipments pipeline: {}", 
                   shipmentsPipeline.getClass().getSimpleName());
        
        // Test creating NDR pipeline
        BasePipeline ndrPipeline = PipelineFactory.createPipeline(PipelineFactory.PipelineType.NDR);
        
        assertNotNull(ndrPipeline, "NDR pipeline should not be null");
        assertEquals("NDRPipeline", ndrPipeline.getClass().getSimpleName(), 
                    "Should create NDRPipeline instance");
        
        LOGGER.info("✅ Test PASSED: Successfully created NDR pipeline: {}", 
                   ndrPipeline.getClass().getSimpleName());
        
        // Test that pipelines are different instances
        assertNotSame(shipmentsPipeline, ndrPipeline, "Should create different pipeline instances");
    }
    
    @Test
    @DisplayName("Test pipeline creation with string using Mockito")
    void testCreatePipelineWithString() {
        LOGGER.info("Testing pipeline creation with string parameter");
        
        // Test creating shipments pipeline with string
        BasePipeline shipmentsPipeline = PipelineFactory.createPipeline("shipments");
        
        assertNotNull(shipmentsPipeline, "Shipments pipeline should not be null");
        assertEquals("ShipmentsPipeline", shipmentsPipeline.getClass().getSimpleName(), 
                    "Should create ShipmentsPipeline instance from string");
        
        LOGGER.info("✅ Test PASSED: Successfully created shipments pipeline with string: {}", 
                   shipmentsPipeline.getClass().getSimpleName());
        
        // Test creating NDR pipeline with string
        BasePipeline ndrPipeline = PipelineFactory.createPipeline("ndr");
        
        assertNotNull(ndrPipeline, "NDR pipeline should not be null");
        assertEquals("NDRPipeline", ndrPipeline.getClass().getSimpleName(), 
                    "Should create NDRPipeline instance from string");
        
        LOGGER.info("✅ Test PASSED: Successfully created NDR pipeline with string: {}", 
                   ndrPipeline.getClass().getSimpleName());
    }
    
    @Test
    @DisplayName("Test case insensitive pipeline creation")
    void testCaseInsensitivePipelineCreation() {
        LOGGER.info("Testing case insensitive pipeline creation");
        
        // Test uppercase
        BasePipeline shipmentsPipelineUpper = PipelineFactory.createPipeline("SHIPMENTS");
        
        assertNotNull(shipmentsPipelineUpper, "Shipments pipeline should not be null");
        assertEquals("ShipmentsPipeline", shipmentsPipelineUpper.getClass().getSimpleName(), 
                    "Should create ShipmentsPipeline instance from uppercase string");
        
        LOGGER.info("✅ Test PASSED: Successfully created shipments pipeline with uppercase: {}", 
                   shipmentsPipelineUpper.getClass().getSimpleName());
        
        // Test mixed case
        BasePipeline ndrPipelineMixed = PipelineFactory.createPipeline("NdR");
        
        assertNotNull(ndrPipelineMixed, "NDR pipeline should not be null");
        assertEquals("NDRPipeline", ndrPipelineMixed.getClass().getSimpleName(), 
                    "Should create NDRPipeline instance from mixed case string");
        
        LOGGER.info("✅ Test PASSED: Successfully created NDR pipeline with mixed case: {}", 
                   ndrPipelineMixed.getClass().getSimpleName());
    }
    
    @Test
    @DisplayName("Test invalid pipeline type throws exception")
    void testInvalidPipelineTypeThrowsException() {
        LOGGER.info("Testing invalid pipeline type throws exception");
        
        // Test invalid string
        IllegalArgumentException exception = assertThrows(IllegalArgumentException.class, () -> {
            PipelineFactory.createPipeline("INVALID");
        }, "Should throw IllegalArgumentException for invalid pipeline type");
        
        assertTrue(exception.getMessage().contains("Unknown pipeline type"), 
                  "Exception message should indicate unknown pipeline type");
        
        LOGGER.info("✅ Test PASSED: Correctly throws exception for invalid pipeline type: {}", 
                   exception.getMessage());
    }
    
    @Test
    @DisplayName("Test PipelineType enum values")
    void testPipelineTypeEnumValues() {
        LOGGER.info("Testing PipelineType enum values");
        
        PipelineFactory.PipelineType[] values = PipelineFactory.PipelineType.values();
        
        assertEquals(2, values.length, "Should have exactly 2 pipeline types");
        
        // Test SHIPMENTS enum
        PipelineFactory.PipelineType shipmentsType = PipelineFactory.PipelineType.SHIPMENTS;
        assertEquals("shipments", shipmentsType.getValue(), "SHIPMENTS should have value 'shipments'");
        
        // Test NDR enum
        PipelineFactory.PipelineType ndrType = PipelineFactory.PipelineType.NDR;
        assertEquals("ndr", ndrType.getValue(), "NDR should have value 'ndr'");
        
        LOGGER.info("✅ Test PASSED: PipelineType enum values are correct");
        LOGGER.info("   - SHIPMENTS: {}", shipmentsType.getValue());
        LOGGER.info("   - NDR: {}", ndrType.getValue());
    }
    
    @Test
    @DisplayName("Test PipelineType fromString method")
    void testPipelineTypeFromString() {
        LOGGER.info("Testing PipelineType fromString method");
        
        // Test valid strings
        PipelineFactory.PipelineType shipmentsType = PipelineFactory.PipelineType.fromString("shipments");
        assertEquals(PipelineFactory.PipelineType.SHIPMENTS, shipmentsType, 
                    "Should return SHIPMENTS for 'shipments'");
        
        PipelineFactory.PipelineType ndrType = PipelineFactory.PipelineType.fromString("ndr");
        assertEquals(PipelineFactory.PipelineType.NDR, ndrType, 
                    "Should return NDR for 'ndr'");
        
        // Test case insensitive
        PipelineFactory.PipelineType shipmentsTypeUpper = PipelineFactory.PipelineType.fromString("SHIPMENTS");
        assertEquals(PipelineFactory.PipelineType.SHIPMENTS, shipmentsTypeUpper, 
                    "Should return SHIPMENTS for 'SHIPMENTS'");
        
        LOGGER.info("✅ Test PASSED: PipelineType fromString method working correctly");
    }
    
    @Test
    @DisplayName("Test PipelineType fromString with invalid input")
    void testPipelineTypeFromStringInvalid() {
        LOGGER.info("Testing PipelineType fromString with invalid input");
        
        // Test invalid string
        IllegalArgumentException exception = assertThrows(IllegalArgumentException.class, () -> {
            PipelineFactory.PipelineType.fromString("INVALID");
        }, "Should throw IllegalArgumentException for invalid string");
        
        assertTrue(exception.getMessage().contains("Unknown pipeline type"), 
                  "Exception message should indicate unknown pipeline type");
        
        LOGGER.info("✅ Test PASSED: Correctly throws exception for invalid string: {}", 
                   exception.getMessage());
    }
    
    @Test
    @DisplayName("Test pipeline factory performance with Mockito")
    void testPipelineFactoryPerformance() {
        LOGGER.info("Testing pipeline factory performance");
        
        long startTime = System.nanoTime();
        
        int iterations = 100;
        
        for (int i = 0; i < iterations; i++) {
            BasePipeline shipmentsPipeline = PipelineFactory.createPipeline(PipelineFactory.PipelineType.SHIPMENTS);
            BasePipeline ndrPipeline = PipelineFactory.createPipeline(PipelineFactory.PipelineType.NDR);
            
            // Test some basic operations
            String shipmentsClassName = shipmentsPipeline.getClass().getSimpleName();
            String ndrClassName = ndrPipeline.getClass().getSimpleName();
            
            assertEquals("ShipmentsPipeline", shipmentsClassName, "Should have correct class name");
            assertEquals("NDRPipeline", ndrClassName, "Should have correct class name");
        }
        
        long endTime = System.nanoTime();
        long duration = endTime - startTime;
        
        LOGGER.info("✅ Test PASSED: Pipeline factory performance test completed");
        LOGGER.info("   - Duration: {} nanoseconds", duration);
        LOGGER.info("   - Average per iteration: {} nanoseconds", duration / (double) iterations);
        LOGGER.info("   - Total iterations: {}", iterations);
        
        assertTrue(duration < 10000000, "Performance test should complete within 10ms");
    }
} 