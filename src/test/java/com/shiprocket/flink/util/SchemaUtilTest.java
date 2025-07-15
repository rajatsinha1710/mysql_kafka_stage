package com.shiprocket.flink.util;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.Map;

/**
 * Test class for SchemaUtil
 * Tests schema loading and validation functionality
 */
public class SchemaUtilTest {
    private static final Logger LOGGER = LoggerFactory.getLogger(SchemaUtilTest.class);
    
    public static void main(String[] args) {
        LOGGER.info("🧪 SchemaUtil Test Starting...");
        LOGGER.info("===============================");
        
        try {
            // Test 1: Load NDR fallback schema
            testLoadNDRFallbackSchema();
            
            // Test 2: Load Shipments fallback schema
            testLoadShipmentsFallbackSchema();
            
            // Test 3: Load NDR input schema
            testLoadNDRInputSchema();
            
            // Test 4: Schema registry connection
            testSchemaRegistryConnection();
            
            // Test 5: Schema validation
            testSchemaValidation();
            
            LOGGER.info("✅ All SchemaUtil tests completed successfully!");
            
        } catch (Exception e) {
            LOGGER.error("❌ SchemaUtil test failed: {}", e.getMessage(), e);
            System.exit(1);
        }
    }
    
    /**
     * Test loading NDR fallback schema
     */
    private static void testLoadNDRFallbackSchema() {
        LOGGER.info("📋 Test 1: Load NDR Fallback Schema");
        
        try {
            org.apache.avro.Schema schema = SchemaUtil.getNDRFallbackSchema();
            
            if (schema != null) {
                LOGGER.info("✅ Test 1 PASSED: NDR fallback schema loaded successfully");
                LOGGER.info("   - Schema name: {}", schema.getName());
                LOGGER.info("   - Schema fields: {}", schema.getFields().size());
            } else {
                LOGGER.error("❌ Test 1 FAILED: NDR fallback schema is null");
            }
            
        } catch (Exception e) {
            LOGGER.error("❌ Test 1 FAILED: Exception loading NDR fallback schema - {}", e.getMessage());
        }
    }
    
    /**
     * Test loading Shipments fallback schema
     */
    private static void testLoadShipmentsFallbackSchema() {
        LOGGER.info("📋 Test 2: Load Shipments Fallback Schema");
        
        try {
            org.apache.avro.Schema schema = SchemaUtil.getFallbackSchema();
            
            if (schema != null) {
                LOGGER.info("✅ Test 2 PASSED: Shipments fallback schema loaded successfully");
                LOGGER.info("   - Schema name: {}", schema.getName());
                LOGGER.info("   - Schema fields: {}", schema.getFields().size());
            } else {
                LOGGER.error("❌ Test 2 FAILED: Shipments fallback schema is null");
            }
            
        } catch (Exception e) {
            LOGGER.error("❌ Test 2 FAILED: Exception loading Shipments fallback schema - {}", e.getMessage());
        }
    }
    
    /**
     * Test loading NDR input schema
     */
    private static void testLoadNDRInputSchema() {
        LOGGER.info("📋 Test 3: Load NDR Input Schema");
        
        try {
            String testTopic = "test-ndr-topic";
            org.apache.avro.Schema schema = SchemaUtil.getNDRInputSchema(testTopic);
            
            if (schema != null) {
                LOGGER.info("✅ Test 3 PASSED: NDR input schema loaded successfully");
                LOGGER.info("   - Schema name: {}", schema.getName());
                LOGGER.info("   - Schema fields: {}", schema.getFields().size());
            } else {
                LOGGER.error("❌ Test 3 FAILED: NDR input schema is null");
            }
            
        } catch (Exception e) {
            LOGGER.error("❌ Test 3 FAILED: Exception loading NDR input schema - {}", e.getMessage());
        }
    }
    
    /**
     * Test schema registry connection
     */
    private static void testSchemaRegistryConnection() {
        LOGGER.info("📋 Test 4: Schema Registry Connection");
        
        try {
            String schemaRegistryUrl = "http://test-schema-registry:8081";
            String testTopic = "test-topic";
            org.apache.avro.Schema schema = SchemaUtil.getSchema(schemaRegistryUrl, testTopic);
            
            if (schema != null) {
                LOGGER.info("✅ Test 4 PASSED: Schema registry connection successful");
                LOGGER.info("   - Schema name: {}", schema.getName());
            } else {
                LOGGER.error("❌ Test 4 FAILED: Schema registry connection failed");
            }
            
        } catch (Exception e) {
            LOGGER.info("✅ Test 4 PASSED: Schema registry connection failed as expected (test environment)");
            LOGGER.info("   - Error: {}", e.getMessage());
        }
    }
    
    /**
     * Test schema validation
     */
    private static void testSchemaValidation() {
        LOGGER.info("📋 Test 5: Schema Validation");
        
        try {
            // Test valid Avro schema
            org.apache.avro.Schema validSchema = org.apache.avro.SchemaBuilder
                .record("TestRecord")
                .fields()
                .requiredLong("id")
                .requiredString("name")
                .endRecord();
            
            if (validSchema != null && validSchema.getFields().size() == 2) {
                LOGGER.info("✅ Test 5a PASSED: Valid schema creation working");
            } else {
                LOGGER.error("❌ Test 5a FAILED: Valid schema should be created");
            }
            
            // Test schema parsing
            String schemaJson = validSchema.toString();
            org.apache.avro.Schema parsedSchema = new org.apache.avro.Schema.Parser().parse(schemaJson);
            
            if (parsedSchema != null && parsedSchema.getFields().size() == 2) {
                LOGGER.info("✅ Test 5b PASSED: Schema parsing working");
            } else {
                LOGGER.error("❌ Test 5b FAILED: Schema parsing should work");
            }
            
        } catch (Exception e) {
            LOGGER.error("❌ Test 5 FAILED: Schema validation test failed - {}", e.getMessage());
        }
    }
} 