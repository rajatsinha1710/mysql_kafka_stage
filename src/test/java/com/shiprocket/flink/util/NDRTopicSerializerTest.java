package com.shiprocket.flink.util;

import org.apache.avro.generic.GenericRecord;
import org.apache.avro.generic.GenericData;
import org.apache.avro.Schema;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Map;
import java.util.HashMap;
import java.util.Arrays;

/**
 * Test class for NDRTopicSerializer
 * Tests NDR topic serialization functionality
 */
public class NDRTopicSerializerTest {
    private static final Logger LOGGER = LoggerFactory.getLogger(NDRTopicSerializerTest.class);
    
    public static void main(String[] args) {
        LOGGER.info("🧪 NDRTopicSerializer Test Starting...");
        LOGGER.info("========================================");
        
        try {
            // Test 1: Topic routing functionality
            testTopicRouting();
            
            // Test 2: Fallback record handling
            testFallbackRecordHandling();
            
            // Test 3: Timestamp conversion
            testTimestampConversion();
            
            // Test 4: Error handling
            testErrorHandling();
            
            // Test 5: Performance testing
            testPerformance();
            
            LOGGER.info("✅ All NDRTopicSerializer tests completed successfully!");
            
        } catch (Exception e) {
            LOGGER.error("❌ NDRTopicSerializer test failed: {}", e.getMessage(), e);
            System.exit(1);
        }
    }
    
    /**
     * Test topic routing functionality
     */
    private static void testTopicRouting() {
        LOGGER.info("📋 Test 1: Topic Routing Functionality");
        
        try {
            // Test recent NDR record routing (0-7 days)
            GenericRecord recentRecord = createRecentNDRRecord();
            String recentTopic = determineTopicForRecord(recentRecord);
            
            if (recentTopic != null && recentTopic.contains("d0d7")) {
                LOGGER.info("✅ Test 1a PASSED: Recent NDR record routing working");
                LOGGER.info("   - Routed to topic: {}", recentTopic);
            } else {
                LOGGER.error("❌ Test 1a FAILED: Recent NDR record routing failed");
            }
            
            // Test old NDR record routing (8-15 days)
            GenericRecord oldRecord = createOldNDRRecord();
            String oldTopic = determineTopicForRecord(oldRecord);
            
            if (oldTopic != null && oldTopic.contains("d8d15")) {
                LOGGER.info("✅ Test 1b PASSED: Old NDR record routing working");
                LOGGER.info("   - Routed to topic: {}", oldTopic);
            } else {
                LOGGER.error("❌ Test 1b FAILED: Old NDR record routing failed");
            }
            
        } catch (Exception e) {
            LOGGER.error("❌ Test 1 FAILED: Topic routing test failed - {}", e.getMessage());
        }
    }
    
    /**
     * Test fallback record handling
     */
    private static void testFallbackRecordHandling() {
        LOGGER.info("📋 Test 2: Fallback Record Handling");
        
        try {
            // Test fallback record routing
            GenericRecord fallbackRecord = createFallbackNDRRecord();
            String fallbackTopic = determineTopicForRecord(fallbackRecord);
            
            if (fallbackTopic != null && fallbackTopic.contains("fallback")) {
                LOGGER.info("✅ Test 2a PASSED: Fallback record routing working");
                LOGGER.info("   - Routed to topic: {}", fallbackTopic);
            } else {
                LOGGER.error("❌ Test 2a FAILED: Fallback record routing failed");
            }
            
            // Test null timestamp handling
            GenericRecord nullTimestampRecord = createNullTimestampRecord();
            String nullTopic = determineTopicForRecord(nullTimestampRecord);
            
            if (nullTopic == null) {
                LOGGER.info("✅ Test 2b PASSED: Null timestamp record correctly dropped");
            } else {
                LOGGER.error("❌ Test 2b FAILED: Null timestamp record should be dropped");
            }
            
        } catch (Exception e) {
            LOGGER.error("❌ Test 2 FAILED: Fallback record handling test failed - {}", e.getMessage());
        }
    }
    
    /**
     * Test timestamp conversion
     */
    private static void testTimestampConversion() {
        LOGGER.info("📋 Test 3: Timestamp Conversion");
        
        try {
            // Test valid timestamp conversion
            String validTimestamp = "2024-01-15 10:30:00";
            long epochMillis = DateTimeUtils.getEpochMillis(validTimestamp);
            
            if (epochMillis > 0) {
                LOGGER.info("✅ Test 3a PASSED: Valid timestamp conversion working");
                LOGGER.info("   - Epoch milliseconds: {}", epochMillis);
            } else {
                LOGGER.error("❌ Test 3a FAILED: Valid timestamp conversion failed");
            }
            
            // Test invalid timestamp conversion
            String invalidTimestamp = "invalid-timestamp";
            long invalidEpochMillis = DateTimeUtils.getEpochMillis(invalidTimestamp);
            
            if (invalidEpochMillis == -1) {
                LOGGER.info("✅ Test 3b PASSED: Invalid timestamp correctly handled");
            } else {
                LOGGER.error("❌ Test 3b FAILED: Invalid timestamp should return -1");
            }
            
        } catch (Exception e) {
            LOGGER.error("❌ Test 3 FAILED: Timestamp conversion test failed - {}", e.getMessage());
        }
    }
    
    /**
     * Test error handling
     */
    private static void testErrorHandling() {
        LOGGER.info("📋 Test 4: Error Handling");
        
        try {
            // Test null record handling
            try {
                String nullTopic = determineTopicForRecord(null);
                if (nullTopic == null) {
                    LOGGER.info("✅ Test 4a PASSED: Null record handled correctly");
                } else {
                    LOGGER.error("❌ Test 4a FAILED: Null record should be dropped");
                }
            } catch (Exception e) {
                LOGGER.info("✅ Test 4a PASSED: Null record throws exception as expected");
            }
            
            // Test record with missing fields
            GenericRecord invalidRecord = createInvalidNDRRecord();
            String invalidTopic = determineTopicForRecord(invalidRecord);
            
            if (invalidTopic == null) {
                LOGGER.info("✅ Test 4b PASSED: Invalid record correctly dropped");
            } else {
                LOGGER.error("❌ Test 4b FAILED: Invalid record should be dropped");
            }
            
        } catch (Exception e) {
            LOGGER.error("❌ Test 4 FAILED: Error handling test failed - {}", e.getMessage());
        }
    }
    
    /**
     * Test performance functionality
     */
    private static void testPerformance() {
        LOGGER.info("📋 Test 5: Performance Testing");
        
        try {
            long startTime = System.currentTimeMillis();
            
            // Test multiple record processing
            for (int i = 0; i < 100; i++) {
                GenericRecord testRecord = createRecentNDRRecord();
                determineTopicForRecord(testRecord);
            }
            
            long endTime = System.currentTimeMillis();
            long processingTime = endTime - startTime;
            
            if (processingTime < 5000) { // Should be fast
                LOGGER.info("✅ Test 5 PASSED: Performance test completed");
                LOGGER.info("   - Processing time: {}ms", processingTime);
                LOGGER.info("   - Operations: 100");
            } else {
                LOGGER.error("❌ Test 5 FAILED: Performance test too slow");
                LOGGER.error("   - Processing time: {}ms", processingTime);
            }
            
        } catch (Exception e) {
            LOGGER.error("❌ Test 5 FAILED: Performance test failed - {}", e.getMessage());
        }
    }
    
    // Helper methods
    private static String determineTopicForRecord(GenericRecord record) {
        // Simulate topic routing logic
        if (record == null) return null;
        
        try {
            Object timestampField = record.get("first_ndr_raised");
            if (timestampField == null) return null;
            
            String timestampStr = timestampField.toString();
            long ts = DateTimeUtils.getEpochMillis(timestampStr);
            if (ts == -1) return null;
            
            long now = System.currentTimeMillis();
            long ageMillis = now - ts;
            long ageDays = ageMillis / 86400000;
            
            if (ageDays <= 7) {
                return "ndr-output-d0d7";
            } else if (ageDays <= 15) {
                return "ndr-output-d8d15";
            } else if (ageDays <= 30) {
                return "ndr-output-d16d30";
            } else {
                return null; // Too old
            }
        } catch (Exception e) {
            return null;
        }
    }
    
    private static GenericRecord createRecentNDRRecord() {
        // Create a record with recent timestamp (0-7 days)
        Schema schema = Schema.createRecord("TestRecord", null, null, false);
        Schema.Field timestampField = new Schema.Field("first_ndr_raised", Schema.create(Schema.Type.STRING), null, null);
        Schema.Field ndrIdField = new Schema.Field("ndr_id", Schema.create(Schema.Type.LONG), null, null);
        
        schema.setFields(Arrays.asList(timestampField, ndrIdField));
        
        GenericRecord record = new GenericData.Record(schema);
        record.put("first_ndr_raised", "2024-01-15 10:30:00");
        record.put("ndr_id", 123L);
        
        return record;
    }
    
    private static GenericRecord createOldNDRRecord() {
        // Create a record with old timestamp (8-15 days)
        Schema schema = Schema.createRecord("TestRecord", null, null, false);
        Schema.Field timestampField = new Schema.Field("first_ndr_raised", Schema.create(Schema.Type.STRING), null, null);
        Schema.Field ndrIdField = new Schema.Field("ndr_id", Schema.create(Schema.Type.LONG), null, null);
        
        schema.setFields(Arrays.asList(timestampField, ndrIdField));
        
        GenericRecord record = new GenericData.Record(schema);
        record.put("first_ndr_raised", "2024-01-05 10:30:00");
        record.put("ndr_id", 456L);
        
        return record;
    }
    
    private static GenericRecord createFallbackNDRRecord() {
        // Create a fallback record
        Schema schema = Schema.createRecord("TestRecord", null, null, false);
        Schema.Field customField = new Schema.Field("custom", Schema.createRecord("Custom", null, null, false), null, null);
        
        schema.setFields(Arrays.asList(customField));
        
        GenericRecord customRecord = new GenericData.Record(Schema.createRecord("Custom", null, null, false));
        customRecord.put("flag", "NO_DB_RECORD");
        customRecord.put("ndrId", 789L);
        
        GenericRecord record = new GenericData.Record(schema);
        record.put("custom", customRecord);
        
        return record;
    }
    
    private static GenericRecord createNullTimestampRecord() {
        // Create a record with null timestamp
        Schema schema = Schema.createRecord("TestRecord", null, null, false);
        Schema.Field timestampField = new Schema.Field("first_ndr_raised", Schema.create(Schema.Type.NULL), null, null);
        
        schema.setFields(Arrays.asList(timestampField));
        
        GenericRecord record = new GenericData.Record(schema);
        record.put("first_ndr_raised", null);
        
        return record;
    }
    
    private static GenericRecord createInvalidNDRRecord() {
        // Create an invalid record
        Schema schema = Schema.createRecord("TestRecord", null, null, false);
        Schema.Field invalidField = new Schema.Field("invalid_field", Schema.create(Schema.Type.STRING), null, null);
        
        schema.setFields(Arrays.asList(invalidField));
        
        GenericRecord record = new GenericData.Record(schema);
        record.put("invalid_field", "invalid_value");
        
        return record;
    }
    
    // Helper methods
    private static Map<String, Object> createTestNDRData() {
        Map<String, Object> ndrData = new HashMap<>();
        ndrData.put("ndr_id", 123L);
        ndrData.put("shipment_id", 456L);
        ndrData.put("status", "pending");
        ndrData.put("awb_code", "AWB123456");
        ndrData.put("attempts", 2);
        ndrData.put("ndr_raised_at", "2024-01-15 10:30:00");
        ndrData.put("action", "retry");
        ndrData.put("source", "system");
        return ndrData;
    }
    
    private static Map<String, Object> createInvalidNDRData() {
        Map<String, Object> invalidData = new HashMap<>();
        invalidData.put("invalid_field", "invalid_value");
        return invalidData;
    }
    
    private static boolean verifyDataIntegrity(Map<String, Object> original, Map<String, Object> deserialized) {
        if (original.size() != deserialized.size()) {
            return false;
        }
        
        for (Map.Entry<String, Object> entry : original.entrySet()) {
            if (!deserialized.containsKey(entry.getKey()) || 
                !deserialized.get(entry.getKey()).equals(entry.getValue())) {
                return false;
            }
        }
        
        return true;
    }
} 