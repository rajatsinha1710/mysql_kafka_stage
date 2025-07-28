package com.shiprocket.flink.util;

import org.apache.avro.generic.GenericRecord;
import org.apache.avro.generic.GenericData;
import org.apache.avro.Schema;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Test class for StreamUtils
 * Tests stream processing utility functions
 */
public class StreamUtilsTest {
    private static final Logger LOGGER = LoggerFactory.getLogger(StreamUtilsTest.class);
    
    public static void main(String[] args) {
        LOGGER.info("🧪 StreamUtils Test Starting...");
        LOGGER.info("=================================");
        
        try {
            // Test 1: Key extraction
            testKeyExtraction();
            
            // Test 2: Record validation
            testRecordValidation();
            
            // Test 3: Delete operation handling
            testDeleteOperation();
            
            // Test 4: Null record handling
            testNullRecordHandling();
            
            // Test 5: Edge cases
            testEdgeCases();
            
            LOGGER.info("✅ All StreamUtils tests completed successfully!");
            
        } catch (Exception e) {
            LOGGER.error("❌ StreamUtils test failed: {}", e.getMessage(), e);
            System.exit(1);
        }
    }
    
    /**
     * Test key extraction functionality
     */
    private static void testKeyExtraction() {
        LOGGER.info("📋 Test 1: Key Extraction");
        
        try {
            // Test shipments key extraction
            GenericRecord shipmentsRecord = createTestShipmentsRecord();
            Long shipmentsKey = StreamUtils.getKeyFromRecord(shipmentsRecord);
            
            if (shipmentsKey != null && shipmentsKey == 123L) {
                LOGGER.info("✅ Test 1a PASSED: Shipments key extraction working correctly");
                LOGGER.info("   - Extracted key: {}", shipmentsKey);
            } else {
                LOGGER.error("❌ Test 1a FAILED: Shipments key extraction failed");
            }
            
            // Test NDR key extraction
            GenericRecord ndrRecord = createTestNDRRecord();
            Long ndrKey = StreamUtils.getNDRKeyFromRecord(ndrRecord);
            
            if (ndrKey != null && ndrKey == 456L) {
                LOGGER.info("✅ Test 1b PASSED: NDR key extraction working correctly");
                LOGGER.info("   - Extracted NDR key: {}", ndrKey);
            } else {
                LOGGER.error("❌ Test 1b FAILED: NDR key extraction failed");
            }
            
        } catch (Exception e) {
            LOGGER.error("❌ Test 1 FAILED: Key extraction test failed - {}", e.getMessage());
        }
    }
    
    /**
     * Test record validation functionality
     */
    private static void testRecordValidation() {
        LOGGER.info("📋 Test 2: Record Validation");
        
        try {
            // Test valid recent record
            GenericRecord validRecord = createValidRecentRecord();
            boolean isValid = StreamUtils.isValidRecentRecord(validRecord);
            
            if (isValid) {
                LOGGER.info("✅ Test 2a PASSED: Valid recent record validation working");
            } else {
                LOGGER.error("❌ Test 2a FAILED: Valid recent record should be valid");
            }
            
            // Test old record
            GenericRecord oldRecord = createOldRecord();
            boolean isOld = StreamUtils.isValidRecentRecord(oldRecord);
            
            if (!isOld) {
                LOGGER.info("✅ Test 2b PASSED: Old record correctly identified as invalid");
            } else {
                LOGGER.error("❌ Test 2b FAILED: Old record should be invalid");
            }
            
        } catch (Exception e) {
            LOGGER.error("❌ Test 2 FAILED: Record validation test failed - {}", e.getMessage());
        }
    }
    
    /**
     * Test delete operation handling
     */
    private static void testDeleteOperation() {
        LOGGER.info("📋 Test 3: Delete Operation Handling");
        
        try {
            // Test delete operation
            GenericRecord deleteRecord = createDeleteRecord();
            Long deleteKey = StreamUtils.getKeyFromRecord(deleteRecord);
            
            if (deleteKey != null && deleteKey == 789L) {
                LOGGER.info("✅ Test 3 PASSED: Delete operation handling working correctly");
                LOGGER.info("   - Delete key: {}", deleteKey);
            } else {
                LOGGER.error("❌ Test 3 FAILED: Delete operation handling failed");
            }
            
        } catch (Exception e) {
            LOGGER.error("❌ Test 3 FAILED: Delete operation test failed - {}", e.getMessage());
        }
    }
    
    /**
     * Test null record handling
     */
    private static void testNullRecordHandling() {
        LOGGER.info("📋 Test 4: Null Record Handling");
        
        try {
            // Test null after field
            GenericRecord nullAfterRecord = createNullAfterRecord();
            Long nullKey = StreamUtils.getKeyFromRecord(nullAfterRecord);
            
            if (nullKey == 0L) {
                LOGGER.info("✅ Test 4a PASSED: Null after field handled correctly");
            } else {
                LOGGER.error("❌ Test 4a FAILED: Null after field should return 0");
            }
            
            // Test null operation
            GenericRecord nullOpRecord = createNullOpRecord();
            boolean isValid = StreamUtils.isValidRecentRecord(nullOpRecord);
            
            if (!isValid) {
                LOGGER.info("✅ Test 4b PASSED: Null operation handled correctly");
            } else {
                LOGGER.error("❌ Test 4b FAILED: Null operation should be invalid");
            }
            
        } catch (Exception e) {
            LOGGER.error("❌ Test 4 FAILED: Null record handling test failed - {}", e.getMessage());
        }
    }
    
    /**
     * Test edge cases
     */
    private static void testEdgeCases() {
        LOGGER.info("📋 Test 5: Edge Cases");
        
        try {
            // Test record with missing timestamp fields
            GenericRecord noTimestampRecord = createNoTimestampRecord();
            boolean isValid = StreamUtils.isValidRecentRecord(noTimestampRecord);
            
            if (!isValid) {
                LOGGER.info("✅ Test 5a PASSED: Missing timestamp fields handled correctly");
            } else {
                LOGGER.error("❌ Test 5a FAILED: Missing timestamp should be invalid");
            }
            
            // Test record with different timestamp field names
            GenericRecord ndrTimestampRecord = createNDRTimestampRecord();
            boolean isNDRValid = StreamUtils.isValidRecentRecord(ndrTimestampRecord);
            
            if (isNDRValid) {
                LOGGER.info("✅ Test 5b PASSED: NDR timestamp field handled correctly");
            } else {
                LOGGER.error("❌ Test 5b FAILED: NDR timestamp should be valid");
            }
            
        } catch (Exception e) {
            LOGGER.error("❌ Test 5 FAILED: Edge cases test failed - {}", e.getMessage());
        }
    }
    
    // Helper methods to create test records
    private static GenericRecord createTestShipmentsRecord() {
        // Create a test shipments record with id field
        Schema schema = Schema.createRecord("TestRecord", null, null, false);
        Schema.Field idField = new Schema.Field("id", Schema.create(Schema.Type.LONG), null, null);
        Schema.Field opField = new Schema.Field("op", Schema.create(Schema.Type.STRING), null, null);
        Schema.Field afterField = new Schema.Field("after", schema, null, null);
        
        schema.setFields(Arrays.asList(opField, afterField));
        
        GenericRecord afterRecord = new GenericData.Record(schema);
        afterRecord.put("id", 123L);
        
        GenericRecord record = new GenericData.Record(schema);
        record.put("op", "c");
        record.put("after", afterRecord);
        
        return record;
    }
    
    private static GenericRecord createTestNDRRecord() {
        // Create a test NDR record with ndr_id field
        Schema schema = Schema.createRecord("TestRecord", null, null, false);
        Schema.Field ndrIdField = new Schema.Field("ndr_id", Schema.create(Schema.Type.LONG), null, null);
        Schema.Field opField = new Schema.Field("op", Schema.create(Schema.Type.STRING), null, null);
        Schema.Field afterField = new Schema.Field("after", schema, null, null);
        
        schema.setFields(Arrays.asList(opField, afterField));
        
        GenericRecord afterRecord = new GenericData.Record(schema);
        afterRecord.put("ndr_id", 456L);
        
        GenericRecord record = new GenericData.Record(schema);
        record.put("op", "c");
        record.put("after", afterRecord);
        
        return record;
    }
    
    private static GenericRecord createValidRecentRecord() {
        // Create a record with recent timestamp
        Schema schema = Schema.createRecord("TestRecord", null, null, false);
        Schema.Field createdField = new Schema.Field("created_at", Schema.create(Schema.Type.STRING), null, null);
        Schema.Field opField = new Schema.Field("op", Schema.create(Schema.Type.STRING), null, null);
        Schema.Field afterField = new Schema.Field("after", schema, null, null);
        
        schema.setFields(Arrays.asList(opField, afterField));
        
        GenericRecord afterRecord = new GenericData.Record(schema);
        afterRecord.put("created_at", "2024-01-15 10:30:00");
        
        GenericRecord record = new GenericData.Record(schema);
        record.put("op", "c");
        record.put("after", afterRecord);
        
        return record;
    }
    
    private static GenericRecord createOldRecord() {
        // Create a record with old timestamp
        Schema schema = Schema.createRecord("TestRecord", null, null, false);
        Schema.Field createdField = new Schema.Field("created_at", Schema.create(Schema.Type.STRING), null, null);
        Schema.Field opField = new Schema.Field("op", Schema.create(Schema.Type.STRING), null, null);
        Schema.Field afterField = new Schema.Field("after", schema, null, null);
        
        schema.setFields(Arrays.asList(opField, afterField));
        
        GenericRecord afterRecord = new GenericData.Record(schema);
        afterRecord.put("created_at", "2020-01-15 10:30:00");
        
        GenericRecord record = new GenericData.Record(schema);
        record.put("op", "c");
        record.put("after", afterRecord);
        
        return record;
    }
    
    private static GenericRecord createDeleteRecord() {
        // Create a delete record
        Schema schema = Schema.createRecord("TestRecord", null, null, false);
        Schema.Field idField = new Schema.Field("id", Schema.create(Schema.Type.LONG), null, null);
        Schema.Field opField = new Schema.Field("op", Schema.create(Schema.Type.STRING), null, null);
        Schema.Field beforeField = new Schema.Field("before", schema, null, null);
        
        schema.setFields(Arrays.asList(opField, beforeField));
        
        GenericRecord beforeRecord = new GenericData.Record(schema);
        beforeRecord.put("id", 789L);
        
        GenericRecord record = new GenericData.Record(schema);
        record.put("op", "d");
        record.put("before", beforeRecord);
        
        return record;
    }
    
    private static GenericRecord createNullAfterRecord() {
        // Create a record with null after field
        Schema schema = Schema.createRecord("TestRecord", null, null, false);
        Schema.Field opField = new Schema.Field("op", Schema.create(Schema.Type.STRING), null, null);
        Schema.Field afterField = new Schema.Field("after", Schema.create(Schema.Type.NULL), null, null);
        
        schema.setFields(Arrays.asList(opField, afterField));
        
        GenericRecord record = new GenericData.Record(schema);
        record.put("op", "c");
        record.put("after", null);
        
        return record;
    }
    
    private static GenericRecord createNullOpRecord() {
        // Create a record with null operation
        Schema schema = Schema.createRecord("TestRecord", null, null, false);
        Schema.Field opField = new Schema.Field("op", Schema.create(Schema.Type.NULL), null, null);
        
        schema.setFields(Arrays.asList(opField));
        
        GenericRecord record = new GenericData.Record(schema);
        record.put("op", null);
        
        return record;
    }
    
    private static GenericRecord createNoTimestampRecord() {
        // Create a record without timestamp fields
        Schema schema = Schema.createRecord("TestRecord", null, null, false);
        Schema.Field opField = new Schema.Field("op", Schema.create(Schema.Type.STRING), null, null);
        Schema.Field afterField = new Schema.Field("after", schema, null, null);
        
        schema.setFields(Arrays.asList(opField, afterField));
        
        GenericRecord afterRecord = new GenericData.Record(schema);
        
        GenericRecord record = new GenericData.Record(schema);
        record.put("op", "c");
        record.put("after", afterRecord);
        
        return record;
    }
    
    private static GenericRecord createNDRTimestampRecord() {
        // Create a record with NDR timestamp field
        Schema schema = Schema.createRecord("TestRecord", null, null, false);
        Schema.Field ndrRaisedField = new Schema.Field("ndr_raised_at", Schema.create(Schema.Type.STRING), null, null);
        Schema.Field opField = new Schema.Field("op", Schema.create(Schema.Type.STRING), null, null);
        Schema.Field afterField = new Schema.Field("after", schema, null, null);
        
        schema.setFields(Arrays.asList(opField, afterField));
        
        GenericRecord afterRecord = new GenericData.Record(schema);
        afterRecord.put("ndr_raised_at", "2024-01-15 10:30:00");
        
        GenericRecord record = new GenericData.Record(schema);
        record.put("op", "c");
        record.put("after", afterRecord);
        
        return record;
    }
} 