package com.shiprocket.flink.util;

import org.apache.avro.generic.GenericRecord;
import com.shiprocket.flink.constants.AppConstants;

import static com.shiprocket.flink.util.DateTimeUtils.formatDateTime;


public class StreamUtils {
    
    // Key extraction logic for general records (used by shipments pipeline)
    public static Long getKeyFromRecord(GenericRecord value) {
        String operation = value.get("op").toString();
        GenericRecord record = AppConstants.DELETE_OPERATION.equals(operation) ? 
            (GenericRecord) value.get("before") : 
            (GenericRecord) value.get("after");
        return (record != null && record.get("id") != null) ? (Long) record.get("id") : 0;
    }

    // NDR-specific key extraction logic - uses ndr_id field
    public static Long getNDRKeyFromRecord(GenericRecord value) {
        String operation = value.get("op").toString();
        GenericRecord record = AppConstants.DELETE_OPERATION.equals(operation) ? 
            (GenericRecord) value.get("before") : 
            (GenericRecord) value.get("after");
        
        // For NDR records, use ndr_id field
        if (record != null && record.get("ndr_id") != null) {
            return (Long) record.get("ndr_id");
        }
        
        return 0L;
    }

    // Record validation logic - handles different timestamp fields for different pipelines
    public static boolean isValidRecentRecord(GenericRecord value) {
        // Use DateTimeUtils for validation
        Object opObj = value.get("op");
        if (opObj == null) return false;

        String operation = opObj.toString();
        if (AppConstants.DELETE_OPERATION.equals(operation)) return true;

        GenericRecord after = (GenericRecord) value.get("after");
        if (after == null) return false;
        
        // Safely check for different timestamp field names based on pipeline
        // For NDR pipeline: ndr_raised_at
        // For Shipments pipeline: s_created_at
        Object timestampField = null;
        
        // Check if ndr_raised_at field exists in schema (NDR pipeline)
        if (after.getSchema().getField("ndr_raised_at") != null) {
            timestampField = after.get("ndr_raised_at");
        }
        
        // If not found, check for s_created_at field (Shipments pipeline)
        if (timestampField == null && after.getSchema().getField("s_created_at") != null) {
            timestampField = after.get("s_created_at");
        }
        
        // If not found, check for created_at field (fallback)
        if (timestampField == null && after.getSchema().getField("created_at") != null) {
            timestampField = after.get("created_at");
        }
        
        if (timestampField == null) return false;
        String dateStr = formatDateTime(timestampField.toString());

        return DateTimeUtils.isRecent(dateStr);
    }
}
