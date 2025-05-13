package com.shiprocket.flink.util;

import org.apache.avro.generic.GenericRecord;
import com.shiprocket.flink.constants.AppConstants;

import static com.shiprocket.flink.util.DateTimeUtils.formatDateTime;


public class StreamUtils {
    
    // Key extraction logic
    public static Object getKeyFromRecord(GenericRecord value) {
        String operation = value.get("op").toString();
        GenericRecord record = AppConstants.DELETE_OPERATION.equals(operation) ? 
            (GenericRecord) value.get("before") : 
            (GenericRecord) value.get("after");
        return (record != null && record.get("id") != null) ? record.get("id") : "null-key";
    }

    // Record validation logic
    public static boolean isValidRecentRecord(GenericRecord value) {
        // Use DateTimeUtils for validation
        Object opObj = value.get("op");
        if (opObj == null) return false;

        String operation = opObj.toString();
        if (AppConstants.DELETE_OPERATION.equals(operation)) return true;

        GenericRecord after = (GenericRecord) value.get("after");
        if (after == null || after.get("created_at") == null) return false;
        String dateStr = formatDateTime(after.get("created_at").toString());

        return DateTimeUtils.isRecent(dateStr);
    }
}
