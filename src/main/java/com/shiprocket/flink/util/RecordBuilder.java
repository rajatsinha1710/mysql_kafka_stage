package com.shiprocket.flink.util;

import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;

public class RecordBuilder {
    public static GenericRecord createFallbackValue(Schema valueSchema, Long shipmentId, String createdAt) {
        GenericRecord value = new GenericData.Record(valueSchema);
        value.put("id", shipmentId);
        value.put("created_at", formatDateTime(createdAt));
        return value;
    }
    
    public static String formatDateTime(String dateTime) {
        return dateTime.replace("T", " ").replace("Z", "");
    }
}
