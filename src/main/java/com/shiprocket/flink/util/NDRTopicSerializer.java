package com.shiprocket.flink.util;

import java.nio.ByteBuffer;
import java.sql.Timestamp;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.avro.generic.GenericRecord;
import org.apache.flink.formats.avro.registry.confluent.ConfluentRegistryAvroSerializationSchema;
import java.time.ZonedDateTime;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.shiprocket.flink.constants.AppConstants;

/**
 * Custom topic serializer for NDR pipeline
 * Handles NDR-specific fields and date-wise routing logic
 */
public class NDRTopicSerializer implements KafkaRecordSerializationSchema<GenericRecord> {
    
    private static final Logger LOGGER = LoggerFactory.getLogger(NDRTopicSerializer.class);

    private final String fallBackTopic;
    private final String topicD0D2;
    private final String topicD3D7;
    private final String topicD8D15;
    private final String topicD16D30;

    private final ConfluentRegistryAvroSerializationSchema<GenericRecord> fallBackSchema;
    private final ConfluentRegistryAvroSerializationSchema<GenericRecord> schemaD0D2;
    private final ConfluentRegistryAvroSerializationSchema<GenericRecord> schemaD3D7;
    private final ConfluentRegistryAvroSerializationSchema<GenericRecord> schemaD8D15;
    private final ConfluentRegistryAvroSerializationSchema<GenericRecord> schemaD16D30;

    public NDRTopicSerializer(
            String fallBackTopic,
            String topicD0D2,
            String topicD3D7,
            String topicD8D15,
            String topicD16D30,
            ConfluentRegistryAvroSerializationSchema<GenericRecord> fallBackSchema,
            ConfluentRegistryAvroSerializationSchema<GenericRecord> schemaD0D2,
            ConfluentRegistryAvroSerializationSchema<GenericRecord> schemaD3D7,
            ConfluentRegistryAvroSerializationSchema<GenericRecord> schemaD8D15,
            ConfluentRegistryAvroSerializationSchema<GenericRecord> schemaD16D30) {
        this.fallBackTopic = fallBackTopic;
        this.topicD0D2 = topicD0D2;
        this.topicD3D7 = topicD3D7;
        this.topicD8D15 = topicD8D15;
        this.topicD16D30 = topicD16D30;
        this.fallBackSchema = fallBackSchema;
        this.schemaD0D2 = schemaD0D2;
        this.schemaD3D7 = schemaD3D7;
        this.schemaD8D15 = schemaD8D15;
        this.schemaD16D30 = schemaD16D30;
        LOGGER.info("NDRTopicSerializer initialized with fallback topic: {}, output topics: D0D2={}, D3D7={}, D8D15={}, D16D30={}", 
                   fallBackTopic, topicD0D2, topicD3D7, topicD8D15, topicD16D30);
    }

    @Override
    public ProducerRecord<byte[], byte[]> serialize(GenericRecord element, KafkaSinkContext context, Long timestamp) {
        String selectedTopic;
        byte[] valueBytes;
        Object keyField;

        // Check if this is a fallback record
        GenericRecord custom = element.hasField("custom") ? (GenericRecord) element.get("custom") : null;
        String customFlag = custom != null && custom.get("flag") != null ? custom.get("flag").toString() : null;

        if (AppConstants.NO_DB_RECORD_FLAG.equals(customFlag)) {
            // Fallback record - route to fallback topic
            selectedTopic = fallBackTopic;
            valueBytes = fallBackSchema.serialize(element);
            
            // Get key from custom record
            if (custom != null && custom.get("ndrId") != null) {
                keyField = custom.get("ndrId");
            } else {
                keyField = null;
            }
            LOGGER.info("Routing fallback record to topic: {}", selectedTopic);
        } else {
            // Enriched record - route based on date
            if (element.get("first_ndr_raised") == null) {
                LOGGER.warn("Dropping record - first_ndr_raised is null");
                return null;
            }
            
            // Convert timestamp to proper format for DateTimeUtils
            String timestampStr = convertTimestampToString(element.get("first_ndr_raised"));
            if (timestampStr == null) {
                LOGGER.warn("Dropping record - invalid timestamp conversion for field: {}", element.get("first_ndr_raised"));
                return null; // Invalid timestamp, drop the record
            }
            
            long ts = DateTimeUtils.getEpochMillis(timestampStr);
            if (ts == -1) {
                LOGGER.warn("Dropping record - DateTimeUtils.getEpochMillis returned -1 for timestamp: {}", timestampStr);
                return null; // Invalid timestamp, drop the record
            }
            
            keyField = element.get("ndr_id");
            long now = ZonedDateTime.now(AppConstants.IST_ZONE).toInstant().toEpochMilli();
            long ageMillis = now - ts;
            long ageDays = ageMillis / 86400000;

            // Route based on age (same logic as ShipmentsTopicSerializer)
            if (ageDays <= 2) {
                selectedTopic = topicD0D2;
                valueBytes = schemaD0D2.serialize(element);
            } else if (ageDays <= 7) {
                selectedTopic = topicD3D7;
                valueBytes = schemaD3D7.serialize(element);
            } else if (ageDays <= 15) {
                selectedTopic = topicD8D15;
                valueBytes = schemaD8D15.serialize(element);
            } else if (ageDays <= 30) {
                selectedTopic = topicD16D30;
                valueBytes = schemaD16D30.serialize(element);
            } else {
                LOGGER.warn("Dropping record - too old ({} days)", ageDays);
                return null; // Older than 30 days, drop the record
            }
            
            LOGGER.info("Routing enriched record to topic: {} with ndr_id: {}, age_days: {}", 
                       selectedTopic, keyField, ageDays);
        }

        // Serialize key
        byte[] keyBytes = null;
        if (keyField instanceof Long) {
            keyBytes = ByteBuffer.allocate(Long.BYTES).putLong((Long) keyField).array();
        }

        ProducerRecord<byte[], byte[]> record = new ProducerRecord<>(selectedTopic, keyBytes, valueBytes);
        return record;
    }
    
    /**
     * Convert timestamp object to proper string format for DateTimeUtils
     */
    private String convertTimestampToString(Object timestampField) {
        try {
            if (timestampField instanceof Timestamp) {
                Timestamp ts = (Timestamp) timestampField;
                LocalDateTime ldt = ts.toLocalDateTime();
                String result = ldt.format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss"));
                return result;
            } else if (timestampField instanceof String) {
                return (String) timestampField;
            } else if (timestampField != null) {
                // Try to convert to string and format
                String tsStr = timestampField.toString();
                // If it's already in the right format, return as is
                if (tsStr.matches("\\d{4}-\\d{2}-\\d{2} \\d{2}:\\d{2}:\\d{2}")) {
                    return tsStr;
                }
                // Otherwise, try to parse and reformat
                String result = DateTimeUtils.formatDateTime(tsStr);
                return result;
            }
        } catch (Exception e) {
            LOGGER.error("Error converting timestamp: {}", timestampField, e);
            return null;
        }
        return null;
    }
} 