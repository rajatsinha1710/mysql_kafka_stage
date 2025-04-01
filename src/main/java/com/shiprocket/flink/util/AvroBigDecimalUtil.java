package com.shiprocket.flink.util;

import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import org.apache.avro.Conversions;
import org.apache.avro.LogicalTypes;
import org.apache.avro.Schema;

import java.math.BigDecimal;
import java.nio.ByteBuffer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class AvroBigDecimalUtil {
    private static final Logger LOGGER = LoggerFactory.getLogger(AvroBigDecimalUtil.class.getName());
    private static final Conversions.DecimalConversion DECIMAL_CONVERSION = new Conversions.DecimalConversion();
//    private static final DateTimeFormatter ISO_FORMATTER = DateTimeFormatter.ISO_INSTANT;

    private static final DateTimeFormatter HUMAN_FORMATTER = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");

    // Extract precision and scale from schema safely
    public static LogicalTypes.Decimal getDecimalTypeFromSchema(Schema schema, String fieldName) {
        if (schema == null) {
            throw new IllegalArgumentException("Schema is null.");
        }
        if (fieldName == null || fieldName.isEmpty()) {
            throw new IllegalArgumentException("Field name is null or empty.");
        }

        Schema.Field field = schema.getField(fieldName);
        if (field == null) {
            throw new IllegalArgumentException("Field '" + fieldName + "' does not exist in schema: " + schema);
        }

        Schema fieldSchema = field.schema();

        // Handle Union Type (nullable fields)
        if (fieldSchema.getType() == Schema.Type.UNION) {
            for (Schema s : fieldSchema.getTypes()) {
                if (s.getType() == Schema.Type.BYTES && s.getLogicalType() instanceof LogicalTypes.Decimal) {
                    return (LogicalTypes.Decimal) s.getLogicalType();
                }
            }
        }

        // Directly get Decimal Logical Type (if not a union type)
        if (fieldSchema.getType() == Schema.Type.BYTES && fieldSchema.getLogicalType() instanceof LogicalTypes.Decimal) {
            return (LogicalTypes.Decimal) fieldSchema.getLogicalType();
        }

        throw new IllegalArgumentException("Field '" + fieldName + "' is not a decimal type in schema: " + schema);
    }

    public static ByteBuffer serializeBigDecimal(BigDecimal value, Schema schema, String fieldName) {
        if (value == null) {
            LOGGER.warn("Attempted to serialize a null BigDecimal for field: " + fieldName);
            return null;
        }
        LogicalTypes.Decimal decimalType = getDecimalTypeFromSchema(schema, fieldName);
        return DECIMAL_CONVERSION.toBytes(value, null, decimalType);
    }

    public static BigDecimal deserializeBigDecimal(ByteBuffer bytes, Schema schema, String fieldName) {
        if (bytes == null) {
            LOGGER.warn("Attempted to deserialize a null ByteBuffer for field: " + fieldName);
            return null;
        }
        LogicalTypes.Decimal decimalType = getDecimalTypeFromSchema(schema, fieldName);
        return DECIMAL_CONVERSION.fromBytes(bytes, null, decimalType);
    }

    /**
     * Process the MySQL data values as needed.
     *
     * @param value        the value retrieved from MySQL.
     * @param key          the key associated with the value.
     * @param outputSchema the output schema for the enriched record.
     * @return processed value.
     */
    public static Object processMySQLData(Object value, String key, Schema outputSchema) {
        if (value == null) {
            return null;
        }

        //LOGGER.info("{} , {}, {}", key, value, value.getClass().getName());

        if (value instanceof Boolean) {
            return (boolean) value ? 1 : 0;
        } else if (value instanceof BigDecimal) {
            return AvroBigDecimalUtil.serializeBigDecimal((BigDecimal) value, outputSchema, key);
        } else if (value instanceof Integer || value instanceof Long) {
            return value;
        } else if (value instanceof String) {
            return value;
        } else if (value instanceof java.sql.Timestamp) {

//                // Convert TIMESTAMP to ISO-8601 string with time zone
//            return ISO_FORMATTER.format(((java.sql.Timestamp) value).toInstant());
            return ((java.sql.Timestamp) value).toInstant()
                .atZone(ZoneId.systemDefault())
                .format(HUMAN_FORMATTER);

        } else if (value instanceof java.time.LocalDateTime) {
            // Handle DATETIME fields: Convert to Long (epoch milliseconds)
            // Convert LocalDateTime to epoch milliseconds
            return ((java.time.LocalDateTime) value)
                .atZone(ZoneId.systemDefault()) // Convert to ZonedDateTime
                .toInstant() // Convert to Instant
                .toEpochMilli(); // Convert to epoch milliseconds
//            return ((java.time.LocalDateTime) value)
//                .atZone(ZoneId.systemDefault())
//                .format(HUMAN_FORMATTER);
        } else {
            // For unknown types, just return the value as it is
            return value;
        }
    }
}
