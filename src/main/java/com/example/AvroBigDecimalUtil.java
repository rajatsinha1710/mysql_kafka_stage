package com.example;

import org.apache.avro.Conversions;
import org.apache.avro.LogicalTypes;
import org.apache.avro.Schema;

import java.math.BigDecimal;
import java.nio.ByteBuffer;

public class AvroBigDecimalUtil {
    private static final Conversions.DecimalConversion DECIMAL_CONVERSION = new Conversions.DecimalConversion();

    // Extract precision and scale from schema
    public static LogicalTypes.Decimal getDecimalTypeFromSchema(Schema schema, String fieldName) {
        Schema fieldSchema = schema.getField(fieldName).schema();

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

        throw new IllegalArgumentException("Field '" + fieldName + "' is not a decimal type.");
    }

    public static ByteBuffer serializeBigDecimal(BigDecimal value, Schema schema, String fieldName) {
        LogicalTypes.Decimal decimalType = getDecimalTypeFromSchema(schema, fieldName);
        return DECIMAL_CONVERSION.toBytes(value, null, decimalType);
    }

    public static BigDecimal deserializeBigDecimal(ByteBuffer bytes, Schema schema, String fieldName) {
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
            return null; // Handle null values
        }

        if (value instanceof Boolean) {
            // Convert Boolean to Integer (1 for true, 0 for false)
            return (boolean) value ? 1 : 0;
        } else if (value instanceof BigDecimal) {
            // Serialize BigDecimal to Avro format (or any other required format)
            return AvroBigDecimalUtil.serializeBigDecimal((BigDecimal) value, outputSchema, key);
        } else if (value instanceof Integer || value instanceof Long) {
            // Return Long or Integer as they are
            return value;
        } else if (value instanceof String) {
            // Return String as is
            return value;
        } else {
            // For unknown types, just return the value as it is
            return value;
        }
    }
}