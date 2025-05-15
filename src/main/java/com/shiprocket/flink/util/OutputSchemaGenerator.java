package com.shiprocket.flink.util;

import com.shiprocket.flink.constants.FieldConstants;
import com.shiprocket.flink.db.HikariCPManager;
import org.apache.avro.JsonProperties;
import org.apache.avro.LogicalTypes;
import org.apache.avro.Schema;
import org.apache.avro.Schema.Field;
import java.sql.*;
import java.util.*;
public class OutputSchemaGenerator {

  // Table prefixes
  private static final Map<String, String> TABLE_PREFIXES = Map.of(
      "shipments", "s_",
      "orders", "o_",
      "awbs", "a_",
      "awb_rates", "ar_",
      "awb_metadata", "am_",
      "channels", "ch_",
      "base_channels", "bch_",
      "couriers", "co_"
  );

  public static void main(String[] args) throws Exception {
    Schema outputSchema = generateOutputSchema();
    System.out.println(outputSchema.toString());
  }

  public static Schema generateOutputSchema() throws Exception {
    List<Field> allFields = new ArrayList<>();

    try (Connection conn = HikariCPManager.getPrimaryDataSource().getConnection()) {
      DatabaseMetaData metaData = conn.getMetaData();
      for (String table : TABLE_PREFIXES.keySet()) {
        allFields.addAll(fetchMySQLFields(metaData, table, TABLE_PREFIXES.get(table)));
      }
    }

    // Adding additional metadata fields
    allFields.add(new Field("op", Schema.createUnion(Schema.create(Schema.Type.NULL), Schema.create(Schema.Type.STRING)), null, JsonProperties.NULL_VALUE));
    allFields.add(new Field("awbs_source", Schema.createUnion(Schema.create(Schema.Type.NULL), Schema.create(Schema.Type.STRING)), null, JsonProperties.NULL_VALUE));
    allFields.add(new Field("couriers_source", Schema.createUnion(Schema.create(Schema.Type.NULL), Schema.create(Schema.Type.STRING)), null, JsonProperties.NULL_VALUE));
    allFields.add(new Field("ts_ms_source_kafka", Schema.createUnion(Schema.create(Schema.Type.NULL), Schema.create(Schema.Type.LONG)), "Kafka event timestamp", JsonProperties.NULL_VALUE));
    allFields.add(new Field("ts_ms_merged_kafka", Schema.createUnion(Schema.create(Schema.Type.NULL), Schema.create(Schema.Type.LONG)), "System processing timestamp", JsonProperties.NULL_VALUE));

    Schema outputSchema = Schema.createRecord("OutputRecord", null, "com.shiprocket.flink", false);
    outputSchema.setFields(allFields);

    return outputSchema;
  }

  private static List<Field> fetchMySQLFields(DatabaseMetaData metaData, String tableName, String prefix) throws SQLException {
    List<Field> fields = new ArrayList<>();
    List<String> allowedFields = getAllowedFields(tableName);
    Set<String> addedColumns = new HashSet<>();

    try (ResultSet rs = metaData.getColumns(null, null, tableName, null)) {
      while (rs.next()) {
        String columnName = rs.getString("COLUMN_NAME");

        if (!allowedFields.contains(columnName) || addedColumns.contains(columnName)) {
          continue;
        }
        addedColumns.add(columnName);

        int dataType = rs.getInt("DATA_TYPE");
        String typeName = rs.getString("TYPE_NAME");
        boolean isUnsigned = (typeName != null && typeName.toLowerCase().contains("unsigned"));
        int precision = rs.getInt("COLUMN_SIZE");
        int scale = rs.getInt("DECIMAL_DIGITS");

        Schema baseSchema = sqlTypeToAvroSchema(dataType, precision, scale, isUnsigned, typeName, columnName);

        // **APPLY EXPLICIT PREFIX**
        String finalFieldName = prefix + columnName;

        Object defaultVal = determineDefaultValue(rs, baseSchema);

        // Build the union schema
        Schema finalFieldSchema = (defaultVal != null && !defaultVal.equals(JsonProperties.NULL_VALUE))
            ? Schema.createUnion(baseSchema, Schema.create(Schema.Type.NULL))
            : Schema.createUnion(Schema.create(Schema.Type.NULL), baseSchema);

        fields.add(new Field(finalFieldName, finalFieldSchema, null, defaultVal));
      }
    }
    return fields;
  }

  private static List<String> getAllowedFields(String tableName) {
    switch (tableName.toLowerCase()) {
      case "shipments": return FieldConstants.SHIPMENT_TOPIC_FIELDS;
      case "orders": return FieldConstants.ORDERS_TABLE_FIELDS;
      case "awbs": return FieldConstants.AWBS_TABLE_FIELDS;
      case "awb_rates": return FieldConstants.AWB_RATES_TABLE_FIELDS;
      case "awb_metadata": return FieldConstants.AWB_METADATA_TABLE_FIELDS;
      case "channels": return FieldConstants.CHANNELS_TABLE_FIELDS;
      case "base_channels": return FieldConstants.BASE_CHANNELS_TABLE_FIELDS;
      case "couriers": return FieldConstants.COURIERS_TABLE_FIELDS;
      default: return new ArrayList<>();
    }
  }

  private static Schema sqlTypeToAvroSchema(int sqlType, int precision, int scale, boolean isUnsigned, String typeName, String columnName) {
    switch (sqlType) {
      case Types.INTEGER: return isUnsigned ? Schema.create(Schema.Type.LONG) : Schema.create(Schema.Type.INT);
      case Types.SMALLINT:
      case Types.TINYINT: return Schema.create(Schema.Type.INT);
      case Types.BIGINT: return "status".equalsIgnoreCase(columnName) ? Schema.create(Schema.Type.INT) : Schema.create(Schema.Type.LONG);
      case Types.FLOAT: return Schema.create(Schema.Type.FLOAT);
      case Types.DOUBLE: return Schema.create(Schema.Type.DOUBLE);
      case Types.NUMERIC:
      case Types.DECIMAL:
        Schema bytesSchema = Schema.create(Schema.Type.BYTES);
        LogicalTypes.Decimal decimalType = LogicalTypes.decimal(precision, scale);
        decimalType.addToSchema(bytesSchema);
        return bytesSchema;
      case Types.BOOLEAN:
      case Types.BIT: return Schema.create(Schema.Type.INT);
      case Types.DATE:
      case Types.TIME:
      case Types.TIMESTAMP:
        return (typeName != null && typeName.toLowerCase().contains("datetime"))
            ? Schema.create(Schema.Type.LONG)
            : Schema.create(Schema.Type.STRING);
      case Types.VARCHAR:
      case Types.CHAR:
      case Types.LONGVARCHAR:
        return "invoice_date".equalsIgnoreCase(columnName) ? Schema.create(Schema.Type.LONG) : Schema.create(Schema.Type.STRING);
      default: return Schema.create(Schema.Type.STRING);
    }
  }

  private static Object determineDefaultValue(ResultSet rs, Schema baseSchema) throws SQLException {
    String defaultValStr = rs.getString("COLUMN_DEF");
    if (defaultValStr != null && defaultValStr.trim().isEmpty()) {
      defaultValStr = null;
    }
    Object defaultVal = null;
    if (defaultValStr != null) {
      try {
        switch (baseSchema.getType()) {
          case INT: defaultVal = Integer.parseInt(defaultValStr); break;
          case LONG: defaultVal = Long.parseLong(defaultValStr); break;
          case FLOAT: defaultVal = Float.parseFloat(defaultValStr); break;
          case DOUBLE: defaultVal = Double.parseDouble(defaultValStr); break;
          default: defaultVal = defaultValStr; break;
        }
      } catch (NumberFormatException e) {
        defaultVal = null;
      }
    }
    return (defaultVal == null) ? JsonProperties.NULL_VALUE : defaultVal;
  }
}
