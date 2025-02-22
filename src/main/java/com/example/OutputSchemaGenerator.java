package com.example;

import io.confluent.kafka.schemaregistry.client.CachedSchemaRegistryClient;
import io.confluent.kafka.schemaregistry.client.SchemaRegistryClient;
import java.nio.ByteBuffer;
import org.apache.avro.JsonProperties;
import org.apache.avro.LogicalTypes;
import org.apache.avro.Schema;
import org.apache.avro.Schema.Field;
import java.io.File;
import java.io.FileWriter;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.sql.*;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Properties;
import java.util.Set;
import org.apache.avro.generic.GenericData;

public class OutputSchemaGenerator {

  // List of MySQL tables from which to fetch fields.
  private static final List<String> MYSQL_TABLES = List.of("shipments", "orders", "awbs", "awb_rates");

  // Load consumer properties and extract Schema Registry configuration.
  private static final Properties properties = new Properties();
  static {
    try {
      properties.load(Files.newInputStream(Paths.get(
          "/Users/rajatsinha/Desktop/mysql_kafka_stage/mysql_kafka_prod/src/main/resources/consumer.properties")));
    } catch (IOException e) {
      throw new RuntimeException("Failed to load consumer properties", e);
    }
  }
  private static final String schemaRegistryUrl = properties.getProperty("schema.registry.url");
  private static final String inputTopic = "shipments";

  public static void main(String[] args) throws Exception {
    // Generate the output schema.
    Schema outputSchema = generateOutputSchema();

    // Write the generated schema to a file.
    File outFile = new File("/Users/rajatsinha/Desktop/mysql_kafka_stage/mysql_kafka_prod/src/main/resources/outputSchema1.avsc");
    try (FileWriter writer = new FileWriter(outFile)) {
      writer.write(outputSchema.toString(true));
    }
    System.out.println("Output schema generated and written to " + outFile.getAbsolutePath());
  }

  /**
   * Generates the output Avro schema by merging fields from MySQL tables and appending extra timestamp fields.
   * Every field's schema is wrapped in a union with null.
   */
  public static Schema generateOutputSchema() throws Exception {
    // 3. Fetch MySQL fields from the metadata for each table using HikariCPManager.
    List<Field> mysqlFields = new ArrayList<>();
    try (Connection conn = HikariCPManager.getDataSource().getConnection()) {
      DatabaseMetaData metaData = conn.getMetaData();
      for (String table : MYSQL_TABLES) {
        mysqlFields.addAll(fetchMySQLFields(metaData, table));
      }
    }

    // 4. Merge the fields.
    List<Field> allFields = new ArrayList<>();
    allFields.addAll(mysqlFields);

    // 5. Append the extra timestamp fields at the end.
    Schema createdAtFieldSchema = Schema.createUnion(Schema.create(Schema.Type.NULL), Schema.create(Schema.Type.STRING));
    Field createdAtField = new Field("created_at", createdAtFieldSchema, "Creation timestamp", JsonProperties.NULL_VALUE);
    allFields.add(createdAtField);

    Schema updatedAtFieldSchema = Schema.createUnion(Schema.create(Schema.Type.NULL), Schema.create(Schema.Type.STRING));
    Field updatedAtField = new Field("updated_at", updatedAtFieldSchema, "Update timestamp", JsonProperties.NULL_VALUE);
    allFields.add(updatedAtField);

    Schema tsFieldSchema = Schema.createUnion(Schema.create(Schema.Type.NULL), Schema.create(Schema.Type.LONG));
    Field tsField = new Field("ts_ms", tsFieldSchema, "Timestamp in milliseconds", JsonProperties.NULL_VALUE);
    allFields.add(tsField);

    // 6. Create a new record schema with the merged fields.
    Schema outputSchema = Schema.createRecord("OutputRecord", null, "com.example", false);
    outputSchema.setFields(allFields);

    return outputSchema;
  }

  /**
   * Fetches the Kafka input schema from the Schema Registry.
   */
  private static Schema fetchKafkaSchema() throws Exception {
    SchemaRegistryClient schemaRegistryClient = new CachedSchemaRegistryClient(schemaRegistryUrl, 10);
    Schema inputSchema;
    try {
      String subject = inputTopic + "-value";
      String schemaString = schemaRegistryClient.getLatestSchemaMetadata(subject).getSchema();
      inputSchema = new Schema.Parser().parse(schemaString);
    } catch (Exception e) {
      throw new RuntimeException("Failed to fetch schema from Schema Registry. Ensure the subject name and registry URL are correct.", e);
    }
    return inputSchema;
  }

  /**
   * Fetches the column metadata for a given MySQL table and converts them to Avro fields.
   * Only columns in the allowed list (from FieldConstants) are included.
   * Field names are prefixed with the lowerCamelCase version of the table name.
   * Every field's schema is wrapped in a union with null and its default is set as specified.
   */
  private static List<Field> fetchMySQLFields(DatabaseMetaData metaData, String tableName) throws SQLException {
    List<Field> fields = new ArrayList<>();
    List<String> allowedFields;
    switch (tableName.toLowerCase()) {
      case "shipments":
        allowedFields = FieldConstants.SHIPMENT_TOPIC_FIELDS;
        break;
      case "orders":
        allowedFields = FieldConstants.ORDERS_TABLE_FIELDS;
        break;
      case "awbs":
        allowedFields = FieldConstants.AWBS_TABLE_FIELDS;
        break;
      case "awb_rates":
        allowedFields = FieldConstants.AWB_RATES_TABLE_FIELDS;
        break;
      default:
        allowedFields = new ArrayList<>();
    }
    // Use an empty prefix for "shipments"; otherwise, convert table name to lowerCamelCase.
    String tablePrefix = tableName.equalsIgnoreCase("shipments") ? "" : toLowerCamelCase(tableName);
    Set<String> addedColumns = new HashSet<>();

    try (ResultSet rs = metaData.getColumns(null, null, tableName, null)) {
      while (rs.next()) {
        String actualTableName = rs.getString("TABLE_NAME");
        if (!tableName.equalsIgnoreCase(actualTableName)) {
          continue;
        }
        String columnName = rs.getString("COLUMN_NAME");
        if (!allowedFields.contains(columnName)) {
          continue;
        }
        if (addedColumns.contains(columnName)) {
          continue;
        }
        addedColumns.add(columnName);

        int dataType = rs.getInt("DATA_TYPE");
        String typeName = rs.getString("TYPE_NAME");
        boolean isUnsigned = (typeName != null && typeName.toLowerCase().contains("unsigned"));
        int precision = rs.getInt("COLUMN_SIZE");
        int scale = rs.getInt("DECIMAL_DIGITS");

        Schema baseSchema = sqlTypeToAvroSchema(dataType, precision, scale, isUnsigned, typeName, columnName);
        // Do not wrap baseSchema yet.
        String finalFieldName = tablePrefix.isEmpty() ? columnName : tablePrefix + "_" + columnName;

        String defaultValStr = rs.getString("COLUMN_DEF");
        if (defaultValStr != null && defaultValStr.trim().isEmpty()) {
          defaultValStr = null;
        }

        Object defaultVal = null;
        // Unwrap union if present (not needed here because baseSchema is non-union).
        Schema effectiveSchema = baseSchema;
        if (baseSchema.getType() == Schema.Type.UNION) {
          for (Schema s : baseSchema.getTypes()) {
            if (s.getType() != Schema.Type.NULL) {
              effectiveSchema = s;
              break;
            }
          }
        }

        // For DECIMAL/NUMERIC fields, ignore metadata default and force default to null.
        if ((dataType == Types.NUMERIC || dataType == Types.DECIMAL)
            && effectiveSchema.getType() == Schema.Type.BYTES
            && effectiveSchema.getLogicalType() instanceof LogicalTypes.Decimal) {
          defaultVal = JsonProperties.NULL_VALUE;
        } else if (defaultValStr != null) {
          switch (effectiveSchema.getType()) {
            case INT:
              try {
                defaultVal = Integer.parseInt(defaultValStr);
              } catch (NumberFormatException e) {
                defaultVal = null;
              }
              break;
            case LONG:
              try {
                defaultVal = Long.parseLong(defaultValStr);
              } catch (NumberFormatException e) {
                defaultVal = null;
              }
              break;
            case FLOAT:
              try {
                defaultVal = Float.parseFloat(defaultValStr);
              } catch (NumberFormatException e) {
                defaultVal = null;
              }
              break;
            case DOUBLE:
              try {
                defaultVal = Double.parseDouble(defaultValStr);
              } catch (NumberFormatException e) {
                defaultVal = null;
              }
              break;
            default:
              defaultVal = defaultValStr;
              break;
          }
        } else {
          defaultVal = JsonProperties.NULL_VALUE;
        }

        // Build the union ordering based on whether defaultVal is non-null.
        Schema finalFieldSchema;
        if (defaultVal != null && !defaultVal.equals(JsonProperties.NULL_VALUE)) {
          // If default is non-null, union ordering: [baseSchema, "null"]
          finalFieldSchema = Schema.createUnion(baseSchema, Schema.create(Schema.Type.NULL));
        } else {
          // If default is null, union ordering: ["null", baseSchema]
          finalFieldSchema = Schema.createUnion(Schema.create(Schema.Type.NULL), baseSchema);
        }

        Field field = new Field(finalFieldName, finalFieldSchema, null, defaultVal);
        fields.add(field);
      }
    }
    return fields;
  }

  /**
   * Converts a SQL type (from java.sql.Types) to an Avro schema.
   * For DECIMAL/NUMERIC types, uses the provided precision and scale.
   * This mapping converts integer types (including unsigned) to LONG.
   */
  private static Schema sqlTypeToAvroSchema(int sqlType, int precision, int scale, boolean isUnsigned, String typeName, String columnName) {
    switch (sqlType) {
      case Types.INTEGER:
        if (isUnsigned) {
          return Schema.create(Schema.Type.LONG);
        } else {
          return Schema.create(Schema.Type.INT);
        }
      case Types.SMALLINT:
      case Types.TINYINT:
        return Schema.create(Schema.Type.INT);
      case Types.BIGINT:
        if ("status".equalsIgnoreCase(columnName)) {
          return Schema.create(Schema.Type.INT);
        }
        return Schema.create(Schema.Type.LONG);
      case Types.FLOAT:
        return Schema.create(Schema.Type.FLOAT);
      case Types.DOUBLE:
        return Schema.create(Schema.Type.DOUBLE);
      case Types.NUMERIC:
      case Types.DECIMAL:
        Schema bytesSchema = Schema.create(Schema.Type.BYTES);
        LogicalTypes.Decimal decimalType = LogicalTypes.decimal(precision, scale);
        decimalType.addToSchema(bytesSchema);
        return bytesSchema;
      case Types.BOOLEAN:
      case Types.BIT:
        return Schema.create(Schema.Type.INT);
      case Types.DATE:
      case Types.TIME:
        return Schema.create(Schema.Type.LONG);
      case Types.TIMESTAMP:
        if (typeName != null && typeName.toLowerCase().contains("datetime")) {
          return Schema.create(Schema.Type.LONG);
        } else {
          return Schema.create(Schema.Type.STRING);
        }
      case Types.VARCHAR:
      case Types.CHAR:
      case Types.LONGVARCHAR:
      default:
        return Schema.create(Schema.Type.STRING);
    }
  }

  /**
   * Converts a snake_case string to lowerCamelCase.
   * For example: "awb_rates" -> "awbRates"
   */
  private static String toLowerCamelCase(String input) {
    String[] parts = input.split("_");
    if (parts.length == 0) {
      return input;
    }
    StringBuilder result = new StringBuilder(parts[0].toLowerCase());
    for (int i = 1; i < parts.length; i++) {
      if (parts[i].length() > 0) {
        result.append(Character.toUpperCase(parts[i].charAt(0)));
        if (parts[i].length() > 1) {
          result.append(parts[i].substring(1).toLowerCase());
        }
      }
    }
    return result.toString();
  }
}