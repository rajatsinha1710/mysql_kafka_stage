package com.example;

import java.io.BufferedReader;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.net.URISyntaxException;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.logging.Level;
import java.util.stream.Collectors;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.util.Utf8;
import org.apache.flink.api.common.functions.RichFlatMapFunction;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.util.Collector;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.logging.Logger;


public class BatchProcessor extends RichFlatMapFunction<GenericRecord, GenericRecord>{
  private static final Logger LOGGER = Logger.getLogger(DataStreamLiveProd.class.getName());

  private static final int BATCH_SIZE_LIMIT = 500;
  private static final long TIMEOUT_LIMIT_MS = 2000;

  private long batchStartTime;

  private final List<GenericRecord> batchBuffer = new ArrayList<>();
  private final List<Object> awbCodes = new ArrayList<>();
  private final List<Object> shipmentIds = new ArrayList<>();
  private final List<Object> orderIds = new ArrayList<>();
  private final List<Object> awbIds = new ArrayList<>();

  private static Schema outputSchema;

  static {
    try {
      // File outputSchemaFile = new File("/Users/rajatsinha/Desktop/mysql_kafka_stage/mysql_kafka_prod/src/main/resources/outputSchema1.avsc");
      String outputSchemaString = readFileFromResources("outputSchema1.avsc");
      // String outputSchemaString = new String(Files.readAllBytes(outputSchemaFile.toPath()), StandardCharsets.UTF_8);
      outputSchema = new Schema.Parser().parse(outputSchemaString);
      LOGGER.info("Output Schema Leaded Successfully");
    } catch (Exception e) {
      LOGGER.log(Level.SEVERE, "Failed to load output Avro schema", e);
      throw new RuntimeException("Failed to load Avro schema", e);
    }
  }

  private static String readFileFromResources(String fileName) {
    // Get file as InputStream
    InputStream inputStream = DataStreamLiveProd.class.getClassLoader().getResourceAsStream(fileName);
    // Throw an exception if file is not found
    if (inputStream == null) {
      throw new IllegalArgumentException("File not found: " + fileName);
    }
    // Read the file content
    try (BufferedReader reader = new BufferedReader(new InputStreamReader(inputStream, StandardCharsets.UTF_8))) {
      return reader.lines().collect(Collectors.joining("\n"));
    } catch (IOException e) {
      throw new RuntimeException("Error reading file: " + fileName, e);
    }
  }

  private transient ListState<GenericRecord> batchState;

  @Override
  public void open(Configuration parameters) throws Exception {
    ListStateDescriptor<GenericRecord> descriptor = new ListStateDescriptor<>("batchState", TypeInformation.of(GenericRecord.class));
    batchState = getRuntimeContext().getListState(descriptor);
    batchStartTime = System.currentTimeMillis();
    LOGGER.info("BatchProcessor initialized. Batch timeout set to " + TIMEOUT_LIMIT_MS + " ms");
  }

  public void flatMap(GenericRecord record, Collector<GenericRecord> out) throws Exception {

    if (LOGGER.isLoggable(Level.FINE)) {
      LOGGER.fine("Received record: " + record);
    }
    batchBuffer.add(record);

    if (LOGGER.isLoggable(Level.FINE)) {
      LOGGER.fine("Current batch size: " + batchBuffer.size());
    }
    long currentTime = System.currentTimeMillis();

    if (batchBuffer.size() >= BATCH_SIZE_LIMIT || (currentTime - batchStartTime) >= TIMEOUT_LIMIT_MS) {
      LOGGER.info("Processing batch of size: " + batchBuffer.size());
      List<GenericRecord> enrichedBatch = enrichBatch(batchBuffer);
      LOGGER.info("Enriched batch size: " + enrichedBatch.size());
      if (!enrichedBatch.isEmpty()) {
        for (GenericRecord enrichedRecord : enrichedBatch) {
          if (LOGGER.isLoggable(Level.FINER)) {
            LOGGER.finer("Emitting enriched record with id: " + enrichedRecord.get("id"));
          }
          out.collect(enrichedRecord);
        }
      }
      clearBatch(currentTime);
    }
  }

  private void clearBatch(long currentTime) {
    batchBuffer.clear();
    awbCodes.clear();
    shipmentIds.clear();
    orderIds.clear();
    awbIds.clear();
    batchStartTime = currentTime;
    LOGGER.info("Batch processed and cleared. Ready for next batch.");
  }

  private List<GenericRecord> enrichBatch(List<GenericRecord> batch) {
    List<GenericRecord> enrichedBatch = new ArrayList<>();
    for (GenericRecord record : batch) {
      GenericRecord valueRecord;
      if (LOGGER.isLoggable(Level.FINE)) {
        LOGGER.fine("Processing record for enrichment: " + record);
      }
      String operation = record.get("op").toString();
      Long tsMsKafka = (Long)record.get("ts_ms");
      Long tsMsSystem = System.currentTimeMillis();

      if ("d".equals(operation)) {
        valueRecord = (GenericRecord)record.get("before");
      } else if ("u".equals(operation) || "c".equals(operation)) {
        valueRecord = (GenericRecord)record.get("after");
      } else {
        LOGGER.warning("Unknown operation: " + operation);
        continue;
      }
      if (valueRecord == null) {
        LOGGER.warning("Value record is null for operation: " + operation);
        continue;
      }

      Map<String, Object> finalJson = new HashMap<>();
      valueRecord.getSchema().getFields().stream().filter(field2 -> FieldConstants.SHIPMENT_TOPIC_FIELDS.contains(field2.name())).forEach(field2 -> {
        String fieldName = "s_" + field2.name();
        Object fieldValue = valueRecord.get(field2.name());
        if (fieldValue instanceof Utf8) {
          fieldValue = fieldValue.toString();
        } else if (fieldValue instanceof BigDecimal) {
          fieldValue = AvroBigDecimalUtil.serializeBigDecimal((BigDecimal)fieldValue, outputSchema, fieldName);
        }
        finalJson.put(fieldName, fieldValue);
      });


      Long orderId = (Long) valueRecord.get("order_id");
      String awbCode = valueRecord.get("awb") != null ? valueRecord.get("awb").toString() : null;
      Long shipmentId = (Long) valueRecord.get("id");

      awbCodes.add(awbCode);
      orderIds.add(orderId);
      shipmentIds.add(shipmentId);


      LOGGER.info("Fetching AWB details...");
      Map<String, Object> awbDetails = MysqlQueryUtil.queryWithPrefix("awbs", List.of("awb_code", "shipment_id"), List.of(awbCodes, shipmentIds), "a_", FieldConstants.AWBS_TABLE_FIELDS);
      LOGGER.info("AWB details fetched: " + awbDetails);

      LOGGER.info("Fetching Order details...");
      Map<String, Object> orderDetails = MysqlQueryUtil.queryWithPrefix("orders", List.of("id"), List.of(orderIds), "o_", FieldConstants.ORDERS_TABLE_FIELDS);
      LOGGER.info("Order details fetched: " + orderDetails);


      Long awbId = (Long) awbDetails.get("a_id");
      awbIds.add(awbId);

      LOGGER.info("Fetching AWB Rates details...");
      Map<String, Object> awbRatesDetails = MysqlQueryUtil.queryWithPrefix("awb_rates", List.of("awb_id"), List.of(awbIds), "ar_", FieldConstants.AWB_RATES_TABLE_FIELDS);
      LOGGER.info("AWB Rates details fetched: " + awbRatesDetails);

      awbDetails.replaceAll((key, value) -> AvroBigDecimalUtil.processMySQLData(value, key, outputSchema));
      orderDetails.replaceAll((key, value) -> AvroBigDecimalUtil.processMySQLData(value, key, outputSchema));
      awbRatesDetails.replaceAll((key, value) -> AvroBigDecimalUtil.processMySQLData(value, key, outputSchema));

      // Add AWB and Order details to finalJson
      finalJson.putAll(awbDetails);
      finalJson.putAll(orderDetails);
      finalJson.putAll(awbRatesDetails);

      long currentTimestamp = System.currentTimeMillis();
      String currentTimestampStr = Instant.ofEpochMilli(currentTimestamp).atZone(ZoneId.systemDefault()).toString();
      finalJson.put("op", operation);
      finalJson.put("ts_ms_kafka", tsMsKafka);
      finalJson.put("ts_ms_system", tsMsSystem);


      GenericRecord enrichedRecord = new GenericData.Record(outputSchema);
      for (Map.Entry<String, Object> entry : finalJson.entrySet()) {
        if (outputSchema.getField(entry.getKey()) != null) {
          enrichedRecord.put(entry.getKey(), entry.getValue());
        } else {
          LOGGER.warning("Field not in schema, skipping: " + entry.getKey());
        }
      }
      enrichedBatch.add(enrichedRecord);
    }
    LOGGER.info("Batch enrichment completed. Total enriched records: " + enrichedBatch.size());
    if (LOGGER.isLoggable(Level.FINER)) {
      LOGGER.finer("Enriched batch details: " + enrichedBatch);
    }
    return enrichedBatch;
  }
}