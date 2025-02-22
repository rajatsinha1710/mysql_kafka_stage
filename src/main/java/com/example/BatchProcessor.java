package com.example;

import java.io.File;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.Arrays;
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

  private static final int BATCH_SIZE_LIMIT = 10;
  private static final long TIMEOUT_LIMIT_MS = 2000;

  private static Schema outputSchema;

  static {
    try {
      LOGGER.info("Loading output Avro schema from external file...");
      File outputSchemaFile = new File("/Users/rajatsinha/Desktop/mysql_kafka_stage/mysql_kafka_stage/src/main/resources/outputSchema1.avsc");
      String outputSchemaString = new String(Files.readAllBytes(outputSchemaFile.toPath()), StandardCharsets.UTF_8);
      outputSchema = new Schema.Parser().parse(outputSchemaString);
      LOGGER.info("Output Avro schema loaded successfully.");
    } catch (Exception e) {
      throw new RuntimeException("Failed to load Avro schema", e);
    }
  }

  private transient ListState<GenericRecord> batchState;
  private final List<GenericRecord> batchBuffer = new ArrayList<>();
  private final List<Object> awbCodes = new ArrayList<>();
  private final List<Object> shipmentIds = new ArrayList<>();
  private final List<Object> orderIds = new ArrayList<>();
  private final List<Object> awbIds = new ArrayList<>();
  private long batchStartTime;

  @Override
  public void open(Configuration parameters) throws Exception {
    ListStateDescriptor<GenericRecord> descriptor = new ListStateDescriptor<>("batchState", TypeInformation.of(GenericRecord.class));
    batchState = getRuntimeContext().getListState(descriptor);
    batchStartTime = System.currentTimeMillis();
    LOGGER.info("BatchProcessor initialized. Batch timeout set to " + TIMEOUT_LIMIT_MS + " ms");
  }

  public void flatMap(GenericRecord record, Collector<GenericRecord> out) throws Exception {
    LOGGER.info("Received record: " + record);
    batchBuffer.add(record);
    LOGGER.info("Current batch size: " + batchBuffer.size());
    long currentTime = System.currentTimeMillis();

    if (batchBuffer.size() >= BATCH_SIZE_LIMIT || (currentTime - batchStartTime) >= TIMEOUT_LIMIT_MS) {
      LOGGER.info("Processing batch of size: " + batchBuffer.size());
      List<GenericRecord> enrichedBatch = enrichBatch(batchBuffer);
      LOGGER.info("Enriched batch size: " + enrichedBatch.size());
      if (!enrichedBatch.isEmpty()) {
        for (GenericRecord enrichedRecord : enrichedBatch) {
          out.collect(enrichedRecord);
        }
      }
      batchBuffer.clear();
      awbCodes.clear();
      shipmentIds.clear();
      awbIds.clear();
      orderIds.clear();
      batchStartTime = currentTime;
      LOGGER.info("Batch processed and cleared. Ready for next batch.");
    }
  }

  private List<GenericRecord> enrichBatch(List<GenericRecord> batch) {
    List<GenericRecord> enrichedBatch = new ArrayList<>();
    for (GenericRecord record : batch) {
      LOGGER.info("Processing record for enrichment: " + record);
      Map<String, Object> finalJson = new HashMap<>();
      record.getSchema().getFields().stream()
          .filter(field -> field.name().startsWith("after_") && FieldConstants.SHIPMENT_TOPIC_FIELDS.contains(field.name().substring("after_".length())))
          .forEach(field -> {
            String fieldNameWithoutPrefix = field.name().substring("after_".length());
            Object fieldValue = record.get(field.name());

            // Process field value types (e.g., Utf8, BigDecimal)
            if (fieldValue instanceof Utf8) {
              fieldValue = fieldValue.toString();
            } else if (fieldValue instanceof BigDecimal) {
              fieldValue = AvroBigDecimalUtil.serializeBigDecimal((BigDecimal) fieldValue, outputSchema, fieldNameWithoutPrefix);
            }

            finalJson.put(fieldNameWithoutPrefix, fieldValue);
          });

      Long orderId = (Long) record.get("after_order_id");
      String awbCode = record.get("after_awb") != null ? record.get("after_awb").toString() : null;
      Long shipmentId = (Long) record.get("after_id");

      awbCodes.add(awbCode);
      orderIds.add(orderId);
      shipmentIds.add(shipmentId);


      Map<String, Object> awbDetails = MysqlQueryUtil.queryWithPrefix("awbs", List.of("awb_code", "shipment_id"), List.of(awbCodes, shipmentIds), "awbs_", FieldConstants.AWBS_TABLE_FIELDS);
      Map<String, Object> orderDetails = MysqlQueryUtil.queryWithPrefix("orders", List.of("id"), List.of(orderIds), "orders_", FieldConstants.ORDERS_TABLE_FIELDS);


      Long awbId = (Long) awbDetails.get("awb_id");
      awbIds.add(awbId);

      Map<String, Object> awbRatesDetails = MysqlQueryUtil.queryWithPrefix("awb_rates", List.of("awb_id", "awb_code"), List.of(awbIds, awbCodes), "awbRates_", FieldConstants.AWB_RATES_TABLE_FIELDS);

      awbDetails.replaceAll((key, value) -> AvroBigDecimalUtil.processMySQLData(value, key, outputSchema));
      orderDetails.replaceAll((key, value) -> AvroBigDecimalUtil.processMySQLData(value, key, outputSchema));
      awbRatesDetails.replaceAll((key, value) -> AvroBigDecimalUtil.processMySQLData(value, key, outputSchema));

      // Add AWB and Order details to finalJson
      finalJson.putAll(awbDetails);
      finalJson.putAll(orderDetails);
      finalJson.putAll(awbRatesDetails);

      long currentTimestamp = System.currentTimeMillis();
      String currentTimestampStr = Instant.ofEpochMilli(currentTimestamp).atZone(ZoneId.systemDefault()).toString();
      finalJson.put("created_at", finalJson.getOrDefault("created_at", currentTimestampStr));
      finalJson.put("updated_at", currentTimestampStr);
      finalJson.put("ts_ms", currentTimestamp);

      GenericRecord enrichedRecord = new GenericData.Record(outputSchema);
      finalJson.forEach(enrichedRecord::put);
      enrichedBatch.add(enrichedRecord);
    }
    LOGGER.info("Enriched batch size: " + enrichedBatch.size());
    return enrichedBatch;
  }
}