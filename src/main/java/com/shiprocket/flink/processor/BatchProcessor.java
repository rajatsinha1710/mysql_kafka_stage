package com.shiprocket.flink.processor;

import com.shiprocket.flink.constants.AppConstants;
import com.shiprocket.flink.stream.DataStream;
import com.shiprocket.flink.util.AvroBigDecimalUtil;
import com.shiprocket.flink.util.MysqlQueryUtil;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import org.apache.flink.formats.avro.typeutils.GenericRecordAvroTypeInfo;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.OutputTag;
import org.jetbrains.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.apache.commons.lang3.exception.ExceptionUtils;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.util.Collector;

import org.slf4j.MDC;


import static com.shiprocket.flink.constants.StaticData.getOutputSchema;
import static com.shiprocket.flink.util.DateTimeUtils.formatDateTime;


public class BatchProcessor extends KeyedProcessFunction<Long, GenericRecord, GenericRecord> {
  private static final Logger LOGGER = LoggerFactory.getLogger(BatchProcessor.class.getName());

  private static final int BATCH_SIZE_LIMIT = AppConstants.BATCH_SIZE_LIMIT;
  private static final long TIMEOUT_LIMIT_MS = AppConstants.BATCH_TIMEOUT_MS;

  private long batchStartTime;
  private long batchNumber = 0;
  private final List<GenericRecord> batchBuffer = new ArrayList<>();
  private final List<Object> shipmentIds = new ArrayList<>();
  public static final OutputTag<GenericRecord> mainOutput = new OutputTag<GenericRecord>("main", new GenericRecordAvroTypeInfo(getOutputSchema())) {};
  public static final OutputTag<GenericRecord> fallOutput = new OutputTag<GenericRecord>("fallback", new GenericRecordAvroTypeInfo(DataStream.getFallbackSchema())) {};


  private transient ListState<GenericRecord> batchState;

  private  boolean useFallback = false;

  public BatchProcessor() {

  }

  public BatchProcessor(boolean useFallback) {
    this.useFallback = useFallback;
  }

  @Override
  public void open(Configuration parameters) throws Exception {
    ListStateDescriptor<GenericRecord> descriptor = new ListStateDescriptor<>("batchState", TypeInformation.of(GenericRecord.class));
    batchState = getRuntimeContext().getListState(descriptor);
    batchStartTime = System.currentTimeMillis();
    LOGGER.info("BatchProcessor initialized.");
  }
  /**
  //TODO Check what happens if DB call / one batch fails.
  //@Override
  public void flatMap(GenericRecord record, Collector<GenericRecord> out) throws Exception {
    batchBuffer.add(record);
    LOGGER.info("adding record: {},{},{}", record, System.currentTimeMillis(), batchStartTime);
    if (batchBuffer.size() >= BATCH_SIZE_LIMIT || ((System.currentTimeMillis() - batchStartTime) >= TIMEOUT_LIMIT_MS)) {
      long batchProcessingStart = System.currentTimeMillis();
      MDC.put("BATCH-ID", UUID.randomUUID().toString());

      batchNumber++;
      LOGGER.info("---- Processing Batch number " + batchNumber + " of size : " + batchBuffer.size());
      try {
        long enrichmentStart = System.currentTimeMillis();
        List<GenericRecord> enrichedBatch = enrichBatch(ctx, batchBuffer);
        LOGGER.info("Enriched records: {}. Time taken: {} ms", enrichedBatch.size() ,(System.currentTimeMillis()
            - enrichmentStart));

                for (GenericRecord enrichedRecord : enrichedBatch) {
                    out.collect(enrichedRecord);
        }

      } catch(Exception ex) {
        LOGGER.error("Error while enriching the batch. Shipment Ids = {}. Error = {}", shipmentIds, ExceptionUtils.getStackTrace(ex));
      } finally {
        clearBatch();
        LOGGER.info("Batch processed in " + (System.currentTimeMillis() - batchProcessingStart) + " ms.");
        MDC.remove("BATCH-ID");
      }
    }
  }
**/
  private void clearBatch() {
    LOGGER.info("Clearing batch of size {}", batchBuffer.size());

    batchBuffer.clear();
    shipmentIds.clear();
    batchStartTime = System.currentTimeMillis();
  }

  private List<GenericRecord> enrichBatch(KeyedProcessFunction<Long, GenericRecord, GenericRecord>.Context ctx, List<GenericRecord> batch)
      throws SQLException {
    List<GenericRecord> enrichedBatch = new ArrayList<>();
    Schema outputSchema = getOutputSchema();

    // Maintain a map of shipment ID to Kafka GenericRecord
    Map<Long, GenericRecord> shipmentIdToRecord = new HashMap<>();

    Set<Long> enrichmentShipmentIds = new HashSet<>();
    Set<Long> deletedShipmentIds = new HashSet<>();

    // Classify records into delete and non-delete
    for (GenericRecord record : batch) {
      String operation = record.get("op").toString();
      GenericRecord valueRecord = "d".equals(operation) ?
          (GenericRecord) record.get("before") : (GenericRecord) record.get("after");

      if (valueRecord == null) continue;

      Long shipmentId = (Long) valueRecord.get("id");
      if (shipmentId == null) continue;

      if ("d".equals(operation) ) {
        deletedShipmentIds.add(shipmentId);
      } else{
        enrichmentShipmentIds.add(shipmentId);
      }
      shipmentIdToRecord.put(shipmentId, record);
    }

    enrichmentShipmentIds.removeAll(deletedShipmentIds);

    LOGGER.warn("Shipment Ids (with duplicates) in batch size {}. Unique Deleted Ids: {}, Enrichment Ids: {}", batch.size(), deletedShipmentIds, enrichmentShipmentIds);

    // Single DB call passing all shipment IDs --- Removed From the Loop
    Map<Long, Map<String, Object>> dbResults = MysqlQueryUtil.queryForBatchEnrichment(enrichmentShipmentIds, useFallback);

    long processStartTime = System.currentTimeMillis();

    addEnrichShipments(ctx, enrichmentShipmentIds, dbResults, shipmentIdToRecord, outputSchema, enrichedBatch);

    addDeletedRecords(ctx, deletedShipmentIds, shipmentIdToRecord, outputSchema, enrichedBatch);

    LOGGER.info("Time taken to Generate Avro Fields: {}", System.currentTimeMillis() - processStartTime);

    return enrichedBatch;
  }

  private static void addEnrichShipments(KeyedProcessFunction<Long, GenericRecord, GenericRecord>.Context ctx, Set<Long> enrichmentShipmentIds, Map<Long, Map<String, Object>> dbResults,
      Map<Long, GenericRecord> shipmentIdToRecord, Schema outputSchema, List<GenericRecord> enrichedBatch) {
    Schema fallbackSchema = DataStream.getFallbackSchema();
long currentTimeK = System.currentTimeMillis();

    for (Long shipmentId : enrichmentShipmentIds) {
      Map<String, Object> dbRecord = dbResults.get(shipmentId);
      GenericRecord kafkaRecord = shipmentIdToRecord.get(shipmentId);
      String operation = kafkaRecord.get("op").toString();
      Long tsMsKafka = (Long) kafkaRecord.get("ts_ms");

      if (dbRecord == null) {
        GenericRecord fallbackRecord =
            getFallbackRecord(shipmentId, kafkaRecord, fallbackSchema, operation, tsMsKafka);
        if (fallbackRecord == null) {
          continue;
        }
      //  enrichedBatch.add(fallbackRecord);
          ctx.output(fallOutput, fallbackRecord);


      } else {
        GenericRecord finalRecord = new GenericData.Record(outputSchema);
        Map<String, Object> finalJson = new HashMap<>(dbRecord);
                finalJson.replaceAll((key, value) -> AvroBigDecimalUtil.processMySQLData(value, key, outputSchema));
        finalJson.forEach((key, value) -> {
          if (outputSchema.getField(key) != null) {
            finalRecord.put(key, value);
          }
        });
        finalRecord.put("op", operation);
        finalRecord.put("ts_ms_kafka", tsMsKafka);
finalRecord.put("merged_topic_ts_ms", currentTimeK); // Only add for enriched records
       // enrichedBatch.add(finalRecord);
        ctx.output(mainOutput, finalRecord);
      }
    }
  }

  private static @Nullable GenericRecord getFallbackRecord(Long shipmentId, GenericRecord kafkaRecord,
      Schema fallbackSchema, String operation, Long tsMsKafka) {
    GenericRecord valueRecord = (GenericRecord) kafkaRecord.get("after");
    GenericRecord fallbackRecord = new GenericData.Record(fallbackSchema);

    // Create custom record according to schema
    Schema customSchema = fallbackSchema.getField("custom").schema().getTypes().get(1);
    GenericRecord customRecord = new GenericData.Record(customSchema);
    customRecord.put("flag", AppConstants.NO_DB_RECORD_FLAG);
    customRecord.put("fallbackRetryCounter", 1);

    // Set the basic fields
    fallbackRecord.put("op", operation);
    fallbackRecord.put("ts_ms", tsMsKafka);
    fallbackRecord.put("custom", customRecord);

    // Create value record
    boolean isDelete = "d".equals(operation);
    String fieldName = isDelete ? "before" : "after";

    GenericRecord value = createFallbackValue(
        fallbackSchema.getField("before").schema().getTypes().get(1),
        shipmentId,
        valueRecord.get("created_at").toString()
    );

    fallbackRecord.put("before", isDelete ? value : null);
    fallbackRecord.put("after", isDelete ? null : value);
    return fallbackRecord;
  }

  public static GenericRecord createFallbackValue(Schema valueSchema, Long shipmentId, String createdAt) {
    GenericRecord value = new GenericData.Record(valueSchema);
    value.put("id", shipmentId);
    value.put("created_at", formatDateTime(createdAt));
    return value;
  }

  private static void addDeletedRecords(KeyedProcessFunction<Long, GenericRecord, GenericRecord>.Context ctx, Set<Long> deleteOnlyShipmentIds,
      Map<Long, GenericRecord> shipmentIdToRecord, Schema outputSchema,
      List<GenericRecord> enrichedBatch) {
    // Handle delete-only records (no DB call)
    for (Long shipmentId : deleteOnlyShipmentIds) {
      GenericRecord kafkaRecord = shipmentIdToRecord.get(shipmentId);

      if (kafkaRecord == null) continue;

      Long tsMsKafka = (Long) kafkaRecord.get("ts_ms");
      GenericRecord valueRecord =  (GenericRecord) kafkaRecord.get("after");
      String createdAt = valueRecord.get("created_at") !=null ? valueRecord.get("created_at").toString()
          .replace("T", " ").replace("Z", "") : null;

      GenericRecord deleteRecord = new GenericData.Record(outputSchema);
      deleteRecord.put("s_id", shipmentId);
      deleteRecord.put("s_created_at", createdAt);
      deleteRecord.put("op", "d");
      deleteRecord.put("ts_ms_kafka", tsMsKafka);

     // enrichedBatch.add(deleteRecord);
      ctx.output(mainOutput, deleteRecord);
    }
  }

  @Override
  public void processElement(GenericRecord record, KeyedProcessFunction<Long, GenericRecord, GenericRecord>.Context ctx,
      Collector<GenericRecord> out)
      throws Exception {
    batchBuffer.add(record);
    LOGGER.info("adding record: {},{},{}", record, System.currentTimeMillis(), batchStartTime);
    if (batchBuffer.size() >= BATCH_SIZE_LIMIT || ((System.currentTimeMillis() - batchStartTime) >= TIMEOUT_LIMIT_MS)) {
      long batchProcessingStart = System.currentTimeMillis();
      MDC.put("BATCH-ID", UUID.randomUUID().toString());

      batchNumber++;
      LOGGER.info("---- Processing Batch number " + batchNumber + " of size : " + batchBuffer.size());
      try {
        long enrichmentStart = System.currentTimeMillis();
        List<GenericRecord> enrichedBatch = enrichBatch(ctx, batchBuffer);
        LOGGER.info("Enriched records: {}. Time taken: {} ms", enrichedBatch.size() ,(System.currentTimeMillis()
            - enrichmentStart));

        for (GenericRecord enrichedRecord : enrichedBatch) {
          out.collect(enrichedRecord);
        }


      } catch(Exception ex) {
        LOGGER.error("Error while enriching the batch. Shipment Ids = {}. Error = {}", shipmentIds, ExceptionUtils.getStackTrace(ex));
      } finally {
        clearBatch();
        LOGGER.info("Batch processed in " + (System.currentTimeMillis() - batchProcessingStart) + " ms.");
        MDC.remove("BATCH-ID");
      }
    }
  }
}