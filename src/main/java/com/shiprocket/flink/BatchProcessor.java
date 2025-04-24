package com.shiprocket.flink;

import com.shiprocket.flink.constants.FieldConstants;
import com.shiprocket.flink.util.AvroBigDecimalUtil;
import com.shiprocket.flink.util.MysqlQueryUtil;
import java.io.BufferedReader;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.util.Utf8;
import org.apache.commons.lang3.exception.ExceptionUtils;
import org.apache.flink.api.common.functions.RichFlatMapFunction;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.util.Collector;

import java.math.BigDecimal;
import java.util.stream.Collectors;
import java.io.IOException;
import org.slf4j.MDC;

import static com.shiprocket.flink.constants.StaticData.getOutputSchema;


public class BatchProcessor extends RichFlatMapFunction<GenericRecord, GenericRecord> {
  private static final Logger LOGGER = LoggerFactory.getLogger(BatchProcessor.class.getName());

  private static final int BATCH_SIZE_LIMIT = 1000;
  private static final long TIMEOUT_LIMIT_MS = 2000;

  private long batchStartTime;
  private long batchNumber = 0;
  private final List<GenericRecord> batchBuffer = new ArrayList<>();
  private final List<Object> shipmentIds = new ArrayList<>();

  private transient ListState<GenericRecord> batchState;

  @Override
  public void open(Configuration parameters) throws Exception {
    ListStateDescriptor<GenericRecord> descriptor = new ListStateDescriptor<>("batchState", TypeInformation.of(GenericRecord.class));
    batchState = getRuntimeContext().getListState(descriptor);
    batchStartTime = System.currentTimeMillis();
    LOGGER.info("BatchProcessor initialized.");
  }
  //TODO Check what happens if DB call / one batch fails.
  @Override
  public void flatMap(GenericRecord record, Collector<GenericRecord> out) throws Exception {
    long currentTime = System.currentTimeMillis();
    batchBuffer.add(record);
    LOGGER.info("adding record: {},{},{}", record, System.currentTimeMillis(), batchStartTime);
    if (batchBuffer.size() >= BATCH_SIZE_LIMIT || ((System.currentTimeMillis() - batchStartTime) >= TIMEOUT_LIMIT_MS)) {
      long batchProcessingStart = System.currentTimeMillis();
      MDC.put("BATCH-ID", UUID.randomUUID().toString());

      batchNumber++;
      LOGGER.info("---- Processing Batch number " + batchNumber + " of size : " + batchBuffer.size());
      try {
        long enrichmentStart = System.currentTimeMillis();
        List<GenericRecord> enrichedBatch = enrichBatch(batchBuffer);
        LOGGER.info("Enriched records: {}. Time taken: {} ms", enrichedBatch.size() ,(System.currentTimeMillis()
                - enrichmentStart));

        long currentTimeK = System.currentTimeMillis();
        for (GenericRecord enrichedRecord : enrichedBatch) {
          enrichedRecord.put("merged_topic_ts_ms", currentTimeK);
          out.collect(enrichedRecord);
        }

      } catch(Exception ex) {
        LOGGER.error("Error while enriching the batch. Shipment Ids = {}. Error = {}", shipmentIds, ExceptionUtils.getStackTrace(ex));
      } finally{
        clearBatch();
        LOGGER.info("Batch processed in " + (System.currentTimeMillis() - batchProcessingStart) + " ms.");
        MDC.remove("BATCH-ID");
      }
    }
  }

  private void clearBatch() {
    LOGGER.info("Clearing batch of size {}", batchBuffer.size());

    batchBuffer.clear();
    shipmentIds.clear();
    batchStartTime = System.currentTimeMillis();
  }

  private List<GenericRecord> enrichBatch(List<GenericRecord> batch)
      throws SQLException {
    List<GenericRecord> enrichedBatch = new ArrayList<>();
    Schema outputSchema = getOutputSchema();

    // Maintain a map of shipment ID to Kafka GenericRecord
    Map<Long, GenericRecord> shipmentIdToRecord = new HashMap<>();
    List<Long> shipmentIds = new ArrayList<>();

    // Extract shipment IDs from batch and populate shipmentIdToRecord
    for (GenericRecord record : batch) {
      String operation = record.get("op").toString();
      GenericRecord valueRecord = "d".equals(operation) ?
          (GenericRecord) record.get("before") : (GenericRecord) record.get("after");

      if (valueRecord == null) continue;

      // get all shipment ids from batch
      Long shipmentId = (Long) valueRecord.get("id");
      shipmentIds.add(shipmentId);
      shipmentIdToRecord.put(shipmentId, record);
    }

    LOGGER.info("Shipment Ids in batch = " + shipmentIds);

    // Single DB call passing all shipment IDs --- Removed From the Loop
    //TODO DB Call Retries to be added
    Map<Long, Map<String, Object>> dbResults = MysqlQueryUtil.queryForBatchEnrichment(shipmentIds);

    long processStartTime = System.currentTimeMillis();
    // Form outputRecord for each shipment ID by merging DB and Kafka values
    for (Long shipmentId : shipmentIds) {
      Map<String, Object> dbRecord = dbResults.get(shipmentId);
      if (dbRecord == null) continue; // skip if DB has no record

      GenericRecord kafkaRecord = shipmentIdToRecord.get(shipmentId);
      String operation = kafkaRecord.get("op").toString();
      Long tsMsKafka = (Long) kafkaRecord.get("ts_ms");
//      String parentTable = "shipments";
//      Long tsMsSystem = System.currentTimeMillis();

      Map<String, Object> finalJson = new HashMap<>(dbRecord);
      finalJson.put("op", operation);
      finalJson.put("ts_ms_kafka", tsMsKafka);
//      finalJson.put("source", parentTable);
//      finalJson.put("ts_ms_system", tsMsSystem);

      // Handle Avro-specific conversions (BigDecimal, etc.)
      finalJson.replaceAll((key, value) -> AvroBigDecimalUtil.processMySQLData(value, key, outputSchema));

      GenericRecord enrichedRecord = new GenericData.Record(outputSchema);
      finalJson.forEach((key, value) -> {
        if (outputSchema.getField(key) != null) enrichedRecord.put(key, value);
      });

      enrichedBatch.add(enrichedRecord);
    }
    LOGGER.info("Time taken to Generate Avro Fields: {}", System.currentTimeMillis() - processStartTime);

    return enrichedBatch;
  }


}
