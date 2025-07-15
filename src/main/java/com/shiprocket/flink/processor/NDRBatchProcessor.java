package com.shiprocket.flink.processor;

import com.shiprocket.flink.config.AppConfig;
import com.shiprocket.flink.util.AvroBigDecimalUtil;
import com.shiprocket.flink.util.OptimizedNDRQueryUtil;
import com.shiprocket.flink.util.SchemaUtil;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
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

import java.util.stream.Collectors;

import static com.shiprocket.flink.constants.StaticData.getNDROutputSchema;

/**
 * Batch processor for NDR data processing using Single Connection approach
 * Enhanced with record uniqueness checks to prevent duplicate processing
 */
public class NDRBatchProcessor extends KeyedProcessFunction<Long, GenericRecord, GenericRecord> {
    private static final Logger LOGGER = LoggerFactory.getLogger(NDRBatchProcessor.class.getName());

    private static final int BATCH_SIZE_LIMIT = AppConfig.getNDRBatchSizeLimit();
    private static final long TIMEOUT_LIMIT_MS = AppConfig.getNDRBatchTimeoutMs();

    private long batchStartTime;
    private long batchNumber = 0;
    private final List<GenericRecord> batchBuffer = new ArrayList<>();
    private static final int MAX_FALLBACK_RETRIES = AppConfig.getNDRMaxFallbackRetries();

    public static final OutputTag<GenericRecord> mainOutput = new OutputTag<GenericRecord>("main", new GenericRecordAvroTypeInfo(getNDROutputSchema())) {};
    public static final OutputTag<GenericRecord> fallOutput = new OutputTag<GenericRecord>("fallback", new GenericRecordAvroTypeInfo(SchemaUtil.getNDRFallbackSchema())) {};

    private transient ListState<GenericRecord> batchState;
    private boolean useFallback = false;

    public NDRBatchProcessor() {
    }

    public NDRBatchProcessor(boolean useFallback) {
        this.useFallback = useFallback;
    }

    @Override
    public void open(Configuration parameters) throws Exception {
        ListStateDescriptor<GenericRecord> descriptor = new ListStateDescriptor<>("ndrBatchState", TypeInformation.of(GenericRecord.class));
        batchState = getRuntimeContext().getListState(descriptor);
        
        batchStartTime = System.currentTimeMillis();
        LOGGER.info("NDR BatchProcessor initialized with Single Connection approach and uniqueness tracking.");
    }

    private void clearBatch() {
        LOGGER.info("Clearing NDR batch of size {}", batchBuffer.size());
        batchBuffer.clear();
        batchStartTime = System.currentTimeMillis();
    }

    /**
     * Extract NDR ID from record with proper field checking
     */
    private Long extractNdrId(GenericRecord record) {
        String operation = record.get("op").toString();
        GenericRecord valueRecord = "d".equals(operation) ?
            (GenericRecord) record.get("before") : (GenericRecord) record.get("after");

        if (valueRecord == null) {
            return null;
        }

        // Try ndr_id field first (NDR-specific)
        if (valueRecord.get("ndr_id") != null) {
            return (Long) valueRecord.get("ndr_id");
        }
        
        // Try id field as fallback
        if (valueRecord.get("id") != null) {
            return (Long) valueRecord.get("id");
        }
        
        // Track problematic record - no NDR ID found
        LOGGER.warn("PROBLEMATIC RECORD - Could not extract NDR ID from record. Available fields: {}", 
                    valueRecord.getSchema().getFields().stream()
                        .map(field -> field.name())
                        .collect(Collectors.toList()));
        return null;
    }

    private List<GenericRecord> enrichBatch(KeyedProcessFunction<Long, GenericRecord, GenericRecord>.Context ctx, List<GenericRecord> batch)
        throws SQLException {
        List<GenericRecord> enrichedBatch = new ArrayList<>();
        Schema outputSchema = getNDROutputSchema();

        // Maintain a map of NDR ID to Kafka GenericRecord
        Map<Long, GenericRecord> ndrIdToRecord = new HashMap<>();
        Set<Long> enrichmentNdrIds = new HashSet<>();
        Set<Long> deletedNdrIds = new HashSet<>();

        // Classify records into delete and non-delete with deduplication
        for (GenericRecord record : batch) {
            String operation = record.get("op").toString();
            GenericRecord valueRecord = "d".equals(operation) ?
                (GenericRecord) record.get("before") : (GenericRecord) record.get("after");

            if (valueRecord == null) {
                continue;
            }

            // Extract NDR ID from the message
            Long ndrId = extractNdrId(record);
            if (ndrId == null) {
                continue;
            }

            // No need to check for duplicates here since we already filtered in processElement
            // Just add to the appropriate sets
            if ("d".equals(operation)) {
                deletedNdrIds.add(ndrId);
            } else {
                enrichmentNdrIds.add(ndrId);
            }
            ndrIdToRecord.put(ndrId, record);
        }

        enrichmentNdrIds.removeAll(deletedNdrIds);

        LOGGER.info("NDR Ids in batch size {}. Unique Deleted Ids: {}, Enrichment Ids Size: {}", 
            batch.size(), deletedNdrIds.size(), enrichmentNdrIds.size());
        
        // Add debugging to see what NDR IDs we're processing
        if (!enrichmentNdrIds.isEmpty()) {
            LOGGER.info("Processing {} unique NDR IDs for enrichment", enrichmentNdrIds.size());
        } else {
            LOGGER.warn("PROBLEMATIC BATCH - No enrichment NDR IDs found in batch size: {}", batch.size());
        }

        // Use Optimized Single Query approach for database enrichment with NDR IDs
        Map<Long, Map<String, Object>> dbResults = OptimizedNDRQueryUtil.getEnrichedNdrData(enrichmentNdrIds, useFallback);
        
        // Track NDR IDs that didn't get database enrichment
        Set<Long> missingDbResults = new HashSet<>(enrichmentNdrIds);
        missingDbResults.removeAll(dbResults.keySet());
        if (!missingDbResults.isEmpty()) {
            LOGGER.warn("PROBLEMATIC NDR IDs - No database enrichment found for {} NDR IDs: {}", 
                       missingDbResults.size(), missingDbResults.stream().limit(5).collect(Collectors.toList()));
        }

        long processStartTime = System.currentTimeMillis();

        addEnrichNDRs(ctx, enrichmentNdrIds, dbResults, ndrIdToRecord, outputSchema, this.useFallback);
        addDeletedRecords(ctx, deletedNdrIds, ndrIdToRecord, outputSchema, enrichedBatch);

        LOGGER.info("Time taken to Generate NDR Avro Fields: {}", System.currentTimeMillis() - processStartTime);

        // Log summary of problematic NDR IDs for this batch
        if (!missingDbResults.isEmpty()) {
            LOGGER.info("BATCH SUMMARY - Processed {} NDR IDs, {} had database enrichment, {} missing DB records", 
                       enrichmentNdrIds.size(), dbResults.size(), missingDbResults.size());
        }

        return enrichedBatch;
    }

    private static void addEnrichNDRs(KeyedProcessFunction<Long, GenericRecord, GenericRecord>.Context ctx, 
        Set<Long> enrichmentNdrIds, Map<Long, Map<String, Object>> dbResults,
        Map<Long, GenericRecord> ndrIdToRecord, Schema outputSchema, boolean useFallback) {
        Schema fallbackSchema = SchemaUtil.getNDRFallbackSchema();
        long currentTimeK = System.currentTimeMillis();

        for (Long ndrId : enrichmentNdrIds) {
            // Get the enriched data for this NDR ID
            Map<String, Object> dbRecord = dbResults.get(ndrId);
            GenericRecord kafkaRecord = ndrIdToRecord.get(ndrId);
            String operation = kafkaRecord.get("op").toString();
            Long tsMsKafka = (Long) kafkaRecord.get("ts_ms");

            if (dbRecord == null) {
                LOGGER.warn("PROBLEMATIC NDR ID - No database record found for NDR ID: {}, creating fallback record", ndrId);
                GenericRecord fallbackRecord = getFallbackRecord(ndrId, kafkaRecord, fallbackSchema, operation, tsMsKafka, useFallback);
                if (fallbackRecord == null) {
                    LOGGER.warn("PROBLEMATIC NDR ID - Failed to create fallback record for NDR ID: {}", ndrId);
                    continue;
                }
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
                finalRecord.put("ts_ms_source_kafka", tsMsKafka);
                finalRecord.put("ts_ms_merged_kafka", currentTimeK);
                ctx.output(mainOutput, finalRecord);
            }
        }
    }

    private static @Nullable GenericRecord getFallbackRecord(Long ndrId, GenericRecord kafkaRecord,
        Schema fallbackSchema, String operation, Long tsMsKafka, boolean useFallback) {
        GenericRecord valueRecord = (GenericRecord) kafkaRecord.get("after");

        // Get existing retry counter if present
        int currentRetryCount = 1;
        if (kafkaRecord.hasField("custom")) {
            GenericRecord existingCustom = (GenericRecord) kafkaRecord.get("custom");
            if (existingCustom != null && existingCustom.get("fallbackRetryCounter") != null) {
                currentRetryCount = (Integer) existingCustom.get("fallbackRetryCounter") + 1;

                // If max retries reached, log and skip
                if (currentRetryCount > MAX_FALLBACK_RETRIES) {
                    LOGGER.warn("PROBLEMATIC NDR ID - Max retries ({}) reached for NDR ID: {}. Dropping record.",
                        MAX_FALLBACK_RETRIES, ndrId);
                    return null;
                }
            }
        }

        GenericRecord fallbackRecord = new GenericData.Record(fallbackSchema);

        // Create custom record according to schema
        Schema customSchema = fallbackSchema.getField("custom").schema().getTypes().get(1);
        GenericRecord customRecord = new GenericData.Record(customSchema);
        customRecord.put("flag", "NO_DB_RECORD");
        customRecord.put("fallbackRetryCounter", currentRetryCount);
        customRecord.put("ndrId", ndrId); // Use ndrId

        fallbackRecord.put("custom", customRecord);
        fallbackRecord.put("op", operation);
        fallbackRecord.put("ts_ms_source_kafka", tsMsKafka);
        fallbackRecord.put("ts_ms_merged_kafka", System.currentTimeMillis());

        return fallbackRecord;
    }

    private static void addDeletedRecords(KeyedProcessFunction<Long, GenericRecord, GenericRecord>.Context ctx, 
        Set<Long> deleteOnlyNdrIds, Map<Long, GenericRecord> ndrIdToRecord, Schema outputSchema,
        List<GenericRecord> enrichedBatch) {
        for (Long ndrId : deleteOnlyNdrIds) {
            GenericRecord kafkaRecord = ndrIdToRecord.get(ndrId);
            String operation = kafkaRecord.get("op").toString();
            Long tsMsKafka = (Long) kafkaRecord.get("ts_ms");

            GenericRecord finalRecord = new GenericData.Record(outputSchema);
            finalRecord.put("ndr_id", ndrId); // Use ndr_id as the main field
            finalRecord.put("op", operation);
            finalRecord.put("ts_ms_source_kafka", tsMsKafka);
            finalRecord.put("ts_ms_merged_kafka", System.currentTimeMillis());
            enrichedBatch.add(finalRecord);
        }
    }

    @Override
    public void processElement(GenericRecord record, KeyedProcessFunction<Long, GenericRecord, GenericRecord>.Context ctx,
        Collector<GenericRecord> out) throws Exception {
        try {
            // Add debugging to see what records we're processing
            Long ndrId = extractNdrId(record);
            if (ndrId == null) {
                LOGGER.warn("PROBLEMATIC RECORD - Could not extract NDR ID from record");
            }
            
            batchBuffer.add(record);

            long currentTime = System.currentTimeMillis();
            boolean shouldProcess = batchBuffer.size() >= BATCH_SIZE_LIMIT || 
                                  (currentTime - batchStartTime) >= TIMEOUT_LIMIT_MS;

            if (shouldProcess) {
                batchNumber++;
                LOGGER.info("Processing NDR batch #{} with {} records", batchNumber, batchBuffer.size());

                List<GenericRecord> enrichedBatch = enrichBatch(ctx, batchBuffer);
                enrichedBatch.forEach(out::collect);

                clearBatch();
            }
        } catch (Exception e) {
            LOGGER.error("Error processing NDR record: {}", ExceptionUtils.getStackTrace(e));
            throw e;
        }
    }

    @Override
    public void onTimer(long timestamp, KeyedProcessFunction<Long, GenericRecord, GenericRecord>.OnTimerContext ctx,
        Collector<GenericRecord> out) throws Exception {
        if (!batchBuffer.isEmpty()) {
            LOGGER.info("Timer triggered for NDR batch with {} records", batchBuffer.size());
            List<GenericRecord> enrichedBatch = enrichBatch(ctx, batchBuffer);
            enrichedBatch.forEach(out::collect);
            clearBatch();
        }
    }
} 