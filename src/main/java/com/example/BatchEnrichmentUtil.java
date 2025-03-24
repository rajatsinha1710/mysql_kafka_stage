package com.example;

import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.util.Utf8;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.ZoneId;
import java.util.*;
import java.util.logging.Logger;

public class BatchEnrichmentUtil {
  private static final Logger LOGGER = Logger.getLogger(BatchEnrichmentUtil.class.getName());

  public static List<GenericRecord> enrichBatch(List<GenericRecord> batch, Schema outputSchema) {
    List<GenericRecord> enrichedBatch = new ArrayList<>();

    List<Object> awbCodes = new ArrayList<>();
    List<Object> shipmentIds = new ArrayList<>();
    List<Object> orderIds = new ArrayList<>();
    List<Object> awbIds = new ArrayList<>();

    for (GenericRecord record : batch) {
      GenericRecord valueRecord;
      String operation = record.get("op").toString();
      Long tsMsKafka = (Long) record.get("ts_ms");
      Long tsMsSystem = System.currentTimeMillis();

      if ("d".equals(operation)) {
        valueRecord = (GenericRecord) record.get("before");
      } else if ("u".equals(operation) || "c".equals(operation)) {
        valueRecord = (GenericRecord) record.get("after");
      } else {
        LOGGER.warning("Unknown operation: " + operation);
        continue;
      }

      if (valueRecord == null) {
        LOGGER.warning("Value record is null for operation: " + operation);
        continue;
      }

      Map<String, Object> finalJson = new HashMap<>();
      FieldConstants.SHIPMENT_TOPIC_FIELDS.forEach(field -> {
        Object fieldValue = valueRecord.get(field);
        if (fieldValue instanceof Utf8) {
          fieldValue = fieldValue.toString();
        } else if (fieldValue instanceof BigDecimal) {
          fieldValue = AvroBigDecimalUtil.serializeBigDecimal((BigDecimal) fieldValue, outputSchema, "s_" + field);
        }
        finalJson.put("s_" + field, fieldValue);
      });

      Long orderId = (Long) valueRecord.get("order_id");
      String awbCode = valueRecord.get("awb") != null ? valueRecord.get("awb").toString() : null;
      Long shipmentId = (Long) valueRecord.get("id");

      awbCodes.add(awbCode);
      orderIds.add(orderId);
      shipmentIds.add(shipmentId);

      Map<String, Object> awbDetails = MysqlQueryUtil.queryWithPrefix("awbs", List.of("awb_code", "shipment_id"), List.of(awbCodes, shipmentIds), "a_", FieldConstants.AWBS_TABLE_FIELDS);
      Map<String, Object> orderDetails = MysqlQueryUtil.queryWithPrefix("orders", List.of("id"), List.of(orderIds), "o_", FieldConstants.ORDERS_TABLE_FIELDS);

      Long awbId = (Long) awbDetails.get("a_id");
      awbIds.add(awbId);

      Map<String, Object> awbRatesDetails = MysqlQueryUtil.queryWithPrefix("awb_rates", List.of("awb_id"), List.of(awbIds), "ar_", FieldConstants.AWB_RATES_TABLE_FIELDS);

      awbDetails.replaceAll((key, value) -> AvroBigDecimalUtil.processMySQLData(value, key, outputSchema));
      orderDetails.replaceAll((key, value) -> AvroBigDecimalUtil.processMySQLData(value, key, outputSchema));
      awbRatesDetails.replaceAll((key, value) -> AvroBigDecimalUtil.processMySQLData(value, key, outputSchema));

      finalJson.putAll(awbDetails);
      finalJson.putAll(orderDetails);
      finalJson.putAll(awbRatesDetails);
      finalJson.put("op", operation);
      finalJson.put("ts_ms_kafka", tsMsKafka);
      finalJson.put("ts_ms_system", tsMsSystem);

      GenericRecord enrichedRecord = new GenericData.Record(outputSchema);
      finalJson.forEach((k, v) -> {
        if (outputSchema.getField(k) != null) {
          enrichedRecord.put(k, v);
        }
      });

      enrichedBatch.add(enrichedRecord);
    }
    LOGGER.info("Batch enrichment completed. Total enriched records: " + enrichedBatch.size());
    return enrichedBatch;
  }
}
