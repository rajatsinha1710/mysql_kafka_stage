package com.shiprocket.flink.util;

import java.time.*;
import java.time.format.DateTimeFormatter;
import org.apache.avro.generic.GenericRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class StreamFilterUtils {

  private static final Logger LOGGER = LoggerFactory.getLogger(StreamFilterUtils.class.getName());
  private static final ZoneId IST_ZONE = ZoneId.of("Asia/Kolkata");
  private static final DateTimeFormatter FORMATTER = DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss");

  public static boolean isValidRecentRecord(GenericRecord value) {
    Object opObj = value.get("op");
    if (opObj == null) return false;

    String operation = opObj.toString();

    // Always allow deletes
    if ("d".equals(operation)) return true;

    GenericRecord after = (GenericRecord) value.get("after");
    if (after == null) return false;

    Object createdAtObj = after.get("created_at");
    if (createdAtObj == null) return false;

    try {
      String createdAtStr = createdAtObj.toString().replace("Z", ""); // remove misleading 'Z'
      LocalDateTime istTime = LocalDateTime.parse(createdAtStr, FORMATTER);
      ZonedDateTime createdAtIST = istTime.atZone(IST_ZONE);
      ZonedDateTime threshold = ZonedDateTime.now(IST_ZONE).minusDays(30);

      boolean isRecent = createdAtIST.isAfter(threshold);
      if (!isRecent) {
        LOGGER.warn("Record too old. ID = {}, created_at = {}", after.get("id"), createdAtStr);
      }

      return isRecent;

    } catch (Exception e) {
      LOGGER.error("Failed to parse created_at: {}", createdAtObj, e);
      return false;
    }
  }
}