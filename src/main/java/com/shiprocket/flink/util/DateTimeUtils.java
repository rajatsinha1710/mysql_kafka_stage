package com.shiprocket.flink.util;

import static com.shiprocket.flink.constants.AppConstants.*;
import java.time.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public final class DateTimeUtils {
    private static final Logger LOGGER = LoggerFactory.getLogger(DateTimeUtils.class);
    
    private DateTimeUtils() {}

    public static String formatDateTime(String dateTime) {
        return dateTime.replace("T", " ").replace("Z", "");
    }

    public static long getEpochMillis(String dateTimeStr) {
        try {
            LocalDateTime ldt = LocalDateTime.parse(dateTimeStr, HUMAN_FORMATTER);
            return ldt.atZone(IST_ZONE).toInstant().toEpochMilli();
        } catch (Exception e) {
            LOGGER.error("Failed to parse datetime: {}", dateTimeStr, e);
            return -1;
        }
    }

    public static boolean isRecent(String dateTimeStr) {
        try {
            LocalDateTime dateTime = LocalDateTime.parse(dateTimeStr, HUMAN_FORMATTER);
            ZonedDateTime createdAt = dateTime.atZone(IST_ZONE);
            ZonedDateTime threshold = ZonedDateTime.now(IST_ZONE).minusDays(RECORD_AGE_LIMIT_DAYS);
            return createdAt.isAfter(threshold);
        } catch (Exception e) {
            LOGGER.error("Date validation failed for: {}", dateTimeStr, e);
            return false;
        }
    }
}
