package com.shiprocket.flink.util;

import static com.shiprocket.flink.constants.AppConstants.*;
import java.time.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public final class DateTimeUtils {
    private static final Logger LOGGER = LoggerFactory.getLogger(DateTimeUtils.class);
    
    private DateTimeUtils() {}

    public static String formatDateTime(String dateTime) {
        // Handle ISO format with T and Z: "2024-12-19T15:30:45.123Z"
        // Convert to: "2024-12-19 15:30:45"
        String formatted = dateTime.replace("T", " ").replace("Z", "");
        
        // Remove milliseconds if present (everything after the dot)
        if (formatted.contains(".")) {
            formatted = formatted.substring(0, formatted.indexOf("."));
        }
        
        // Ensure we have the correct format: "yyyy-MM-dd HH:mm:ss"
        if (formatted.length() > 19) {
            formatted = formatted.substring(0, 19);
        }
        
        // Removed debug logging for production performance
        return formatted;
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
