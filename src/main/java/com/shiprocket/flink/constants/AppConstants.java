package com.shiprocket.flink.constants;

import java.time.ZoneId;
import java.time.format.DateTimeFormatter;

public final class AppConstants {
    private AppConstants() {} // Prevent instantiation

    // DateTime Constants
    public static final ZoneId IST_ZONE = ZoneId.of("Asia/Kolkata");
    public static final DateTimeFormatter HUMAN_FORMATTER = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");
    public static final DateTimeFormatter ISO_FORMATTER = DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss");
    
    // Batch Processing Constants
    public static final int BATCH_SIZE_LIMIT = 1000;
    public static final long BATCH_TIMEOUT_MS = 2000;
    public static final int RECORD_AGE_LIMIT_DAYS = 30;
    
    // Flag Values
    public static final String NO_DB_RECORD_FLAG = "NO_DB_RECORD";
    
    // Record Operation Types
    public static final String DELETE_OPERATION = "d";
}
