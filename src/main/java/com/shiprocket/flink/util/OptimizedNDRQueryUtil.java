package com.shiprocket.flink.util;

import com.shiprocket.flink.db.HikariCPManager;
import com.shiprocket.flink.config.AppConfig;
import com.shiprocket.flink.constants.NDRStatusMapping;
import com.google.common.collect.Lists;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.*;
import java.util.*;
import java.util.stream.Collectors;

/**
 * Optimized NDR Query Utility - Single comprehensive SQL query with Java enrichment
 * This approach uses ONE SQL query to fetch ALL required data and processes complex logic in Java
 * Benefits:
 * - Single database round trip
 * - Minimal database load
 * - All complex logic in Java for better performance
 * - Easy to maintain and debug
 * - Multi-database support for different pipelines
 */
public class OptimizedNDRQueryUtil {
    private static final Logger LOGGER = LoggerFactory.getLogger(OptimizedNDRQueryUtil.class);
    
    // Batch size for processing large sets of IDs
    private static final int BATCH_SIZE = 100;
    
    // Pipeline name for NDR
    private static final String NDR_PIPELINE = "ndr";

    /**
     * Main method to get enriched NDR data using single comprehensive query
     * Uses ONE SQL query to fetch ALL data and processes everything in Java
     * Uses ndr_data as the base table
     * Enhanced with automatic fallback support
     */
    public static Map<Long, Map<String, Object>> getEnrichedNdrData(Set<Long> ndrIds, boolean useFallback) throws SQLException {
        if (ndrIds == null || ndrIds.isEmpty()) {
            LOGGER.warn("No NDR IDs provided for enrichment");
            return new HashMap<>();
        }

        // Use retry logic for database operations
        return SimpleDBConnectionHandler.executeWithRetry(() -> {
            // Step 1: Execute single comprehensive query to get ALL data
            Map<Long, List<Map<String, Object>>> rawData = executeComprehensiveQuery(ndrIds);

            if (rawData.isEmpty()) {
                return new HashMap<>();
            }

            // Step 2: Process all complex business logic in Java
            Map<Long, Map<String, Object>> enrichedData = processAllDataInJava(rawData);

            LOGGER.info("Optimized single-query NDR enrichment completed. Found {} enriched records", enrichedData.size());

            return enrichedData;

        }, NDR_PIPELINE, "getEnrichedNdrData", ndrIds);
    }

    /**
     * Execute single comprehensive query to fetch ALL required data
     * This query joins all necessary tables and returns raw data for Java processing
     * Uses ndr_data as the base table
     */
    private static Map<Long, List<Map<String, Object>>> executeComprehensiveQuery(Set<Long> ndrIds) {
        Map<Long, List<Map<String, Object>>> results = new HashMap<>();
        List<List<Long>> batches = createBatches(ndrIds, BATCH_SIZE);
        
        for (List<Long> batch : batches) {
            String ndrIdsList = batch.stream()
                    .map(String::valueOf)
                    .collect(Collectors.joining(","));
            
            // Single comprehensive query that fetches ALL required data
            String comprehensiveQuery = buildComprehensiveQuery(ndrIdsList);
            
            // Execute batch query with retry logic
            try {
                SimpleDBConnectionHandler.executeWithRetry(() -> {
                    try (Connection connection = HikariCPManager.getConnection(NDR_PIPELINE, false);
                         PreparedStatement stmt = connection.prepareStatement(comprehensiveQuery);
                         ResultSet rs = stmt.executeQuery()) {
                        
                        while (rs.next()) {
                            Long ndrId = rs.getLong("ndr_id");
                            Map<String, Object> record = new HashMap<>();
                            
                            // Core NDR data
                            record.put("ndr_id", ndrId);
                            record.put("shipment_id", rs.getLong("shipment_id"));
                            record.put("status", rs.getString("status"));
                            record.put("awb_code", rs.getString("awb_code"));
                            record.put("attempts", rs.getInt("attempts"));
                            record.put("ndr_map_id", rs.getLong("ndr_map_id"));
                            
                            // NDR History data
                            record.put("nh_id", rs.getLong("nh_id"));
                            record.put("attempt", rs.getInt("attempt"));
                            record.put("ndr_raised_at", rs.getTimestamp("ndr_raised_at"));
                            record.put("action_by", rs.getInt("action_by"));
                            record.put("action", rs.getString("action"));
                            record.put("action_created_at", rs.getTimestamp("action_created_at"));
                            record.put("source", rs.getString("source"));
                            record.put("latest_shiprocket_status_id", rs.getString("latest_shiprocket_status_id"));
                            
                            // Shipment data
                            record.put("shipments_status", rs.getString("shipments_status"));
                            record.put("awb_assign_date", rs.getTimestamp("awb_assign_date"));
                            record.put("sr_courier_id", rs.getLong("sr_courier_id"));
                            record.put("courier", rs.getString("courier"));
                            record.put("company_id", rs.getLong("company_id"));
                            record.put("shipped_date", rs.getTimestamp("shipped_date"));
                            record.put("order_id", rs.getLong("order_id"));
                            record.put("shipment_awb", rs.getString("shipment_awb"));
                            
                            // Order data
                            record.put("payment_method", rs.getInt("payment_method"));
                            
                            // Courier data
                            record.put("mode", rs.getString("mode"));
                            
                            // AWB Rates data
                            record.put("zone", rs.getString("zone"));
                            
                            results.computeIfAbsent(ndrId, k -> new ArrayList<>()).add(record);
                        }
                    } catch (SQLException e) {
                        LOGGER.error("Error executing batch query for NDR IDs {}: {}", batch, e.getMessage());
                        throw new RuntimeException(e);
                    }
                    return null;
                }, NDR_PIPELINE, "executeBatchQuery", batch);
            } catch (SQLException e) {
                LOGGER.error("Error in batch processing for NDR IDs {}: {}", batch, e.getMessage());
                throw new RuntimeException(e);
            }
        }
        
        return results;
    }

    /**
     * Build comprehensive SQL query that fetches ALL required data in one go
     * This query joins all necessary tables and returns raw data for Java processing
     * Uses ndr_data as the base table
     */
    private static String buildComprehensiveQuery(String ndrIdsList) {
        // Get the database schema for NDR pipeline
        String schema = AppConfig.getDatabaseSchema(NDR_PIPELINE, false);
        
        return "SELECT " +
            // Core NDR data
            "nd.id as ndr_id, " +
            "nd.shipment_id, " +
            "nd.status, " +
            "nd.awb_code, " +
            "nd.attempts, " +
            "nd.ndr_map_id, " +
            
            // NDR History data
            "nh.id as nh_id, " +
            "nh.attempt, " +
            "nh.ndr_raised_at, " +
            "nh.action_by, " +
            "nh.action, " +
            "nh.action_created_at, " +
            "nh.source, " +
            "nsm.status_id as latest_shiprocket_status_id, " +
            
            // Shipment data
            "s.status as shipments_status, " +
            "s.awb_assign_date, " +
            "s.sr_courier_id, " +
            "s.courier, " +
            "s.company_id, " +
            "s.shipped_date, " +
            "s.order_id, " +
            "s.awb as shipment_awb, " +
            
            // Order data (payment method)
            "CASE WHEN mor.payment_method = 'prepaid' THEN 0 " +
            "WHEN mor.payment_method = 'cod' THEN 1 " +
            "ELSE NULL END as payment_method, " +
            
            // Courier data (mode)
            "CASE WHEN mc.mode = 0 THEN 'surface' " +
            "WHEN mc.mode = 1 THEN 'air' " +
            "ELSE 'na' END as mode, " +
            
            // AWB Rates data (zone)
            "awr.zone " +
            
            "FROM " + schema + ".ndr_data nd " +
            
            // Join NDR History
            "LEFT JOIN " + schema + ".ndr_history nh ON nd.id = nh.ndr_id " +
            
            // Join NDR Status Mapping
            "LEFT JOIN " + schema + ".ndr_status_mapping nsm ON nh.ndr_map_id = nsm.id " +
            
            // Join Shipments
            "LEFT JOIN " + schema + ".shipments s ON nd.shipment_id = s.id " +
            
            // Join Orders
            "LEFT JOIN " + schema + ".orders mor ON s.order_id = mor.id " +
            
            // Join Couriers
            "LEFT JOIN " + schema + ".couriers mc ON s.sr_courier_id = mc.id " +
            
            // Join AWB and AWB Rates
            "LEFT JOIN " + schema + ".awbs aw ON s.id = aw.shipment_id AND s.awb = aw.awb_code " +
            "LEFT JOIN " + schema + ".awb_rates awr ON awr.awb_code = s.awb AND awr.awb_id = aw.id " +
            
            "WHERE nd.id IN (" + ndrIdsList + ") ";
    }

    /**
     * Process ALL data in Java - implements complex business logic
     * This method handles all the complex aggregations and business rules
     */
    private static Map<Long, Map<String, Object>> processAllDataInJava(Map<Long, List<Map<String, Object>>> rawData) {
        Map<Long, Map<String, Object>> enrichedData = new HashMap<>();
        
        for (Map.Entry<Long, List<Map<String, Object>>> entry : rawData.entrySet()) {
            Long ndrId = entry.getKey();
            List<Map<String, Object>> records = entry.getValue();
            
            if (records.isEmpty()) continue;
            
            // Get base NDR record (all records have same base data)
            Map<String, Object> baseRecord = records.get(0);
            Map<String, Object> enrichedRecord = new HashMap<>();
            
            // Step 1: Process all base data in one comprehensive function
            processAllBaseData(enrichedRecord, baseRecord);
            
            // Step 2: Process attempt-wise data (both SQL logics) in a single pass
            processAttemptWiseDataMerged(enrichedRecord, records);
            
            // Step 3: Process buyer positive requests
            processBuyerPositiveRequests(enrichedRecord, records);
            
            // Step 4: Process seller reattempts
            processSellerReattempts(enrichedRecord, records);
            
            // Step 5: Process latest ShipRocket reason (if needed)
            processLatestShipRocketReason(enrichedRecord, baseRecord);
            
            enrichedData.put(ndrId, enrichedRecord);
        }
        
        return enrichedData;
    }

    /**
     * Process all base data in one comprehensive function
     * This consolidates all the separate data copying functions into one efficient method
     * Equivalent to: INSERT + multiple UPDATE operations from the SQL script
     */
    private static void processAllBaseData(Map<String, Object> record, Map<String, Object> baseRecord) {
        // Base NDR data (essential fields only)
        record.put("ndr_id", baseRecord.get("ndr_id"));
        record.put("shipment_id", baseRecord.get("shipment_id"));
        record.put("status", baseRecord.get("status"));
        record.put("awb_code", baseRecord.get("awb_code"));
        record.put("attempts", baseRecord.get("attempts"));
        
        // Shipment data (essential fields only)
        record.put("shipments_status", baseRecord.get("shipments_status"));
        record.put("awb_assign_date", baseRecord.get("awb_assign_date"));
        record.put("sr_courier_id", baseRecord.get("sr_courier_id"));
        record.put("courier", baseRecord.get("courier"));
        record.put("company_id", baseRecord.get("company_id"));
        record.put("shipped_date", baseRecord.get("shipped_date"));
        
        // Order and courier data (essential fields only)
        record.put("payment_method", baseRecord.get("payment_method"));
        record.put("mode", baseRecord.get("mode"));
        record.put("zone", baseRecord.get("zone"));
    }

    /**
     * Process latest ShipRocket reason (equivalent to UPDATE with NDR_STATUS_MAPPING)
     */
    private static void processLatestShipRocketReason(Map<String, Object> record, Map<String, Object> baseRecord) {
        // Get the latest status ID from attempt-wise processing
        String latestStatusId = (String) record.get("latest_shiprocket_status_id");
        if (latestStatusId != null) {
            record.put("latest_ndr_shiprocket_reason", latestStatusId);
            record.put("latest_shiprocket_reason", NDRStatusMapping.getStatusDescription(latestStatusId));
        }
    }

    /**
     * Merges the logic of processAttemptWiseDataLogic1 and processAttemptWiseDataLogic2
     * into a single method for better performance and code reuse.
     */
    private static void processAttemptWiseDataMerged(Map<String, Object> enrichedRecord, List<Map<String, Object>> records) {
        // Group and aggregate in a single pass
        Map<Integer, Integer> countRowsMap = new HashMap<>();
        Map<Integer, Integer> totalSrndr20Map = new HashMap<>();
        Map<Integer, List<Map<String, Object>>> attemptGroups = new HashMap<>();
        for (Map<String, Object> r : records) {
            Integer attempt = (Integer) r.get("attempt");
            if (attempt == null) continue;
            attemptGroups.computeIfAbsent(attempt, k -> new ArrayList<>()).add(r);
            countRowsMap.put(attempt, countRowsMap.getOrDefault(attempt, 0) + 1);
            if ("SRNDR20".equals(r.get("latest_shiprocket_status_id"))) {
                totalSrndr20Map.put(attempt, totalSrndr20Map.getOrDefault(attempt, 0) + 1);
            }
        }
        // For each attempt, compute both logics in a single pass
        for (int attempt = 1; attempt <= 3; attempt++) {
            List<Map<String, Object>> group = attemptGroups.get(attempt);
            if (group == null || group.isEmpty()) continue;
            int countRows = countRowsMap.getOrDefault(attempt, 0);
            int totalSrndr20 = totalSrndr20Map.getOrDefault(attempt, 0);
            String prefix = (attempt == 1 ? "first" : attempt == 2 ? "second" : "third");
            setAttemptWiseFields(enrichedRecord, group, attempt, countRows, totalSrndr20, prefix);
        }
    }

    // Helper to set all per-attempt fields for both logics
    private static void setAttemptWiseFields(Map<String, Object> enrichedRecord, List<Map<String, Object>> group, int attempt, int countRows, int totalSrndr20, String prefix) {
        // Logic 1: max nh_id (with filtering for attempts 2/3)
        Map<String, Object> maxRecord = null;
        Long maxNhId = null;
        // Logic 2: min nh_id (with SQL filter)
        Map<String, Object> minRecord = null;
        Long minNhId = null;
        for (Map<String, Object> r : group) {
            Object nhIdObj = r.get("nh_id");
            if (nhIdObj == null) continue;
            long nhId = (Long) nhIdObj;
            boolean isSrndr20 = "SRNDR20".equals(r.get("latest_shiprocket_status_id"));
            
            // Logic 1: max nh_id
            if (attempt == 1 || (countRows != totalSrndr20)) {
                if (maxNhId == null || nhId > maxNhId) {
                    maxNhId = nhId;
                    maxRecord = r;
                }
            }
            
            // Logic 2: min nh_id
            if (!isSrndr20 || (isSrndr20 && countRows == totalSrndr20)) {
                if (minNhId == null || nhId < minNhId) {
                    minNhId = nhId;
                    minRecord = r;
                }
            }
        }
        
        // Set count fields (for analytics)
        enrichedRecord.put("count_" + prefix + "_ndr_raised", countRows);
        
        // Set logic1 fields
        if (maxRecord != null) {
            enrichedRecord.put("nh_id_" + attempt, maxRecord.get("nh_id"));
            enrichedRecord.put(prefix+ "_ndr_courier_reason", maxRecord.get("reason"));
            enrichedRecord.put(prefix + "_action_by", maxRecord.get("action_by"));
            enrichedRecord.put(prefix + "_action", maxRecord.get("action"));
        }
        // Set logic2 fields
        if (minRecord != null) {
            enrichedRecord.put("ndr_raised_id_" + attempt, minRecord.get("nh_id"));
            enrichedRecord.put(prefix + "_ndr_raised", minRecord.get("ndr_raised_at"));
        }
    }


    /**
     * Process buyer positive requests (complex business logic in Java)
     * This implements the same logic as the SQL buyer_positive_requests CTE
     * 
     * SQL Logic:
     * 1. Create temp table with MAX(id) for each ndr_id + attempt (BPR_ID logic)
     * 2. Only process records where a.id = b.bpr_id (JOIN condition)
     * 3. Apply MAX aggregation per attempt
     */
    private static void processBuyerPositiveRequests(Map<String, Object> record, List<Map<String, Object>> records) {
        // Filter buyer records once and find MAX(id) for each ndr_id + attempt combination
        Map<String, Long> bprIdByNdrAndAttempt = new HashMap<>();
        List<Map<String, Object>> buyerRecords = new ArrayList<>();
        
        for (Map<String, Object> r : records) {
            if (!Integer.valueOf(2).equals(r.get("action_by")) || !"re-attempt".equals(r.get("action"))) {
                continue;
            }
            
            Long ndrId = (Long) r.get("ndr_id");
            Integer attempt = (Integer) r.get("attempt");
            Long recordId = (Long) r.get("nh_id");
            
            if (ndrId == null || attempt == null || recordId == null || attempt < 1 || attempt > 3) {
                continue;
            }
            
            buyerRecords.add(r);
            
            // Track MAX(id) for this ndr_id + attempt combination
            String key = ndrId + "_" + attempt;
            Long existingMaxId = bprIdByNdrAndAttempt.get(key);
            if (existingMaxId == null || recordId > existingMaxId) {
                bprIdByNdrAndAttempt.put(key, recordId);
            }
        }
        
        // Process only records that match the BPR_ID logic and apply MAX aggregation
        Map<Integer, Map<String, Object>> maxValuesByAttempt = new HashMap<>();
        
        for (Map<String, Object> r : buyerRecords) {
            Long ndrId = (Long) r.get("ndr_id");
            Integer attempt = (Integer) r.get("attempt");
            Long recordId = (Long) r.get("nh_id");
            
            // Check if this record is the MAX(id) for its ndr_id + attempt combination
            String key = ndrId + "_" + attempt;
            Long expectedBprId = bprIdByNdrAndAttempt.get(key);
            if (!recordId.equals(expectedBprId)) {
                continue;
            }
            
            // Apply MAX aggregation per attempt - store max values directly
            Map<String, Object> existingMax = maxValuesByAttempt.get(attempt);
            if (existingMax == null) {
                existingMax = new HashMap<>();
                maxValuesByAttempt.put(attempt, existingMax);
            }
            
            Object actionCreatedAt = r.get("action_created_at");
            if (actionCreatedAt != null) {
                Timestamp existingRequest = (Timestamp) existingMax.get("request");
                if (existingRequest == null || ((Timestamp) actionCreatedAt).compareTo(existingRequest) > 0) {
                    existingMax.put("request", actionCreatedAt);
                }
            }
            
            Object source = r.get("source");
            if (source != null) {
                String existingSource = (String) existingMax.get("source");
                if (existingSource == null || ((String) source).compareTo(existingSource) > 0) {
                    existingMax.put("source", source);
                }
            }
        }
        
        // Set the results
        String[] attemptNames = {"first", "second", "third"};
        for (int attempt = 1; attempt <= 3; attempt++) {
            String attemptName = attemptNames[attempt - 1];
            
            Map<String, Object> maxValues = maxValuesByAttempt.get(attempt);
            if (maxValues != null) {
                record.put(attemptName + "_buyer_positive_request", maxValues.get("request"));
                record.put(attemptName + "_bpr_source", maxValues.get("source"));
            }
        }
    }

    /**
     * Process seller reattempts (complex business logic in Java)
     * This implements the same logic as the SQL seller_reattempts CTE
     */
    private static void processSellerReattempts(Map<String, Object> record, List<Map<String, Object>> records) {
        // Single pass to find min and max timestamps
        Timestamp firstRequest = null;
        Timestamp latestRequest = null;
        
        for (Map<String, Object> r : records) {
            if (!Integer.valueOf(1).equals(r.get("action_by")) || !"re-attempt".equals(r.get("action"))) {
                continue;
            }
            
            Object actionCreatedAt = r.get("action_created_at");
            if (actionCreatedAt == null) {
                continue;
            }
            
            Timestamp timestamp = (Timestamp) actionCreatedAt;
            
            if (firstRequest == null || timestamp.before(firstRequest)) {
                firstRequest = timestamp;
            }
            
            if (latestRequest == null || timestamp.after(latestRequest)) {
                latestRequest = timestamp;
            }
        }
        
        if (firstRequest != null) {
            record.put("first_seller_reattempt_request", firstRequest);
        }
        if (latestRequest != null) {
            record.put("latest_seller_reattempt_request", latestRequest);
        }
    }

    /**
     * Create batches for processing large sets of IDs
     */
    private static List<List<Long>> createBatches(Set<Long> items, int batchSize) {
        if (items.size() <= batchSize) {
            return Collections.singletonList(new ArrayList<>(items));
        }
        
        return Lists.partition(new ArrayList<>(items), batchSize);
    }



    /**
     * Simplified data processing - just return the enriched data
     * The main getEnrichedNdrData method already handles all necessary processing
     */
    public static Map<Long, Map<String, Object>> processCompleteNdrData(Set<Long> ndrIds, boolean useFallback) throws SQLException {
        // The main method already handles all necessary processing
        return getEnrichedNdrData(ndrIds, useFallback);
    }
} 