package com.shiprocket.flink.util;

import com.shiprocket.flink.db.HikariCPManager;
import com.shiprocket.flink.config.AppConfig;
import com.shiprocket.flink.constants.NDRStatusMapping;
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
        List<Set<Long>> batches = createBatches(ndrIds, BATCH_SIZE);
        
        for (Set<Long> batch : batches) {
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
            
            // Copy base NDR data
            enrichedRecord.put("ndr_id", baseRecord.get("ndr_id"));
            enrichedRecord.put("shipment_id", baseRecord.get("shipment_id"));
            enrichedRecord.put("status", baseRecord.get("status"));
            enrichedRecord.put("awb_code", baseRecord.get("awb_code"));
            enrichedRecord.put("attempts", baseRecord.get("attempts"));
            
            // Copy shipment data
            enrichedRecord.put("shipments_status", baseRecord.get("shipments_status"));
            enrichedRecord.put("awb_assign_date", baseRecord.get("awb_assign_date"));
            enrichedRecord.put("sr_courier_id", baseRecord.get("sr_courier_id"));
            enrichedRecord.put("courier", baseRecord.get("courier"));
            enrichedRecord.put("company_id", baseRecord.get("company_id"));
            enrichedRecord.put("shipped_date", baseRecord.get("shipped_date"));
            
            // Copy order and courier data
            enrichedRecord.put("payment_method", baseRecord.get("payment_method"));
            enrichedRecord.put("mode", baseRecord.get("mode"));
            enrichedRecord.put("zone", baseRecord.get("zone"));
            
            // Process complex business logic
            processAttemptWiseData(enrichedRecord, records);
            processBuyerPositiveRequests(enrichedRecord, records);
            processSellerReattempts(enrichedRecord, records);
            
            enrichedData.put(ndrId, enrichedRecord);
        }
        
        return enrichedData;
    }

    /**
     * Process attempt-wise data (complex business logic in Java)
     * This implements the same logic as the SQL CTEs: attempt_wise_data, attempt_filtered, attempt_aggregated
     */
    private static void processAttemptWiseData(Map<String, Object> record, List<Map<String, Object>> records) {
        // Step 1: Create attempt_wise_data equivalent
        List<Map<String, Object>> attemptWiseData = new ArrayList<>();
        for (Map<String, Object> r : records) {
            Map<String, Object> attemptRecord = new HashMap<>(r);
            // Add is_srndr20 flag (equivalent to SQL logic)
            boolean isSrndr20 = "SRNDR20".equals(r.get("latest_shiprocket_status_id"));
            attemptRecord.put("is_srndr20", isSrndr20 ? 1 : 0);
            attemptWiseData.add(attemptRecord);
        }
        
        // Step 2: Create attempt_filtered equivalent (with count_rows and total_srndr20)
        Map<String, Map<String, Object>> attemptFiltered = new HashMap<>();
        for (Map<String, Object> r : attemptWiseData) {
            Integer attempt = (Integer) r.get("attempt");
            Long ndrId = (Long) r.get("ndr_id");
            String key = ndrId + "_" + attempt;
            
            Map<String, Object> filtered = attemptFiltered.get(key);
            if (filtered == null) {
                filtered = new HashMap<>(r);
                filtered.put("count_rows", 0);
                filtered.put("total_srndr20", 0);
                attemptFiltered.put(key, filtered);
            }
            
            // Increment counters
            filtered.put("count_rows", (Integer) filtered.get("count_rows") + 1);
            if ((Integer) r.get("is_srndr20") == 1) {
                filtered.put("total_srndr20", (Integer) filtered.get("total_srndr20") + 1);
            }
        }
        
        // Step 3: Create attempt_aggregated equivalent
        Map<Integer, List<Map<String, Object>>> attemptGroups = new HashMap<>();
        for (Map<String, Object> filtered : attemptFiltered.values()) {
            Integer attempt = (Integer) filtered.get("attempt");
            Integer countRows = (Integer) filtered.get("count_rows");
            Integer totalSrndr20 = (Integer) filtered.get("total_srndr20");
            Integer isSrndr20 = (Integer) filtered.get("is_srndr20");
            
            // Apply the same filtering logic as SQL
            boolean shouldInclude = (isSrndr20 == 0) || (isSrndr20 == 1 && countRows.equals(totalSrndr20));
            if (shouldInclude) {
                attemptGroups.computeIfAbsent(attempt, k -> new ArrayList<>()).add(filtered);
            }
        }
        
        // Step 4: Process each attempt with the same logic as SQL max/min functions
        for (int attempt = 1; attempt <= 3; attempt++) {
            List<Map<String, Object>> attemptRecords = attemptGroups.getOrDefault(attempt, new ArrayList<>());
            if (!attemptRecords.isEmpty()) {
                processAttemptDataWithSQLLogic(record, attempt, attemptRecords, attemptWiseData);
            }
        }
        
        // Set latest status ID (same as SQL max function)
        String latestStatusId = attemptWiseData.stream()
                .map(r -> (String) r.get("latest_shiprocket_status_id"))
                .filter(Objects::nonNull)
                .max(String::compareTo)
                .orElse(null);
        
        if (latestStatusId != null) {
            record.put("latest_shiprocket_status_id", latestStatusId);
            record.put("latest_shiprocket_reason", NDRStatusMapping.getStatusDescription(latestStatusId));
        }
    }

    /**
     * Process data for a specific attempt using the same logic as SQL max/min functions
     * This replicates the exact logic from SR_SP_REAL_TIME_NDR_PROC
     */
    private static void processAttemptDataWithSQLLogic(Map<String, Object> record, int attempt, 
            List<Map<String, Object>> attemptRecords, List<Map<String, Object>> allRecords) {
        
        // Get all records for this attempt (including filtered ones)
        List<Map<String, Object>> allAttemptRecords = allRecords.stream()
                .filter(r -> attempt == (Integer) r.get("attempt"))
                .collect(Collectors.toList());
        
        // Apply the same logic as SQL max/min functions from the stored procedure
        switch (attempt) {
            case 1:
                // max(CASE WHEN attempt = 1 THEN id END) AS FIRST_NDR_ATTEMPT
                Map<String, Object> firstAttempt = allAttemptRecords.stream()
                        .filter(r -> r.get("nh_id") != null)
                        .max((r1, r2) -> ((Long) r1.get("nh_id")).compareTo((Long) r2.get("nh_id")))
                        .orElse(null);
                if (firstAttempt != null) {
                    record.put("ndr_raised_id_1", firstAttempt.get("nh_id"));
                }
                
                // max(case when attempt = 1 then ndr_raised_at end) as first_ndr_raised
                Map<String, Object> firstNdrRaised = allAttemptRecords.stream()
                        .filter(r -> r.get("ndr_raised_at") != null)
                        .max((r1, r2) -> ((Timestamp) r1.get("ndr_raised_at")).compareTo((Timestamp) r2.get("ndr_raised_at")))
                        .orElse(null);
                if (firstNdrRaised != null) {
                    record.put("first_ndr_raised", firstNdrRaised.get("ndr_raised_at"));
                }
                
                // count(case when attempt = 1 then 1 end) as count_first_ndr_raised
                record.put("count_first_ndr_raised", allAttemptRecords.size());
                
                // Get action_by from the first record
                if (!allAttemptRecords.isEmpty()) {
                    record.put("first_action_by", allAttemptRecords.get(0).get("action_by"));
                }
                break;
                
            case 2:
                // max(CASE WHEN attempt = 2 AND (is_SRNDR20 = 0 OR (is_SRNDR20 = 1 AND count_rows = total_SRNDR20)) THEN id END) AS SECOND_NDR_ATTEMPT
                // This is already filtered in attemptRecords (equivalent to the WHERE clause)
                Map<String, Object> secondAttempt = attemptRecords.stream()
                        .filter(r -> r.get("nh_id") != null)
                        .max((r1, r2) -> ((Long) r1.get("nh_id")).compareTo((Long) r2.get("nh_id")))
                        .orElse(null);
                if (secondAttempt != null) {
                    record.put("ndr_raised_id_2", secondAttempt.get("nh_id"));
                }
                
                // max(case when attempt = 2 then ndr_raised_at end) as second_ndr_raised
                Map<String, Object> secondNdrRaised = allAttemptRecords.stream()
                        .filter(r -> r.get("ndr_raised_at") != null)
                        .max((r1, r2) -> ((Timestamp) r1.get("ndr_raised_at")).compareTo((Timestamp) r2.get("ndr_raised_at")))
                        .orElse(null);
                if (secondNdrRaised != null) {
                    record.put("second_ndr_raised", secondNdrRaised.get("ndr_raised_at"));
                }
                
                // count(case when attempt = 2 then 1 end) as count_second_ndr_raised
                record.put("count_second_ndr_raised", allAttemptRecords.size());
                
                // Get action_by from the filtered record
                if (!attemptRecords.isEmpty()) {
                    record.put("second_action_by", attemptRecords.get(0).get("action_by"));
                }
                break;
                
            case 3:
                // max(CASE WHEN attempt = 3 and count_rows != total_SRNDR20 THEN id else null END) AS THIRD_NDR_ATTEMPT
                // This is already filtered in attemptRecords (equivalent to the WHERE clause)
                Map<String, Object> thirdAttempt = attemptRecords.stream()
                        .filter(r -> r.get("nh_id") != null)
                        .max((r1, r2) -> ((Long) r1.get("nh_id")).compareTo((Long) r2.get("nh_id")))
                        .orElse(null);
                if (thirdAttempt != null) {
                    record.put("ndr_raised_id_3", thirdAttempt.get("nh_id"));
                }
                
                // max(case when attempt = 3 then ndr_raised_at end) as third_ndr_raised
                Map<String, Object> thirdNdrRaised = allAttemptRecords.stream()
                        .filter(r -> r.get("ndr_raised_at") != null)
                        .max((r1, r2) -> ((Timestamp) r1.get("ndr_raised_at")).compareTo((Timestamp) r2.get("ndr_raised_at")))
                        .orElse(null);
                if (thirdNdrRaised != null) {
                    record.put("third_ndr_raised", thirdNdrRaised.get("ndr_raised_at"));
                }
                
                // count(case when attempt = 3 then 1 end) as count_third_ndr_raised
                record.put("count_third_ndr_raised", allAttemptRecords.size());
                
                // Get action_by from the filtered record
                if (!attemptRecords.isEmpty()) {
                    record.put("third_action_by", attemptRecords.get(0).get("action_by"));
                }
                break;
        }
    }

    /**
     * Process buyer positive requests (complex business logic in Java)
     * This implements the same logic as the SQL buyer_positive_requests CTE
     */
    private static void processBuyerPositiveRequests(Map<String, Object> record, List<Map<String, Object>> records) {
        // Filter records where action_by = 2 and action = 're-attempt' (same as SQL WHERE clause)
        List<Map<String, Object>> buyerRequests = records.stream()
                .filter(r -> Integer.valueOf(2).equals(r.get("action_by")) && "re-attempt".equals(r.get("action")))
                .collect(Collectors.toList());
        
        if (!buyerRequests.isEmpty()) {
            // Group by attempt and apply max functions (same as SQL CASE statements)
            Map<Integer, List<Map<String, Object>>> attemptGroups = new HashMap<>();
            for (Map<String, Object> r : buyerRequests) {
                Integer attempt = (Integer) r.get("attempt");
                if (attempt != null) {
                    attemptGroups.computeIfAbsent(attempt, k -> new ArrayList<>()).add(r);
                }
            }
            
            // Process each attempt with max functions (same as SQL CASE statements)
            for (int attempt = 1; attempt <= 3; attempt++) {
                List<Map<String, Object>> attemptRecords = attemptGroups.getOrDefault(attempt, new ArrayList<>());
                if (!attemptRecords.isEmpty()) {
                    // max(case when attempt = X then action_created_at end) as X_buyer_positive_request
                    Map<String, Object> maxRequest = attemptRecords.stream()
                            .filter(r -> r.get("action_created_at") != null)
                            .max((r1, r2) -> ((Timestamp) r1.get("action_created_at")).compareTo((Timestamp) r2.get("action_created_at")))
                            .orElse(null);
                    
                    // max(case when attempt = X then source end) as X_bpr_source
                    Map<String, Object> maxSource = attemptRecords.stream()
                            .filter(r -> r.get("source") != null)
                            .max((r1, r2) -> ((String) r1.get("source")).compareTo((String) r2.get("source")))
                            .orElse(null);
                    
                    switch (attempt) {
                        case 1:
                            if (maxRequest != null) {
                                record.put("first_buyer_positive_request", maxRequest.get("action_created_at"));
                            }
                            if (maxSource != null) {
                                record.put("first_bpr_source", maxSource.get("source"));
                            }
                            break;
                        case 2:
                            if (maxRequest != null) {
                                record.put("second_buyer_positive_request", maxRequest.get("action_created_at"));
                            }
                            if (maxSource != null) {
                                record.put("second_bpr_source", maxSource.get("source"));
                            }
                            break;
                        case 3:
                            if (maxRequest != null) {
                                record.put("third_buyer_positive_request", maxRequest.get("action_created_at"));
                            }
                            if (maxSource != null) {
                                record.put("third_bpr_source", maxSource.get("source"));
                            }
                            break;
                    }
                }
            }
        }
    }

    /**
     * Process seller reattempts (complex business logic in Java)
     * This implements the same logic as the SQL seller_reattempts CTE
     */
    private static void processSellerReattempts(Map<String, Object> record, List<Map<String, Object>> records) {
        // Filter records where action_by = 1 and action = 're-attempt' (same as SQL WHERE clause)
        List<Map<String, Object>> sellerRequests = records.stream()
                .filter(r -> Integer.valueOf(1).equals(r.get("action_by")) && "re-attempt".equals(r.get("action")))
                .collect(Collectors.toList());
        
        if (!sellerRequests.isEmpty()) {
            // min(action_created_at) as first_seller_reattempt_request
            Map<String, Object> firstRequest = sellerRequests.stream()
                    .filter(r -> r.get("action_created_at") != null)
                    .min((r1, r2) -> ((Timestamp) r1.get("action_created_at")).compareTo((Timestamp) r2.get("action_created_at")))
                    .orElse(null);
            
            // max(action_created_at) as latest_seller_reattempt_request
            Map<String, Object> latestRequest = sellerRequests.stream()
                    .filter(r -> r.get("action_created_at") != null)
                    .max((r1, r2) -> ((Timestamp) r1.get("action_created_at")).compareTo((Timestamp) r2.get("action_created_at")))
                    .orElse(null);
            
            if (firstRequest != null) {
                record.put("first_seller_reattempt_request", firstRequest.get("action_created_at"));
            }
            if (latestRequest != null) {
                record.put("latest_seller_reattempt_request", latestRequest.get("action_created_at"));
            }
        }
    }

    /**
     * Create batches for processing large sets of IDs
     */
    private static List<Set<Long>> createBatches(Set<Long> items, int batchSize) {
        List<Set<Long>> batches = new ArrayList<>();
        List<Long> itemList = new ArrayList<>(items);
        
        for (int i = 0; i < itemList.size(); i += batchSize) {
            int end = Math.min(i + batchSize, itemList.size());
            Set<Long> batch = new HashSet<>(itemList.subList(i, end));
            batches.add(batch);
        }
        
        return batches;
    }
} 