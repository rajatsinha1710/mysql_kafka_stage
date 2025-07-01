package com.shiprocket.flink.util;

import com.shiprocket.flink.db.HikariCPManager;
import com.shiprocket.flink.config.Config;
import com.shiprocket.flink.constants.NDRStatusMapping;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.*;
import java.util.*;

/**
 * Utility class for NDR database queries
 */
public class NDRQueryUtil {
    private static final Logger LOGGER = LoggerFactory.getLogger(NDRQueryUtil.class);

    /**
     * Get the database schema name from configuration
     * Defaults to 'multichannel' if not configured
     */
    private static String getDatabaseSchema() {
        try {
            // Try to get schema from database URL
            String dbUrl = Config.getPrimaryDbUrl();
            if (dbUrl != null && dbUrl.contains("/")) {
                String dbName = dbUrl.substring(dbUrl.lastIndexOf("/") + 1);
                if (dbName.contains("?")) {
                    dbName = dbName.substring(0, dbName.indexOf("?"));
                }
                return dbName;
            }
        } catch (Exception e) {
            LOGGER.warn("Could not extract database schema from URL, using default: {}", e.getMessage());
        }
        return "multichannel"; // Default fallback
    }

    /**
     * Query database for NDR batch enrichment
     * This method replicates the SQL logic from SR_SP_REAL_TIME_NDR_PROC
     */
    public static Map<Long, Map<String, Object>> queryForBatchEnrichment(Set<Long> ndrIds, boolean useFallback) throws SQLException {
        if (ndrIds.isEmpty()) {
            return new HashMap<>();
        }

        Map<Long, Map<String, Object>> results = new HashMap<>();
        
        try (Connection connection = HikariCPManager.getConnection(useFallback)) {
            // Build the main query based on the SQL script logic
            String query = buildNDREnrichmentQuery(ndrIds);
            
            try (PreparedStatement stmt = connection.prepareStatement(query)) {
                try (ResultSet rs = stmt.executeQuery()) {
                    while (rs.next()) {
                        Long ndrId = rs.getLong("ndr_id");
                        Map<String, Object> record = new HashMap<>();
                        
                        // Core NDR data from ndr_data table
                        record.put("ndr_id", ndrId);
                        record.put("shipment_id", rs.getLong("shipment_id"));
                        record.put("status", rs.getString("status"));
                        record.put("awb_code", rs.getString("awb_code"));
                        record.put("attempts", rs.getInt("attempts"));
                        
                        // NDR raised dates from ndr_history
                        record.put("first_ndr_raised", rs.getTimestamp("first_ndr_raised"));
                        record.put("second_ndr_raised", rs.getTimestamp("second_ndr_raised"));
                        record.put("third_ndr_raised", rs.getTimestamp("third_ndr_raised"));
                        
                        // NDR raised IDs from ndr_history
                        record.put("ndr_raised_id_1", rs.getLong("ndr_raised_id_1"));
                        record.put("ndr_raised_id_2", rs.getLong("ndr_raised_id_2"));
                        record.put("ndr_raised_id_3", rs.getLong("ndr_raised_id_3"));
                        
                        // Count fields from ndr_history
                        record.put("count_first_ndr_raised", rs.getInt("count_first_ndr_raised"));
                        record.put("count_second_ndr_raised", rs.getInt("count_second_ndr_raised"));
                        record.put("count_third_ndr_raised", rs.getInt("count_third_ndr_raised"));
                        
                        // Action by fields from ndr_history
                        record.put("first_action_by", rs.getInt("first_action_by"));
                        record.put("second_action_by", rs.getInt("second_action_by"));
                        record.put("third_action_by", rs.getInt("third_action_by"));
                        
                        // Seller reattempt data from ndr_history
                        record.put("first_seller_reattempt_request", rs.getTimestamp("first_seller_reattempt_request"));
                        record.put("latest_seller_reattempt_request", rs.getTimestamp("latest_seller_reattempt_request"));
                        
                        // Buyer positive request data from ndr_history
                        record.put("first_buyer_positive_request", rs.getTimestamp("first_buyer_positive_request"));
                        record.put("second_buyer_positive_request", rs.getTimestamp("second_buyer_positive_request"));
                        record.put("third_buyer_positive_request", rs.getTimestamp("third_buyer_positive_request"));
                        record.put("first_bpr_source", rs.getString("first_bpr_source"));
                        record.put("second_bpr_source", rs.getString("second_bpr_source"));
                        record.put("third_bpr_source", rs.getString("third_bpr_source"));
                        
                        // Shipment data from shipments table
                        record.put("shipments_status", rs.getString("shipments_status"));
                        record.put("awb_assign_date", rs.getTimestamp("awb_assign_date"));
                        record.put("sr_courier_id", rs.getLong("sr_courier_id"));
                        record.put("courier", rs.getString("courier"));
                        record.put("company_id", rs.getLong("company_id"));
                        record.put("shipped_date", rs.getTimestamp("shipped_date"));
                        
                        // Payment method from orders table
                        record.put("payment_method", rs.getInt("payment_method"));
                        
                        // Mode from couriers table
                        record.put("mode", rs.getString("mode"));
                        
                        // Zone from awb_rates table
                        record.put("zone", rs.getString("zone"));
                        
                        // Latest NDR status ID from status mapping
                        String statusId = rs.getString("latest_shiprocket_status_id");
                        record.put("latest_shiprocket_status_id", statusId);
                        // Use mapping class for human-readable reason
                        record.put("latest_shiprocket_reason", NDRStatusMapping.getStatusDescription(statusId));
                        
                        results.put(ndrId, record);
                    }
                }
            }
        } catch (SQLException e) {
            LOGGER.error("Error executing NDR enrichment query: {}", e.getMessage());
            throw e;
        }
        
        LOGGER.info("NDR enrichment query completed. Found {} records", results.size());
        return results;
    }

    /**
     * Build the NDR enrichment query implementing the complex logic from SR_SP_REAL_TIME_NDR_PROC
     */
    private static String buildNDREnrichmentQuery(Set<Long> ndrIds) {
        String ndrIdsList = String.join(",", ndrIds.stream().map(String::valueOf).toArray(String[]::new));
        String schema = getDatabaseSchema();
        
        return "with attempt_wise_data as (" +
            "select " +
            "nd.shipment_id, " +
            "nd.id as ndr_id, " +
            "nd.status, " +
            "nd.awb_code, " +
            "nd.attempts, " +
            "nd.ndr_map_id as latest_ndr_shiprocket_reason, " +
            "nh.id as nh_id, " +
            "nh.attempt, " +
            "nh.ndr_raised_at, " +
            "nh.action_by, " +
            "nh.action, " +
            "nh.action_created_at, " +
            "nh.source, " +
            "nsm.status_id as latest_shiprocket_status_id, " +
            "case when nsm.status_id = 'SRNDR20' then 1 else 0 end as is_srndr20 " +
            "from " + schema + ".ndr_data nd " +
            "left join " + schema + ".ndr_history nh on nd.id = nh.ndr_id " +
            "left join " + schema + ".ndr_status_mapping nsm on nh.ndr_map_id = nsm.id " +
            "where nd.id in (" + ndrIdsList + ") " +
            "), " +
            "attempt_filtered as (" +
            "select *, " +
            "count(*) over (partition by ndr_id, attempt) as count_rows, " +
            "sum(is_srndr20) over (partition by ndr_id, attempt) as total_srndr20 " +
            "from attempt_wise_data " +
            "), " +
            "attempt_aggregated as (" +
            "select " +
            "ndr_id, " +
            "shipment_id, " +
            "status, " +
            "awb_code, " +
            "attempts, " +
            "latest_ndr_shiprocket_reason, " +
            "max(case when attempt = 1 and (is_srndr20 = 0 or (is_srndr20 = 1 and count_rows = total_srndr20)) then nh_id end) as nh_id_1, " +
            "max(case when attempt = 2 and (is_srndr20 = 0 or (is_srndr20 = 1 and count_rows = total_srndr20)) then nh_id end) as nh_id_2, " +
            "max(case when attempt = 3 and count_rows != total_srndr20 then nh_id end) as nh_id_3, " +
            "min(case when attempt = 1 then nh_id end) as ndr_raised_id_1, " +
            "min(case when attempt = 2 then nh_id end) as ndr_raised_id_2, " +
            "min(case when attempt = 3 then nh_id end) as ndr_raised_id_3, " +
            "max(case when attempt = 1 then ndr_raised_at end) as first_ndr_raised, " +
            "max(case when attempt = 2 then ndr_raised_at end) as second_ndr_raised, " +
            "max(case when attempt = 3 then ndr_raised_at end) as third_ndr_raised, " +
            "count(case when attempt = 1 then 1 end) as count_first_ndr_raised, " +
            "count(case when attempt = 2 then 1 end) as count_second_ndr_raised, " +
            "count(case when attempt = 3 then 1 end) as count_third_ndr_raised, " +
            "max(latest_shiprocket_status_id) as latest_shiprocket_status_id " +
            "from attempt_filtered " +
            "where (is_srndr20 = 0) or (is_srndr20 = 1 and count_rows = total_srndr20) " +
            "group by ndr_id, shipment_id, status, awb_code, attempts, latest_ndr_shiprocket_reason " +
            "), " +
            "buyer_positive_requests as (" +
            "select " +
            "ndr_id, " +
            "max(case when attempt = 1 then action_created_at end) as first_buyer_positive_request, " +
            "max(case when attempt = 2 then action_created_at end) as second_buyer_positive_request, " +
            "max(case when attempt = 3 then action_created_at end) as third_buyer_positive_request, " +
            "max(case when attempt = 1 then source end) as first_bpr_source, " +
            "max(case when attempt = 2 then source end) as second_bpr_source, " +
            "max(case when attempt = 3 then source end) as third_bpr_source " +
            "from attempt_wise_data " +
            "where action_by = 2 and action = 're-attempt' " +
            "group by ndr_id " +
            "), " +
            "seller_reattempts as (" +
            "select " +
            "ndr_id, " +
            "min(action_created_at) as first_seller_reattempt_request, " +
            "max(action_created_at) as latest_seller_reattempt_request " +
            "from attempt_wise_data " +
            "where action_by = 1 and action = 're-attempt' " +
            "group by ndr_id " +
            ") " +
            "select " +
            "a.ndr_id, " +
            "a.shipment_id, " +
            "a.status, " +
            "a.awb_code, " +
            "a.attempts, " +
            "a.first_ndr_raised, " +
            "a.second_ndr_raised, " +
            "a.third_ndr_raised, " +
            "a.ndr_raised_id_1, " +
            "a.ndr_raised_id_2, " +
            "a.ndr_raised_id_3, " +
            "a.count_first_ndr_raised, " +
            "a.count_second_ndr_raised, " +
            "a.count_third_ndr_raised, " +
            "nh1.action_by as first_action_by, " +
            "nh2.action_by as second_action_by, " +
            "nh3.action_by as third_action_by, " +
            "sr.first_seller_reattempt_request, " +
            "sr.latest_seller_reattempt_request, " +
            "bpr.first_buyer_positive_request, " +
            "bpr.second_buyer_positive_request, " +
            "bpr.third_buyer_positive_request, " +
            "bpr.first_bpr_source, " +
            "bpr.second_bpr_source, " +
            "bpr.third_bpr_source, " +
            "s.status as shipments_status, " +
            "s.awb_assign_date, " +
            "s.sr_courier_id, " +
            "s.courier, " +
            "s.company_id, " +
            "s.shipped_date, " +
            "case when mor.payment_method = 'prepaid' then 0 " +
            "when mor.payment_method = 'cod' then 1 " +
            "else null end as payment_method, " +
            "case when mc.mode = 0 then 'surface' " +
            "when mc.mode = 1 then 'air' " +
            "else 'na' end as mode, " +
            "awr.zone, " +
            "a.latest_shiprocket_status_id " +
            "from attempt_aggregated a " +
            "left join " + schema + ".ndr_history nh1 on a.nh_id_1 = nh1.id " +
            "left join " + schema + ".ndr_history nh2 on a.nh_id_2 = nh2.id " +
            "left join " + schema + ".ndr_history nh3 on a.nh_id_3 = nh3.id " +
            "left join buyer_positive_requests bpr on a.ndr_id = bpr.ndr_id " +
            "left join seller_reattempts sr on a.ndr_id = sr.ndr_id " +
            "left join " + schema + ".shipments s on a.shipment_id = s.id " +
            "left join " + schema + ".orders mor on s.order_id = mor.id " +
            "left join " + schema + ".awbs aw on s.id = aw.shipment_id and s.awb = aw.awb_code " +
            "left join " + schema + ".awb_rates awr on awr.awb_code = s.awb and awr.awb_id = aw.id " +
            "left join " + schema + ".couriers mc on mc.id = s.sr_courier_id " +
            "left join " + schema + ".ndr_status_mapping nsm on a.latest_ndr_shiprocket_reason = nsm.id ";
    }
} 