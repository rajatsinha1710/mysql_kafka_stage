package com.shiprocket.flink.util;

import com.shiprocket.flink.db.HikariCPManager;
import com.shiprocket.flink.config.Config;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import javax.sql.DataSource;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Utility class for shipments database queries
 */
public class ShipmentsQueryUtil {

    private static final Logger LOGGER = LoggerFactory.getLogger(ShipmentsQueryUtil.class.getName());
    private static final DataSource primaryDataSource = HikariCPManager.getPrimaryDataSource();
    private static final DataSource fallbackDataSource = HikariCPManager.getFallbackDataSource();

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

    // Output should be shipment Id to Row. Map<String, Map<String, Object> >
    public static Map<Long, Map<String, Object>> queryForBatchEnrichment(Set<Long> shipmentIds, boolean useFallback)
        throws SQLException {
        DataSource dataSource = useFallback ? fallbackDataSource : primaryDataSource;
        Map<Long, Map<String, Object>> results = new HashMap<>();

        if (shipmentIds.isEmpty()) return results;

        String placeholders = shipmentIds.stream().map(id -> "?").collect(Collectors.joining(","));
        String schema = getDatabaseSchema();
        
        String query = "SELECT \n"
            + "    shipments.id AS s_id,\n"
            + "    shipments.order_id AS s_order_id,\n"
            + "    shipments.courier AS s_courier,\n"
            + "    shipments.sr_courier_id AS s_sr_courier_id,\n"
            + "    shipments.created_at AS s_created_at,\n"
            + "    shipments.company_id AS s_company_id,\n"
            + "    shipments.status AS s_status,\n"
            + "    shipments.awb AS s_awb,\n"
            + "    shipments.updated_at AS s_updated_at,\n"
            + "    shipments.awb_assign_date AS s_awb_assign_date,\n"
            + "    shipments.rto_initiated_date AS s_rto_initiated_date,\n"
            + "    shipments.rto_delivered_date AS s_rto_delivered_date,\n"
            + "    shipments.etd AS s_etd,\n"
            + "    shipments.pickup_scheduled_date AS s_pickup_scheduled_date,\n"
            + "    shipments.shipped_date AS s_shipped_date,\n"
            + "    shipments.delivered_date AS s_delivered_date,\n"
            + "    shipments.total AS s_total,\n"
            + "\n"
            + "    orders.id AS o_id,\n"
            + "    orders.total AS o_total,\n"
            + "    orders.net_total AS o_net_total,\n"
            + "    orders.customer_state AS o_customer_state,\n"
            + "    orders.customer_city AS o_customer_city,\n"
            + "    orders.customer_pincode AS o_customer_pincode,\n"
            + "    orders.created_at AS o_created_at,\n"
            + "    orders.payment_method AS o_payment_method,\n"
            + "    orders.sla AS o_sla,\n"
            + "    orders.shipping_method AS o_shipping_method,\n"
            + "    orders.channel_id AS o_channel_id,\n"
            + "    orders.company_id AS o_company_id,\n"
            + "\n"
            + "    COALESCE(awbs.id, ownkey_awbs.id) AS a_id,\n"
            + "    COALESCE(awbs.shipment_id, ownkey_awbs.shipment_id) AS a_shipment_id,\n"
            + "    COALESCE(awbs.applied_weight_amount, ownkey_awbs.applied_weight_amount) AS a_applied_weight_amount,\n"
            + "    COALESCE(awbs.charge_weight_amount, ownkey_awbs.charge_weight_amount) AS a_charge_weight_amount,\n"
            + "    COALESCE(awbs.awb_code, ownkey_awbs.awb_code) AS a_awb_code,\n"
            + "    COALESCE(awbs.cod, ownkey_awbs.cod) AS a_cod,\n"
            + "    CASE \n"
            + "        WHEN awbs.id IS NOT NULL THEN 'awbs'\n"
            + "        WHEN ownkey_awbs.id IS NOT NULL THEN 'ownkey_awbs'\n"
            + "        ELSE 'Unknown'\n"
            + "    END AS awbs_source,\n"
            + "\n"
            + "    awb_rates.awb_id AS ar_awb_id,\n"
            + "    awb_rates.zone AS ar_zone,\n"
            + "\n"
            + "    awb_metadata.ofd1 AS am_ofd1,\n"
            + "    awb_metadata.picked_up_date AS am_picked_up_date,\n"
            + "    awb_metadata.awb_code AS am_awb_code,\n"
            + "\n"
            + "    channels.id AS ch_id,\n"
            + "    channels.name AS ch_name,\n"
            + "    channels.base_channel_code AS ch_base_channel_code,\n"
            + "    channels.company_id AS ch_company_id,\n"
            + "\n"
            + "    base_channels.code AS bch_code,\n"
            + "    base_channels.name AS bch_name,\n"
            + "\n"
            + "    COALESCE(couriers.id, ownkey_couriers.id) AS co_id,\n"
            + "    COALESCE(couriers.mode, ownkey_couriers.mode) AS co_mode,\n"
            + "    CASE \n"
            + "        WHEN couriers.id IS NOT NULL THEN 'couriers'\n"
            + "        WHEN ownkey_couriers.id IS NOT NULL THEN 'ownkey_couriers'\n"
            + "        ELSE 'Unknown'\n"
            + "    END AS couriers_source\n"
            + "\n"
            + "FROM " + schema + ".shipments shipments\n"
            + "LEFT JOIN " + schema + ".awbs awbs\n"
            + "  ON shipments.id = awbs.shipment_id\n"
            + " AND shipments.awb = awbs.awb_code\n"
            + "LEFT JOIN " + schema + ".ownkey_awbs ownkey_awbs\n"
            + "  ON shipments.id = ownkey_awbs.shipment_id\n"
            + " AND shipments.awb = ownkey_awbs.awb_code\n"
            + "LEFT JOIN " + schema + ".orders orders\n"
            + "  ON shipments.order_id = orders.id\n"
            + "LEFT JOIN " + schema + ".channels channels\n"
            + "  ON channels.id = orders.channel_id\n"
            + " AND orders.company_id = channels.company_id\n"
            + "LEFT JOIN " + schema + ".base_channels base_channels\n"
            + "  ON channels.base_channel_code = base_channels.code\n"
            + "LEFT JOIN " + schema + ".awb_rates awb_rates\n"
            + "  ON awb_rates.awb_code = shipments.awb\n"
            + " AND awb_rates.awb_id = awbs.id\n"
            + "LEFT JOIN " + schema + ".couriers couriers\n"
            + "  ON couriers.id = shipments.sr_courier_id\n"
            + "LEFT JOIN " + schema + ".ownkey_couriers ownkey_couriers\n"
            + "  ON ownkey_couriers.id = shipments.sr_courier_id\n"
            + "LEFT JOIN " + schema + ".awb_metadata awb_metadata\n"
            + "  ON awb_metadata.awb_code = awbs.awb_code\n"
            + "  WHERE shipments.id IN (" + placeholders + ");";

        LOGGER.info("Querying DB for " + shipmentIds.size() + " shipments using schema: " + schema);

        long startTime = System.currentTimeMillis();

        try (Connection connection = dataSource.getConnection();
            PreparedStatement ps = connection.prepareStatement(query)) {

            int idx = 1;
            for (Long id : shipmentIds) ps.setLong(idx++, id);

            long startResultTime = System.currentTimeMillis();
            ResultSet rs = ps.executeQuery();
            LOGGER.info("Time taken to fetch DB records : {} ms", System.currentTimeMillis() - startResultTime);

            ResultSetMetaData rsmd = rs.getMetaData();
            int columnsCount = rsmd.getColumnCount();

            while (rs.next()) {
                Long shipmentId = rs.getLong("s_id");
                Map<String, Object> row = new HashMap<>();
                for (int i = 1; i <= columnsCount; i++) {
                    row.put(rsmd.getColumnLabel(i), rs.getObject(i));
                }
                results.put(shipmentId, row);
            }
            Set<Long> foundIds = results.keySet();
            List<Long> missingIds = shipmentIds.stream()
                .filter(id -> !foundIds.contains(id))
                .collect(Collectors.toList());

            if (!missingIds.isEmpty()) {
                LOGGER.warn("No data found in DB for few shipment IDs. Missing Ids: {}, Missing: {}", missingIds.size(), missingIds);
            }
        }
        LOGGER.info("Time Taken to Process DB call {} ms", System.currentTimeMillis() - startTime);

        return results;
    }
}
