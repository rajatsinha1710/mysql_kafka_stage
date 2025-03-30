package com.shiprocket.flink.util;

import com.shiprocket.flink.db.HikariCPManager;
import java.sql.Connection;
import java.sql.Date;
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

public class MysqlQueryUtil {

    private static final Logger LOGGER = LoggerFactory.getLogger(MysqlQueryUtil.class.getName());
    private static final DataSource dataSource = HikariCPManager.getDataSource();

    private static final Set<String> DATE_FIELDS = Set.of(
        "s_created_at",
        "s_updated_at",
        "s_awb_assign_date",
        "s_rto_initiated_date",
        "s_rto_delivered_date",
        "s_etd"
        // Add other date fields as needed
    );

    public static Date handleField(ResultSet resultSet, String columnName) throws SQLException {
        // Check if the column name is in the list of date fields
        if (DATE_FIELDS.contains(columnName)) {
            Date dateValue = resultSet.getDate(columnName);

            // Check if the date is invalid (e.g., '0000-00-00') and set it to null
            if (dateValue != null && dateValue.equals(Date.valueOf("0000-00-00"))) {
                return null;  // Return null if the date is invalid
            }

            return dateValue;  // Otherwise, return the valid date
        }

        // If the column is not a date field, just return null (or handle other types)
        return resultSet.getDate(columnName);
    }

    // Output should be shipment Id to Row. Map<String, Map<String, Object> >
    public static Map<Long, Map<String, Object>> queryForBatchEnrichment(List<Long> shipmentIds)
        throws SQLException {
        Map<Long, Map<String, Object>> results = new HashMap<>();

        if (shipmentIds.isEmpty()) return results;

        String placeholders = shipmentIds.stream().map(id -> "?").collect(Collectors.joining(","));
        String query = "select  \n"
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
            + "\n"
            + "    awbs.id AS a_id,\n"
            + "    awbs.shipment_id AS a_shipment_id,\n"
            + "    awbs.applied_weight_amount AS a_applied_weight_amount,\n"
            + "    awbs.charge_weight_amount AS a_charge_weight_amount,\n"
            + "    awbs.awb_code AS a_awb_code,\n"
            + "\n"
            + "    awb_rates.awb_id AS ar_awb_id,\n"
            + "    awb_rates.zone AS ar_zone\n"
            + "\n"
            + "    from shipments \n"
            + "    left join orders on orders.id = shipments.order_id\n"
            + "    left join awbs on awbs.shipment_id = shipments.id and awbs.awb_code=shipments.awb\n"
            + "    left join awb_rates on awb_rates.awb_id = awbs.id \n"
            + "    where shipments.id in (" + placeholders + ")";

        LOGGER.info("Querying DB for " + shipmentIds.size() + " shipments");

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
        }
        LOGGER.info("Time Taken to Process DB call {} ms", System.currentTimeMillis() - startTime);

        return results;
    }
}
