package com.example;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.logging.Logger;
import java.util.stream.Collectors;
import javax.sql.DataSource;

public class MysqlQueryUtil{

    private static final Logger LOGGER = Logger.getLogger(MysqlQueryUtil.class.getName());
    private static final DataSource dataSource = HikariCPManager.getDataSource();

    public static Map<String, Object> queryWithPrefix(String tableName, List<String> columns, List<List<Object>> valuesList, String prefix, List<String> selectedFields) {
        Map<String, Object> result = new HashMap<>();

        LOGGER.info("Starting queryWithPrefix for table: " + tableName + " with selected fields: " + selectedFields);

        if (valuesList.isEmpty() || valuesList.stream().allMatch(List::isEmpty)) {
            LOGGER.warning("No values provided for query. Returning empty result.");
            return result;
        }

        if (!isValidTableName(tableName)) {
            LOGGER.severe("Invalid table name: " + tableName);
            return result;
        }

        String fieldsClause = selectedFields.stream()
            .map(field -> "`" + field + "`") // Add backticks for column safety
            .collect(Collectors.joining(", "));

        StringBuilder whereClause = new StringBuilder();
        for (int i = 0; i < columns.size(); i++) {
            String column = columns.get(i);
            List<Object> values = valuesList.get(i);
            if (!values.isEmpty()) {
                String placeholders = values.stream().map(v -> "?").collect(Collectors.joining(", "));
                if (!placeholders.isEmpty()) {  // Ensure valid SQL
                    if (whereClause.length() > 0) {
                        whereClause.append(" AND ");
                    }
                    whereClause.append("`").append(column).append("` IN (").append(placeholders).append(")");
                }
            }
        }

        if (whereClause.length() == 0) {
            LOGGER.warning("No valid conditions in WHERE clause. Returning empty result.");
            return result;
        }

        String query = "SELECT " + fieldsClause + " FROM `" + tableName + "` WHERE " + whereClause;
        LOGGER.info("Constructed Query: " + query);

        try (Connection connection = dataSource.getConnection();
            PreparedStatement preparedStatement = connection.prepareStatement(query)) {

            int index = 1;
            for (int i = 0; i < columns.size(); i++) {
                List<Object> values = valuesList.get(i);
                if (!values.isEmpty()) {
                    for (Object value : values) {
                        preparedStatement.setObject(index++, value);
                    }
                }
            }
            LOGGER.info("Prepared statement parameters set. Total parameters: " + (index - 1));
            LOGGER.info("Executing query now...");

            ResultSet resultSet = preparedStatement.executeQuery();
            int rowCount = 0;
            while (resultSet.next()) {
                rowCount++;
                for (String field : selectedFields) {
                    result.put(prefix + field, resultSet.getObject(field));
                }
            }
            LOGGER.info("Query executed successfully. Number of rows retrieved: " + rowCount);
        } catch (Exception e) {
            LOGGER.severe("Error querying MySQL: " + e.getMessage());
            result.put(prefix + "error", e.getMessage());
        }
        return result;
    }

    private static boolean isValidTableName(String tableName) {
        List<String> allowedTables = List.of("orders", "awbs", "awb_rates"); // Add valid table names
        return allowedTables.contains(tableName);
    }
}