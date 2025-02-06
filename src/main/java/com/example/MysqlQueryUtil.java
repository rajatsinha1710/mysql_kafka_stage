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

    public static Map<String, Object> queryWithPrefix(String tableName, String columnName, Object value, String prefix, List<String> selectedFields) {
        String fieldsClause = selectedFields.stream()
                .map(field -> "`" + field + "`") // Add backticks for safety
                .collect(Collectors.joining(", "));

        String query = "SELECT " + fieldsClause + " FROM `" + tableName + "` WHERE `" + columnName + "` = ?";

        Map<String, Object> result = new HashMap<>();
        try (Connection connection = dataSource.getConnection();
             PreparedStatement preparedStatement = connection.prepareStatement(query)) {

            preparedStatement.setObject(1, value);
            ResultSet resultSet = preparedStatement.executeQuery();

            if (resultSet.next()) {
                int columnCount = resultSet.getMetaData().getColumnCount();
                for (int i = 1; i <= columnCount; i++) {
                    String columnNameResult = resultSet.getMetaData().getColumnName(i);
                    Object columnValue = resultSet.getObject(i);
                    result.put(prefix + columnNameResult, columnValue);
                }
            }
        } catch (Exception e) {
            LOGGER.severe("Error querying MySQL: " + e.getMessage());
            result.put(prefix + "error", e.getMessage());
        }
        return result;
    }
}