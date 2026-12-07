package io.defy.cdc.datasource;

import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.AbstractMap;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** Reads table/column metadata over JDBC while keeping PostgreSQL schemas isolated. */
public final class JdbcMetadata {
    public static final String POSTGRESQL = "POSTGRESQL";
    public static final String DEFAULT_POSTGRES_SCHEMA = "public";
    private static final Set<String> SYSTEM_SCHEMAS = new HashSet<String>(Arrays.asList("pg_catalog", "information_schema", "pg_toast"));

    private JdbcMetadata() { }

    /** PostgreSQL defaults to public so existing callers keep working; other source types have no separate schema. */
    public static String resolveSchema(String type, String requested) {
        if (!POSTGRESQL.equals(type)) return null;
        String value = requested == null ? "" : requested.trim();
        return value.isEmpty() ? DEFAULT_POSTGRES_SCHEMA : value;
    }

    /** System schemas are never user-selectable: their tables would collide with user tables of the same name. */
    public static boolean userSchema(String schema) {
        return schema != null && !SYSTEM_SCHEMAS.contains(schema)
                && !schema.startsWith("pg_temp_") && !schema.startsWith("pg_toast_temp_");
    }

    /** JDBC metadata treats _ and % as wildcards, so "order_items" would also match "orderXitems". */
    public static String tablePattern(DatabaseMetaData metadata, String table) throws SQLException {
        String escape = metadata.getSearchStringEscape();
        if (escape == null || escape.isEmpty()) escape = "\\";
        StringBuilder pattern = new StringBuilder();
        for (int i = 0; i < table.length(); i++) {
            char current = table.charAt(i);
            if (current == '_' || current == '%' || escape.indexOf(current) >= 0) pattern.append(escape);
            pattern.append(current);
        }
        return pattern.toString();
    }

    /** Lists user tables of every schema; PostgreSQL entries carry the owning schema so same-name tables stay distinguishable. */
    public static List<Map<String, Object>> tables(Connection connection, String type, String database) throws SQLException {
        DatabaseMetaData metadata = connection.getMetaData();
        // A null schema pattern lists every schema; system schemas are filtered out below.
        ResultSet rows = metadata.getTables(database, null, "%", new String[]{"TABLE"});
        try {
            List<Map<String, Object>> tables = new ArrayList<Map<String, Object>>();
            while (rows.next()) {
                String schema = rows.getString("TABLE_SCHEM");
                if (POSTGRESQL.equals(type) && !userSchema(schema)) continue;
                Map<String, Object> table = new LinkedHashMap<String, Object>();
                table.put("name", rows.getString("TABLE_NAME"));
                if (POSTGRESQL.equals(type)) table.put("schema", schema);
                tables.add(table);
            }
            return tables;
        } finally { rows.close(); }
    }

    /** Columns and primary keys of one table, always queried with the same resolved schema. */
    public static Map<String, Object> schema(Connection connection, String type, String database, String table, String requestedSchema) throws SQLException {
        DatabaseMetaData metadata = connection.getMetaData();
        String schema = resolveSchema(type, requestedSchema);
        List<Map<String, Object>> fields = new ArrayList<Map<String, Object>>();
        ResultSet columns = metadata.getColumns(database, schema, tablePattern(metadata, table), null);
        try {
            while (columns.next()) {
                Map<String, Object> field = new LinkedHashMap<String, Object>();
                field.put("name", columns.getString("COLUMN_NAME"));
                field.put("type", columns.getString("TYPE_NAME"));
                field.put("nullable", columns.getInt("NULLABLE") != DatabaseMetaData.columnNoNulls);
                fields.add(field);
            }
        } finally { columns.close(); }
        List<Map.Entry<Integer, String>> orderedKeys = new ArrayList<Map.Entry<Integer, String>>();
        ResultSet keys = metadata.getPrimaryKeys(database, schema, table);
        try {
            while (keys.next()) orderedKeys.add(new AbstractMap.SimpleEntry<Integer, String>(keys.getInt("KEY_SEQ"), keys.getString("COLUMN_NAME")));
        } finally { keys.close(); }
        Collections.sort(orderedKeys, new Comparator<Map.Entry<Integer, String>>() {
            public int compare(Map.Entry<Integer, String> left, Map.Entry<Integer, String> right) { return left.getKey().compareTo(right.getKey()); }
        });
        List<String> primaryKeys = new ArrayList<String>();
        for (Map.Entry<Integer, String> key : orderedKeys) primaryKeys.add(key.getValue());
        Map<String, Object> result = new LinkedHashMap<String, Object>();
        result.put("fields", fields);
        result.put("primaryKeys", primaryKeys);
        return result;
    }
}
