package io.defy.cdc.datasource;

import org.junit.jupiter.api.Test;

import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class JdbcMetadataTest {

    @Test
    void postgresSchemaDefaultsToPublicAndOtherTypesHaveNoSchema() {
        assertEquals("public", JdbcMetadata.resolveSchema("POSTGRESQL", null));
        assertEquals("public", JdbcMetadata.resolveSchema("POSTGRESQL", "   "));
        assertEquals("analytics", JdbcMetadata.resolveSchema("POSTGRESQL", "  analytics "));
        assertNull(JdbcMetadata.resolveSchema("MYSQL", "analytics"));
    }

    @Test
    void onlyUserSchemasAreListed() {
        assertTrue(JdbcMetadata.userSchema("analytics"));
        assertFalse(JdbcMetadata.userSchema("pg_catalog"));
        assertFalse(JdbcMetadata.userSchema("information_schema"));
        assertFalse(JdbcMetadata.userSchema("pg_toast"));
        assertFalse(JdbcMetadata.userSchema("pg_temp_3"));
        assertFalse(JdbcMetadata.userSchema(null));
    }

    @Test
    void underscoreInTableNameIsEscapedSoSameNameTablesStayApart() throws SQLException {
        DatabaseMetaData metadata = mock(DatabaseMetaData.class);
        when(metadata.getSearchStringEscape()).thenReturn("\\");
        assertEquals("order\\_items", JdbcMetadata.tablePattern(metadata, "order_items"));
        assertEquals("50\\%", JdbcMetadata.tablePattern(metadata, "50%"));
        assertEquals("orders", JdbcMetadata.tablePattern(metadata, "orders"));
    }

    @Test
    void tablesCarryTheirPostgresSchemaAndHideSystemTables() throws SQLException {
        DatabaseMetaData metadata = mock(DatabaseMetaData.class);
        ResultSet tableRows = rows(
                new String[]{"TABLE_SCHEM", "TABLE_NAME"},
                new Object[]{"public", "orders"},
                new Object[]{"analytics", "orders"},
                new Object[]{"pg_catalog", "pg_class"});
        when(metadata.getTables(eq("shop"), isNull(), eq("%"), eq(new String[]{"TABLE"}))).thenReturn(tableRows);
        Connection connection = connectionWith(metadata);

        List<Map<String, Object>> tables = JdbcMetadata.tables(connection, "POSTGRESQL", "shop");

        assertEquals(2, tables.size());
        assertEquals("public", tables.get(0).get("schema"));
        assertEquals("orders", tables.get(0).get("name"));
        assertEquals("analytics", tables.get(1).get("schema"));
        assertEquals("orders", tables.get(1).get("name"));
    }

    @Test
    void mysqlTablesKeepWorkingWithoutSchemaKey() throws SQLException {
        DatabaseMetaData metadata = mock(DatabaseMetaData.class);
        ResultSet tableRows = rows(
                new String[]{"TABLE_SCHEM", "TABLE_NAME"},
                new Object[]{null, "order_items"});
        when(metadata.getTables(eq("shop"), isNull(), eq("%"), eq(new String[]{"TABLE"}))).thenReturn(tableRows);
        Connection connection = connectionWith(metadata);

        List<Map<String, Object>> tables = JdbcMetadata.tables(connection, "MYSQL", "shop");

        assertEquals(1, tables.size());
        assertEquals("order_items", tables.get(0).get("name"));
        assertFalse(tables.get(0).containsKey("schema"));
    }

    @Test
    void columnsAndPrimaryKeysUseTheSameNonPublicSchema() throws SQLException {
        DatabaseMetaData metadata = mock(DatabaseMetaData.class);
        when(metadata.getSearchStringEscape()).thenReturn("\\");
        ResultSet columnRows = rows(
                new String[]{"COLUMN_NAME", "TYPE_NAME", "NULLABLE"},
                new Object[]{"tenant_id", "int4", DatabaseMetaData.columnNoNulls},
                new Object[]{"id", "int8", DatabaseMetaData.columnNoNulls},
                new Object[]{"note", "text", DatabaseMetaData.columnNullable});
        ResultSet keyRows = rows(
                new String[]{"COLUMN_NAME", "KEY_SEQ"},
                new Object[]{"id", 2},
                new Object[]{"tenant_id", 1});
        when(metadata.getColumns(eq("shop"), eq("analytics"), eq("order\\_items"), isNull())).thenReturn(columnRows);
        when(metadata.getPrimaryKeys(eq("shop"), eq("analytics"), eq("order_items"))).thenReturn(keyRows);
        Connection connection = connectionWith(metadata);

        Map<String, Object> schema = JdbcMetadata.schema(connection, "POSTGRESQL", "shop", "order_items", "analytics");

        verify(metadata).getColumns(eq("shop"), eq("analytics"), eq("order\\_items"), isNull());
        verify(metadata).getPrimaryKeys(eq("shop"), eq("analytics"), eq("order_items"));
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> fields = (List<Map<String, Object>>) schema.get("fields");
        assertEquals(Arrays.asList("tenant_id", "id", "note"), Arrays.asList(fields.get(0).get("name"), fields.get(1).get("name"), fields.get(2).get("name")));
        assertEquals(false, fields.get(0).get("nullable"));
        assertEquals(true, fields.get(2).get("nullable"));
        assertEquals(Arrays.asList("tenant_id", "id"), schema.get("primaryKeys"));
    }

    @Test
    void columnsFallBackToPublicWhenNoSchemaIsRequested() throws SQLException {
        DatabaseMetaData metadata = mock(DatabaseMetaData.class);
        when(metadata.getSearchStringEscape()).thenReturn("\\");
        ResultSet columnRows = rows(
                new String[]{"COLUMN_NAME", "TYPE_NAME", "NULLABLE"},
                new Object[]{"id", "int8", DatabaseMetaData.columnNoNulls});
        ResultSet keyRows = rows(
                new String[]{"COLUMN_NAME", "KEY_SEQ"},
                new Object[]{"id", 1});
        when(metadata.getColumns(eq("shop"), eq("public"), eq("orders"), isNull())).thenReturn(columnRows);
        when(metadata.getPrimaryKeys(eq("shop"), eq("public"), eq("orders"))).thenReturn(keyRows);
        Connection connection = connectionWith(metadata);

        Map<String, Object> schema = JdbcMetadata.schema(connection, "POSTGRESQL", "shop", "orders", null);

        verify(metadata).getColumns(eq("shop"), eq("public"), eq("orders"), isNull());
        verify(metadata).getPrimaryKeys(eq("shop"), eq("public"), eq("orders"));
        assertEquals(Arrays.asList("id"), schema.get("primaryKeys"));
    }

    private static Connection connectionWith(DatabaseMetaData metadata) throws SQLException {
        Connection connection = mock(Connection.class);
        when(connection.getMetaData()).thenReturn(metadata);
        return connection;
    }

    /** Cheap ResultSet stub: one row per Object[] with the given column labels. */
    private static ResultSet rows(String[] labels, Object[]... values) throws SQLException {
        List<Map<String, Object>> rows = new ArrayList<Map<String, Object>>();
        for (Object[] value : values) {
            Map<String, Object> row = new LinkedHashMap<String, Object>();
            for (int i = 0; i < labels.length; i++) row.put(labels[i], value[i]);
            rows.add(row);
        }
        ResultSet resultSet = mock(ResultSet.class);
        AtomicInteger index = new AtomicInteger(-1);
        when(resultSet.next()).thenAnswer(invocation -> index.incrementAndGet() < rows.size());
        when(resultSet.getString(anyString())).thenAnswer(invocation -> {
            Object value = rows.get(index.get()).get((String) invocation.getArgument(0));
            return value == null ? null : String.valueOf(value);
        });
        when(resultSet.getInt(anyString())).thenAnswer(invocation -> {
            Object value = rows.get(index.get()).get((String) invocation.getArgument(0));
            return value == null ? 0 : ((Number) value).intValue();
        });
        return resultSet;
    }
}
