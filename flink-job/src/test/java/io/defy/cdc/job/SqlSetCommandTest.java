package io.defy.cdc.job;

import org.apache.flink.configuration.Configuration;
import org.junit.Test;
import static org.junit.Assert.*;

public class SqlSetCommandTest {
    @Test public void appliesSetBeforeSqlAndLastValueWins() {
        Configuration config = new Configuration();
        int regular = 0;
        for (String sql : CdcJobMain.SqlScript.split("-- config\nSET 'table.exec.sink.upsert-materialize' = 'AUTO';\n/* override */ set 'table.exec.sink.upsert-materialize' = 'NONE'; CREATE TABLE t (a INT); -- trailing")) {
            if (!SqlSetCommand.apply(sql, config)) regular++;
        }
        assertEquals("NONE", config.getString("table.exec.sink.upsert-materialize", ""));
        assertEquals(1, regular);
    }
    @Test public void handlesCommentsQuotesAndSemicolons() {
        Configuration config = new Configuration();
        String[] statements = CdcJobMain.SqlScript.split("SET /*x*/ 'table.exec.test' = 'a''b;--/*c*/'; SELECT 'SET';");
        assertEquals(3, statements.length);
        assertTrue(SqlSetCommand.apply(statements[0], config));
        assertEquals("a'b;--/*c*/", config.getString("table.exec.test", ""));
        assertFalse(SqlSetCommand.apply(statements[1], config));
    }
    @Test public void rejectsMalformedAndProtectedSettings() {
        for (String sql : new String[]{"SET", "SET 'key'", "SET table.exec.test = true", "SET 'state.backend.type' = 'rocksdb'", "SET 'execution.savepoint.path' = 'file:/x'", "SET 'jobmanager.memory.process.size' = '4g'", "SET 'table.exec.test' = 'x' garbage"}) {
            Configuration config = new Configuration();
            try { SqlSetCommand.apply(sql, config); fail(sql); }
            catch (IllegalArgumentException expected) { assertTrue(config.toMap().isEmpty()); }
        }
    }
}
