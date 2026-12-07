package io.defy.cdc.flink;

import io.defy.cdc.service.SyncTaskService;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.mock.env.MockEnvironment;
import org.springframework.test.util.ReflectionTestUtils;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.mock;

/** Binding validation must distinguish a target table from its optional column list. */
class InsertTargetBindingTest {
    private final SyncTaskService service = new SyncTaskService(mock(JdbcTemplate.class),
            mock(FlinkRestClient.class), mock(YarnApplicationClient.class), new MockEnvironment());

    private boolean accepts(String sql) {
        return Boolean.TRUE.equals(ReflectionTestUtils.invokeMethod(service, "hasExpectedInsert", sql,
                "cc", "jarvis_charge_switch_5min"));
    }

    @Test void acceptsExplicitColumnsAndExistingForms() {
        String target = "lake.cc.jarvis_charge_switch_5min";
        assertTrue(accepts("INSERT INTO " + target + " SELECT * FROM v"));
        assertTrue(accepts("INSERT INTO " + target + " (_id, `day`, ts) SELECT _id, `day`, ts FROM v;"));
        assertTrue(accepts("INSERT INTO " + target + "(_id,ts) VALUES ('a', NULL);"));
        assertTrue(accepts("INSERT INTO `lake` . `cc` . `jarvis_charge_switch_5min`\n(\n`_id`,\n`day`\n)\nSELECT _id, `day` FROM v;"));
        assertTrue(accepts("USE CATALOG lake; INSERT INTO cc.jarvis_charge_switch_5min (_id) SELECT _id FROM v;"));
        assertTrue(accepts("-- target columns\nINSERT INTO " + target + " (_id, /* time */ ts) SELECT _id, ts FROM v;"));
    }

    @Test void rejectsWrongTargetsAndAdditionalWrites() {
        assertFalse(accepts("INSERT INTO lake.cc.other (_id) SELECT _id FROM v"));
        assertFalse(accepts("INSERT INTO other.cc.jarvis_charge_switch_5min (_id) SELECT _id FROM v"));
        assertFalse(accepts("INSERT INTO cc.jarvis_charge_switch_5min (_id) SELECT _id FROM v"));
        assertFalse(accepts("INSERT INTO lake.cc.jarvis_charge_switch_5min (_id) SELECT _id FROM v; INSERT INTO lake.cc.other SELECT * FROM v"));
        assertFalse(accepts("INSERT INTO lake.cc.jarvis_charge_switch_5min (_id) SELECT _id FROM v; INSERT INTO lake.cc.jarvis_charge_switch_5min SELECT * FROM v"));
        assertFalse(accepts("EXECUTE STATEMENT SET BEGIN INSERT INTO lake.cc.jarvis_charge_switch_5min SELECT * FROM v; END"));
    }

    @Test void rejectsMalformedColumnListsInsteadOfStrippingArbitraryParentheses() {
        for (String columns : new String[]{"()", "(_id,)", "(,ts)", "(_id ts)", "(fn(ts))", "(_id", "(_id))"}) {
            assertFalse(accepts("INSERT INTO lake.cc.jarvis_charge_switch_5min " + columns + " SELECT * FROM v"), columns);
        }
    }
}
