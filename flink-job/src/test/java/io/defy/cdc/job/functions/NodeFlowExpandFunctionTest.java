package io.defy.cdc.job.functions;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import org.apache.flink.types.Row;
import org.apache.flink.util.Collector;
import org.junit.Test;
import static org.junit.Assert.*;

public class NodeFlowExpandFunctionTest {
    @Test public void expandsByTimesAndAlignsShortFlowArrays() {
        NodeFlowExpandFunction function = new NodeFlowExpandFunction();
        List<Row> rows = new ArrayList<>();
        function.setCollector(new Collector<Row>() {
            public void collect(Row row) { rows.add(row); }
            public void close() { }
        });
        function.eval("id", Instant.parse("2026-12-03T00:00:00Z"),
                new Instant[]{Instant.parse("2026-12-03T00:00:00Z"), Instant.parse("2026-12-03T00:05:00Z")},
                new Long[]{10L}, null, "node", "uid", "80", "vendor", "type", "isp", "idc");
        assertEquals(2, rows.size());
        assertEquals(1, rows.get(0).getField(9));
        assertEquals(10L, rows.get(0).getField(11));
        assertNull(rows.get(0).getField(12));
        assertEquals(2, rows.get(1).getField(9));
        assertNull(rows.get(1).getField(11));
    }
    @Test public void nullOrEmptyTimesEmitNothing() {
        NodeFlowExpandFunction function = new NodeFlowExpandFunction();
        List<Row> rows = new ArrayList<>();
        function.setCollector(new Collector<Row>() {
            public void collect(Row row) { rows.add(row); }
            public void close() { }
        });
        function.eval("id", null, null, null, null, null, null, null, null, null, null, null);
        function.eval("id", null, new Instant[0], null, null, null, null, null, null, null, null, null);
        assertTrue(rows.isEmpty());
    }
}
