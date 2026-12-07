package io.defy.cdc.job.functions;

import java.time.Instant;
import org.apache.flink.table.annotation.DataTypeHint;
import org.apache.flink.table.annotation.FunctionHint;
import org.apache.flink.table.functions.TableFunction;
import org.apache.flink.types.Row;

/** Stateless, deterministic expansion. Changelog row kinds are propagated by Flink's correlate operator. */
@FunctionHint(output = @DataTypeHint("ROW<_id STRING, `day` TIMESTAMP_LTZ(3), node_id STRING, uid STRING, port STRING, vendor STRING, node_type STRING, isp STRING, idc_id STRING, array_idx INT, ts TIMESTAMP_LTZ(3), in_flow BIGINT, out_flow BIGINT>"))
public class NodeFlowExpandFunction extends TableFunction<Row> {
    public void eval(String id,
                     @DataTypeHint("TIMESTAMP_LTZ(3)") Instant day,
                     @DataTypeHint("ARRAY<TIMESTAMP_LTZ(3)>") Instant[] times,
                     Long[] inFlow, Long[] outFlow,
                     String nodeId, String uid, String port, String vendor,
                     String nodeType, String isp, String idcId) {
        if (times == null) return;
        // Do not silently truncate to 288: emit all input positions if the source grows.
        for (int i = 0; i < times.length; i++) {
            collect(Row.of(id, day, nodeId, uid, port, vendor, nodeType, isp, idcId,
                    i + 1, times[i], valueAt(inFlow, i), valueAt(outFlow, i)));
        }
    }

    private static Long valueAt(Long[] values, int i) {
        return values == null || i >= values.length ? null : values[i];
    }
}
