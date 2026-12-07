package io.defy.cdc.restore;

import java.net.URI;
import java.util.Map;

/** Validates remote checkpoint evidence, never selects state from directory names alone. */
public final class AutomaticRestore {
    private AutomaticRestore() { }

    public static RestorePlan completed(String job, Map stats, TaskStateLocations locations) {
        if (stats == null || !(stats.get("latest") instanceof Map)) return null;
        Object value = ((Map) stats.get("latest")).get("completed");
        if (value == null) return null;
        if (!(value instanceof Map)) throw new IllegalStateException("无效的 checkpoint 报告");
        Map cp = (Map) value;
        Object id = cp.get("id");
        if (!(id instanceof Integer || id instanceof Long) || ((Number) id).longValue() < 0
                || !"COMPLETED".equals(cp.get("status")) || !Boolean.FALSE.equals(cp.get("discarded"))
                || !Boolean.FALSE.equals(cp.get("is_savepoint"))) throw new IllegalStateException("Checkpoint 未确认完成或已丢弃");
        String expected = locations.checkpointDir() + "/" + job + "/chk-" + ((Number) id).longValue();
        if (!(cp.get("external_path") instanceof String)
                || !URI.create(expected).equals(URI.create((String) cp.get("external_path"))))
            throw new IllegalStateException("Checkpoint 路径不属于本次作业");
        return RestorePlan.of(RestorePlan.Source.CHECKPOINT, expected, false, locations);
    }
}
