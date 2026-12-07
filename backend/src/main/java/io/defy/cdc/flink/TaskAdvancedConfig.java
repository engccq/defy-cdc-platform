package io.defy.cdc.flink;

import java.util.Map;

/** Validated optional task overrides; null means inherit platform defaults. */
public final class TaskAdvancedConfig {
    private TaskAdvancedConfig() { }
    public static void validate(Map<String,Object> body) {
        Object backend = body.get("stateBackend");
        String type = backend == null ? "" : backend.toString().trim();
        if (!type.isEmpty() && !type.equals("hashmap") && !type.equals("rocksdb"))
            throw new IllegalArgumentException("状态后端只能是 hashmap、rocksdb 或留空");
        body.put("stateBackend", type.isEmpty() ? null : type);
        Object incremental = body.get("checkpointIncremental");
        if (incremental != null && !(incremental instanceof Boolean))
            throw new IllegalArgumentException("增量 Checkpoint 必须是布尔值或留空");
        if ("hashmap".equals(type) && Boolean.TRUE.equals(incremental))
            throw new IllegalArgumentException("HashMap 不支持增量 Checkpoint，请选择 RocksDB 或清空增量设置");
        number(body, "checkpointTimeoutMs", 1000, 86400000);
        number(body, "checkpointMinPauseMs", 0, 86400000);
        number(body, "checkpointTolerableFailures", 0, 1000);
    }
    private static void number(Map<String,Object> body, String key, int min, int max) {
        Object value = body.get(key);
        if (value == null || value.toString().trim().isEmpty()) { body.put(key, null); return; }
        try {
            int n = Integer.parseInt(value.toString());
            if (n >= min && n <= max) { body.put(key, n); return; }
        } catch (NumberFormatException ignored) { }
        throw new IllegalArgumentException(key + " 必须是 " + min + " 到 " + max + " 之间的整数或留空");
    }
    public static String value(Map<String,Object> task, String key, String fallback, String suffix) {
        Object v = task.get(key);
        return v == null ? fallback : v.toString() + suffix;
    }
}
