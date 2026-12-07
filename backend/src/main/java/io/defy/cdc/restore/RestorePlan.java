package io.defy.cdc.restore;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/**
 * 一次任务启动使用的状态来源。
 *
 * <p>冷启动不携带任何恢复参数；恢复计划必须包含经验证的具体路径，来源可以是自动决策或操作员显式选择。
 * 恢复失败不会退化为冷启动。
 *
 * <p>同一个计划被翻译成两种部署模式的参数：
 * <ul>
 *   <li>session：Flink REST {@code POST /jars/:jarid/run} 的 {@code savepointPath} /
 *       {@code allowNonRestoredState} 字段。{@code -s} 只存在于命令行，写进 program args 无效；</li>
 *   <li>yarn-application：{@code flink run-application} 不支持 {@code -s}，只能通过
 *       {@code execution.savepoint.path} / {@code execution.savepoint.ignore-unclaimed-state} 配置项指定。</li>
 * </ul>
 */
public final class RestorePlan {
    public enum Source {
        COLD_START("cold-start"), CHECKPOINT("checkpoint"), SAVEPOINT("savepoint");

        private final String apiValue;
        Source(String apiValue) { this.apiValue = apiValue; }

        public String apiValue() { return apiValue; }

        static Source parse(Object value) {
            String text = value == null ? "" : String.valueOf(value).trim().toLowerCase(Locale.ROOT).replace("-", "").replace("_", "");
            if (text.isEmpty() || "coldstart".equals(text) || "none".equals(text)) return COLD_START;
            if ("checkpoint".equals(text)) return CHECKPOINT;
            if ("savepoint".equals(text)) return SAVEPOINT;
            throw new IllegalArgumentException("未知的启动方式: " + value + "，可选 cold-start、checkpoint、savepoint");
        }
    }

    private static final RestorePlan COLD_START = new RestorePlan(Source.COLD_START, null, false);
    private static final List<String> SCHEMES = Collections.unmodifiableList(Arrays.asList("file:", "s3:", "s3a:", "hdfs:", "oss:", "viewfs:"));
    private static final String SAVEPOINT_PREFIX = "savepoint-";

    private final Source source;
    private final String statePath;
    private final boolean allowNonRestoredState;

    private RestorePlan(Source source, String statePath, boolean allowNonRestoredState) {
        this.source = source;
        this.statePath = statePath;
        this.allowNonRestoredState = allowNonRestoredState;
    }

    public static RestorePlan coldStart() { return COLD_START; }

    /** 解析启动请求体：{@code {"mode":"checkpoint","statePath":"...","allowNonRestoredState":false}}。 */
    public static RestorePlan parse(Map<String, Object> body, TaskStateLocations locations) {
        if (body == null) return COLD_START;
        return of(Source.parse(body.get("mode")), text(body.get("statePath")), flag(body.get("allowNonRestoredState")), locations);
    }

    public static RestorePlan of(Source source, String statePath, boolean allowNonRestoredState, TaskStateLocations locations) {
        if (source == null || source == Source.COLD_START) {
            if (!(statePath == null || statePath.trim().isEmpty())) throw new IllegalArgumentException("冷启动不能指定恢复路径");
            if (allowNonRestoredState) throw new IllegalArgumentException("冷启动不能忽略未恢复状态");
            return COLD_START;
        }
        String path = normalize(statePath);
        if (source == Source.CHECKPOINT) {
            if (!TaskStateLocations.lastSegment(path).matches("chk-\\d+")) {
                throw new IllegalArgumentException("Checkpoint 恢复路径必须指向具体的 chk-<编号> 目录，例如 " + locations.checkpointDir() + "/<原 Flink Job ID>/chk-12");
            }
            if (!locations.containsCheckpoint(path)) {
                throw new IllegalArgumentException("Checkpoint 恢复路径不在本任务的 Checkpoint 目录 " + locations.checkpointDir() + " 下");
            }
        }
        if (source == Source.SAVEPOINT && !locations.containsSavepoint(path)) {
            throw new IllegalArgumentException("Savepoint 恢复路径必须是具体的 savepoint-* 目录，且位于 Savepoint 目录 "
                    + (locations.savepointDir().isEmpty() ? "（未配置 flink.savepoint-dir）" : locations.savepointDir())
                    + " 或本任务 Checkpoint 目录 " + locations.checkpointDir() + " 下");
        }
        return new RestorePlan(source, path, allowNonRestoredState);
    }

    public Source source() { return source; }

    public boolean restores() { return source != Source.COLD_START; }

    public String statePath() { return statePath; }

    public boolean allowNonRestoredState() { return allowNonRestoredState; }

    /** Flink REST {@code POST /jars/:jarid/run} 中与状态恢复相关的字段；冷启动为空。 */
    public Map<String, Object> flinkRestRunFields() {
        Map<String, Object> fields = new LinkedHashMap<>();
        if (!restores()) return fields;
        fields.put("savepointPath", statePath);
        fields.put("allowNonRestoredState", Boolean.valueOf(allowNonRestoredState));
        return fields;
    }

    /** {@code flink run-application} 的 {@code -D} 配置项（key=value）；冷启动为空。 */
    public List<String> yarnConfigOptions() {
        List<String> options = new ArrayList<>();
        if (!restores()) return options;
        options.add("execution.savepoint.path=" + statePath);
        options.add("execution.savepoint.ignore-unclaimed-state=" + allowNonRestoredState);
        return options;
    }

    /** 回给操作员的恢复描述，用于启动响应与日志。 */
    public Map<String, Object> describe() {
        Map<String, Object> describe = new LinkedHashMap<>();
        describe.put("mode", source.apiValue());
        describe.put("statePath", statePath);
        describe.put("allowNonRestoredState", Boolean.valueOf(allowNonRestoredState));
        return describe;
    }

    private static String normalize(String raw) {
        String path = raw == null ? "" : raw.trim();
        if (path.isEmpty()) throw new IllegalArgumentException("必须显式指定已完成的状态路径，平台不会自动选择最新 checkpoint/savepoint");
        for (int i = 0; i < path.length(); i++) {
            char c = path.charAt(i);
            if (c <= ' ' || c == '\\' || c == '"' || c == '\'' || c == '`' || c == '$' || c == ';' || c == '|') {
                throw new IllegalArgumentException("恢复路径包含不允许的字符");
            }
        }
        String lower = path.toLowerCase(Locale.ROOT);
        if (path.contains("..")) throw new IllegalArgumentException("恢复路径不能包含 ..");
        if (lower.contains("latest") || lower.contains("newest")) {
            throw new IllegalArgumentException("恢复路径必须指向具体的 chk-<编号> 或 savepoint-* 目录，不能用 latest/newest 让平台挑最新状态");
        }
        boolean absolute = false;
        for (String scheme : SCHEMES) {
            if (lower.startsWith(scheme)) { absolute = true; break; }
        }
        if (!absolute) throw new IllegalArgumentException("恢复路径必须以 file:/s3:/s3a:/hdfs:/oss:/viewfs: 开头");
        while (path.endsWith("/")) path = path.substring(0, path.length() - 1);
        return path;
    }

    private static String text(Object value) { return value == null ? null : String.valueOf(value); }

    private static boolean flag(Object value) {
        if (value == null) return false;
        String text = String.valueOf(value).trim();
        if (text.isEmpty()) return false;
        if (!"true".equalsIgnoreCase(text) && !"false".equalsIgnoreCase(text)) throw new IllegalArgumentException("allowNonRestoredState 必须是 true 或 false");
        return Boolean.parseBoolean(text);
    }
}
