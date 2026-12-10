package io.defy.cdc.job;

import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.TableEnvironment;
import io.defy.cdc.job.functions.NodeFlowExpandFunction;

import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.HashMap;
import java.util.Map;

/** Configuration-driven Flink SQL runtime. The platform supplies a SQL script; this class does not encode business logic. */
public final class CdcJobMain {
    private CdcJobMain() { }

    public static void main(String[] args) {
        Arguments options = new Arguments(args);
        String sql = options.required("sql-base64");
        String script = new String(Base64.getDecoder().decode(sql), StandardCharsets.UTF_8);
        StreamExecutionEnvironment stream = StreamExecutionEnvironment.getExecutionEnvironment();
        configureCheckpointing(stream, options);
        TableEnvironment table = StreamTableEnvironment.create(stream, EnvironmentSettings.newInstance().inStreamingMode().build());
        Configuration configuration = table.getConfig().getConfiguration();
        setIfPresent(table, "pipeline.name", options.value("job-name", ""));
        configuration.setString("restart-strategy.type", "fixed-delay");
        configuration.setInteger("restart-strategy.fixed-delay.attempts", Integer.parseInt(options.value("restart-attempts", "10")));
        configuration.setString("restart-strategy.fixed-delay.delay", options.value("restart-delay", "30 s"));
        setIfPresent(table, "state.backend.type", options.value("state-backend", ""));
        setIfPresent(table, "state.savepoints.dir", options.value("savepoint-dir", ""));
        configuration.setInteger("parallelism.default", Integer.parseInt(options.value("parallelism", "1")));
        setIfPresent(table, "fs.s3a.endpoint", options.value("kodo-endpoint", ""));
        setIfPresent(table, "fs.s3a.access.key", options.value("kodo-access-key", ""));
        setIfPresent(table, "fs.s3a.secret.key", options.value("kodo-secret-key", ""));
        setIfPresent(table, "fs.s3a.path.style.access", options.value("kodo-path-style", "true"));
        setIfPresent(table, "fs.s3a.connection.ssl.enabled", options.value("kodo-ssl", "false"));
        setIfPresent(table, "fs.s3a.aws.credentials.provider", "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider");
        table.createTemporarySystemFunction("node_flow_expand", NodeFlowExpandFunction.class);
        for (String statement : SqlScript.split(script)) {
            String sqlStatement = statement.trim();
            if (!SqlSetCommand.apply(sqlStatement, configuration)) table.executeSql(sqlStatement);
        }
    }

    static void configureCheckpointing(StreamExecutionEnvironment stream, Arguments options) {
        long interval = Long.parseLong(options.value("checkpoint-interval", "0"));
        if (interval == 0) {
            // Omission alone would inherit a cluster-wide interval.
            stream.getCheckpointConfig().disableCheckpointing();
            return;
        }
        stream.enableCheckpointing(interval);
        Configuration configuration = new Configuration();
        configuration.setString("execution.checkpointing.mode", "EXACTLY_ONCE");
        configuration.setString("execution.checkpointing.timeout", options.value("checkpoint-timeout", "10 min"));
        configuration.setString("execution.checkpointing.min-pause", options.value("checkpoint-min-pause", "10 s"));
        configuration.setInteger("execution.checkpointing.max-concurrent-checkpoints", Integer.parseInt(options.value("checkpoint-max-concurrent", "1")));
        configuration.setInteger("execution.checkpointing.tolerable-failed-checkpoints", Integer.parseInt(options.value("checkpoint-tolerable-failures", "3")));
        configuration.setString("execution.checkpointing.externalized-checkpoint-retention", "RETAIN_ON_CANCELLATION");
        if (!options.value("checkpoint-incremental", "").isEmpty()) configuration.setString("state.backend.incremental", options.value("checkpoint-incremental", ""));
        if (!options.value("checkpoint-dir", "").isEmpty()) configuration.setString("state.checkpoints.dir", options.value("checkpoint-dir", ""));
        stream.configure(configuration);
    }

    static final class Arguments {
        private final Map<String, String> values = new HashMap<>();
        Arguments(String[] args) {
            for (int i = 0; i < args.length; i++) {
                if (args[i].startsWith("--") && i + 1 < args.length) values.put(args[i].substring(2), args[++i]);
            }
        }
        String value(String key, String fallback) { return values.containsKey(key) ? values.get(key) : fallback; }
        String required(String key) { String value = value(key, null); if (value == null || value.trim().isEmpty()) throw new IllegalArgumentException("Missing --" + key); return value; }
    }

    private static void setIfPresent(TableEnvironment table, String key, String value) {
        if (value != null && !value.isEmpty()) table.getConfig().getConfiguration().setString(key, value);
    }

    /** Splits SQL without breaking semicolons inside quoted strings or comments. */
    static final class SqlScript {
        private SqlScript() { }
        static String[] split(String script) {
            java.util.List<String> statements = new java.util.ArrayList<>();
            StringBuilder current = new StringBuilder();
            char quote = 0;
            boolean lineComment = false;
            boolean blockComment = false;
            for (int i = 0; i < script.length(); i++) {
                char c = script.charAt(i);
                char next = i + 1 < script.length() ? script.charAt(i + 1) : 0;
                if (lineComment) { current.append(c); if (c == '\n') lineComment = false; continue; }
                if (blockComment) { current.append(c); if (c == '*' && next == '/') { current.append(next); i++; blockComment = false; } continue; }
                if (quote != 0) {
                    current.append(c);
                    if (c == quote) {
                        if (next == quote) { current.append(next); i++; }
                        else quote = 0;
                    }
                    continue;
                }
                if ((c == '-' && next == '-') || c == '#') { lineComment = true; current.append(c); if (c == '-') { current.append(next); i++; } continue; }
                if (c == '/' && next == '*') { blockComment = true; current.append(c).append(next); i++; continue; }
                if (c == '\'' || c == '"' || c == '`') { quote = c; current.append(c); continue; }
                if (c == ';') { statements.add(current.toString()); current.setLength(0); } else current.append(c);
            }
            statements.add(current.toString());
            return statements.toArray(new String[0]);
        }
    }
}
