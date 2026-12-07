package io.defy.cdc.job;

import org.apache.flink.configuration.Configuration;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/** SQL Client-style SET adaptation for the programmatic TableEnvironment entry point. */
final class SqlSetCommand {
    private static final Pattern COMMAND = Pattern.compile("(?is)^SET\\s+'((?:[^']|'')*)'\\s*=\\s*'((?:[^']|'')*)'\\s*$");
    private SqlSetCommand() { }

    static boolean apply(String statement, Configuration configuration) {
        String sql = withoutComments(statement).trim();
        if (sql.isEmpty()) return true;
        if (!Pattern.compile("(?is)^SET\\b").matcher(sql).find()) return false;
        Matcher match = COMMAND.matcher(sql);
        if (!match.matches()) throw new IllegalArgumentException("SET 格式必须为 SET 'key' = 'value'；不支持裸 SET 或属性查询");
        String key = match.group(1).replace("''", "'");
        String value = match.group(2).replace("''", "'");
        if (!key.matches("table\\.(exec|optimizer)\\.[a-zA-Z0-9_.-]+"))
            throw new IllegalArgumentException("SQL SET 仅允许 table.exec.* / table.optimizer.* 调优属性；内存、状态后端、Checkpoint 和恢复参数请使用平台配置");
        configuration.setString(key, value);
        return true;
    }

    static String withoutComments(String sql) {
        StringBuilder out = new StringBuilder();
        char quote = 0;
        boolean line = false, block = false;
        for (int i = 0; i < sql.length(); i++) {
            char c = sql.charAt(i), next = i + 1 < sql.length() ? sql.charAt(i + 1) : 0;
            if (line) { if (c == '\n' || c == '\r') { line = false; out.append(' '); } continue; }
            if (block) { if (c == '*' && next == '/') { block = false; i++; out.append(' '); } continue; }
            if (quote != 0) {
                out.append(c);
                if (c == quote) {
                    if (next == quote) { out.append(next); i++; }
                    else quote = 0;
                }
                continue;
            }
            if (c == '-' && next == '-' || c == '#') { line = true; out.append(' '); continue; }
            if (c == '/' && next == '*') { block = true; i++; out.append(' '); continue; }
            if (c == '\'' || c == '"' || c == '`') quote = c;
            out.append(c);
        }
        if (block) throw new IllegalArgumentException("SQL 块注释未闭合");
        return out.toString();
    }
}
