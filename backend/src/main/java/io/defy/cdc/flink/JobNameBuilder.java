package io.defy.cdc.flink;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Locale;

/** Builds bounded, portable names shared by Flink session jobs and YARN applications. */
public final class JobNameBuilder {
    private static final int MAX_LENGTH = 160;

    private JobNameBuilder() { }

    public static String sessionName(String database, String table, String taskName, long taskId) {
        String source = source(database, table);
        String name = token(taskName, "task-" + taskId);
        return bounded(join("cdc", source, name, String.valueOf(taskId)), "cdc-" + taskId);
    }

    public static String applicationName(String database, String table, String taskName, long taskId, String attemptId) {
        String source = source(database, table);
        String name = token(taskName, "task-" + taskId);
        String attempt = token(attemptId, "unknown");
        if (attempt.length() > 8) attempt = attempt.substring(0, 8);
        String suffix = join(String.valueOf(taskId), attempt);
        String prefix = join("cdc-task", source, name);
        return bounded(join(prefix, suffix), join("cdc-task", suffix), suffix);
    }

    /** Exposed for tests and callers that need the same source normalization. */
    public static String source(String database, String table) {
        String db = token(database, "");
        String tbl = token(table, "");
        if (db.isEmpty()) return tbl;
        if (tbl.isEmpty()) return db;
        return db + "-" + tbl;
    }

    static String token(String value, String fallback) {
        String text = value == null ? "" : value.trim();
        StringBuilder out = new StringBuilder();
        boolean separator = false;
        for (int i = 0; i < text.length(); i++) {
            char c = text.charAt(i);
            if ((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9')) {
                out.append(c);
                separator = false;
            } else if (!separator && out.length() > 0) {
                out.append('-');
                separator = true;
            }
        }
        while (out.length() > 0 && out.charAt(out.length() - 1) == '-') out.setLength(out.length() - 1);
        return out.length() == 0 ? fallback : out.toString();
    }

    private static String join(String... parts) {
        StringBuilder out = new StringBuilder();
        for (String part : parts) {
            if (part == null || part.isEmpty()) continue;
            if (out.length() > 0) out.append('-');
            out.append(part);
        }
        return out.toString();
    }

    private static String bounded(String value, String fallback) {
        return bounded(value, fallback, null);
    }

    private static String bounded(String value, String fallback, String suffix) {
        if (value.length() <= MAX_LENGTH) return value;
        String hash = shortHash(value);
        String tail = suffix == null ? hash : suffix + "-" + hash;
        int keep = Math.max(1, MAX_LENGTH - tail.length() - 1);
        return value.substring(0, keep).replaceAll("-+$", "") + "-" + tail;
    }

    private static String shortHash(String value) {
        try {
            byte[] digest = MessageDigest.getInstance("SHA-256").digest(value.getBytes(StandardCharsets.UTF_8));
            StringBuilder out = new StringBuilder(12);
            for (int i = 0; i < 6; i++) out.append(String.format(Locale.ROOT, "%02x", digest[i]));
            return out.toString();
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 unavailable", e);
        }
    }
}
