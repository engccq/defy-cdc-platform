package io.defy.cdc.flink;

/** Optional task-level process memory, in MiB. Null inherits the platform default. */
public final class TaskMemory {
    private TaskMemory() { }

    public static Integer parse(Object value) {
        if (value == null || value.toString().trim().isEmpty()) return null;
        try {
            int mib = Integer.parseInt(value.toString().trim());
            if (mib >= 1024 && mib <= 1048576) return mib;
        } catch (NumberFormatException ignored) { }
        throw new IllegalArgumentException("任务进程总内存必须是 1024 到 1048576 MiB 之间的整数，或留空继承平台默认值");
    }

    public static String resolve(Object value, String fallback) {
        Integer mib = parse(value);
        return mib == null ? fallback : mib + "m";
    }
}
