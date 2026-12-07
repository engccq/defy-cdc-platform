package io.defy.cdc.restore;

import org.springframework.core.env.Environment;

/**
 * 单个任务的状态目录：Checkpoint 目录按任务 ID 隔离，Savepoint 目录由平台统一配置。
 *
 * <p>恢复路径必须落在这些目录内，避免把其他任务的状态恢复到本任务上。
 */
public final class TaskStateLocations {
    private final long taskId;
    private final String checkpointRoot;
    private final String savepointRoot;

    public TaskStateLocations(long taskId, String checkpointRoot, String savepointRoot) {
        String root = trimTrailingSlash(checkpointRoot == null ? "" : checkpointRoot.trim());
        if (root.isEmpty()) throw new IllegalArgumentException("Checkpoint 根目录不能为空");
        this.taskId = taskId;
        this.checkpointRoot = root;
        this.savepointRoot = trimTrailingSlash(savepointRoot == null ? "" : savepointRoot.trim());
    }

    public static TaskStateLocations of(Environment env, long taskId) {
        return new TaskStateLocations(taskId,
                env.getRequiredProperty("flink.checkpoint-dir"),
                env.getProperty("flink.savepoint-dir", ""));
    }

    public long taskId() { return taskId; }

    /** 与提交给 Flink 的 {@code state.checkpoints.dir} 保持一致：根目录 + 任务 ID。 */
    public String checkpointDir() { return checkpointRoot + "/" + taskId; }

    public String savepointDir() { return savepointRoot; }

    /** 路径是否指向本任务的 Checkpoint 目录（含子目录，例如 chk-12）。 */
    public boolean containsCheckpoint(String path) {
        String dir = checkpointDir();
        return path.equals(dir) || path.startsWith(dir + "/");
    }

    /**
     * 路径是否是本任务可用的 Savepoint 目录：必须指向具体的 {@code savepoint-*} 目录，
     * 且位于平台 Savepoint 根目录或本任务 Checkpoint 目录下。
     */
    public boolean containsSavepoint(String path) {
        String last = lastSegment(path);
        if (!last.startsWith("savepoint-") || last.length() == "savepoint-".length()) return false;
        String parent = trimTrailingSlash(path.substring(0, path.length() - last.length()));
        if (!savepointRoot.isEmpty() && (parent.equals(savepointRoot) || parent.startsWith(savepointRoot + "/"))) return true;
        return containsCheckpoint(parent);
    }

    static String lastSegment(String path) {
        int slash = path.lastIndexOf('/');
        if (slash < 0) throw new IllegalArgumentException("恢复路径必须指向目录，而不是文件名");
        return path.substring(slash + 1);
    }

    private static String trimTrailingSlash(String value) {
        String result = value;
        while (result.endsWith("/")) result = result.substring(0, result.length() - 1);
        return result;
    }
}
