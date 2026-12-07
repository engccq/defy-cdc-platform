package io.defy.cdc.flink;

import io.defy.cdc.restore.RestorePlan;
import org.springframework.stereotype.Component;

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.TimeUnit;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/** Submits one long-running Flink job as an independent YARN Application. */
@Component
public class YarnApplicationClient {
    private static final Pattern APPLICATION_ID = Pattern.compile("application_\\d+_\\d+");
    private final org.springframework.core.env.Environment env;

    public YarnApplicationClient(org.springframework.core.env.Environment env) { this.env = env; }

    /**
     * Submits one YARN application under a caller-chosen name. The name is the reconciliation handle: it is
     * persisted before submission, so an interrupted submit can be found again without guessing.
     *
     * <p>State restore is a launch parameter, not a program arg: application mode has no {@code -s}, so the
     * path can only travel as {@code execution.savepoint.path} cluster configuration.
     */
    public Submission submit(File jar, String entryClass, List<String> args, String applicationName) {
        return submit(jar, entryClass, args, applicationName, RestorePlan.coldStart());
    }

    /** Submits with the generated application name (the pre-identity behaviour) so a restore can pick its own. */
    public Submission submit(File jar, String entryClass, List<String> args, RestorePlan restore) {
        return submit(jar, entryClass, args, null, restore);
    }

    public Submission submit(File jar, String entryClass, List<String> args, String applicationName, RestorePlan restore) {
        return submit(jar, entryClass, args, applicationName, restore, null);
    }

    public Submission submit(File jar, String entryClass, List<String> args, String applicationName, RestorePlan restore, String jobId) {
        return submit(jar, entryClass, args, applicationName, restore, jobId, null, null);
    }

    public Submission submit(File jar, String entryClass, List<String> args, String applicationName, RestorePlan restore, String jobId,
                             Integer jobmanagerMemoryMb, Integer taskmanagerMemoryMb) {
        String name = applicationName == null || applicationName.trim().isEmpty() ? "cdc-task-" + UUID.randomUUID() : applicationName;
        List<String> command = new ArrayList<>();
        command.add(env.getProperty("flink.yarn-flink-home", "/opt/flink") + "/bin/flink");
        command.add("run-application"); command.add("-t"); command.add("yarn-application");
        String javaHome = env.getProperty("flink.yarn-java-home", "");
        if (!javaHome.trim().isEmpty()) {
            command.add("-D" + prop("containerized.master.env.JAVA_HOME", javaHome));
            command.add("-D" + prop("containerized.taskmanager.env.JAVA_HOME", javaHome));
        }
        command.add("-D" + prop("yarn.application.name", name));
        command.add("-D" + prop("yarn.application.queue", env.getProperty("flink.yarn-queue", "cdc")));
        command.add("-D" + prop("jobmanager.memory.process.size", TaskMemory.resolve(jobmanagerMemoryMb, env.getProperty("flink.yarn-jobmanager-memory", "1024m"))));
        command.add("-D" + prop("taskmanager.memory.process.size", TaskMemory.resolve(taskmanagerMemoryMb, env.getProperty("flink.yarn-taskmanager-memory", "2048m"))));
        command.add("-D" + prop("taskmanager.numberOfTaskSlots", env.getProperty("flink.yarn-slots", "1")));
        if (jobId != null) command.add("-D$internal.pipeline.job-id=" + jobId);
        command.addAll(restoreOptions(restore));
        command.add("-c"); command.add(entryClass); command.add(jar.getAbsolutePath());
        for (String arg : args) command.add(arg);
        String conf = env.getProperty("flink.yarn-conf-dir", env.getProperty("flink.yarn-flink-home", "/opt/flink") + "/conf");
        try (StateStorageConf overlay = StateStorageConf.create(env, java.nio.file.Paths.get(conf))) {
            return execute(command, false, overlay == null ? conf : overlay.directory());
        } catch (IOException e) { throw new IllegalStateException("无法准备或清理 Flink 状态存储提交配置", e); }
    }

    /** {@code -D} options for a restore; empty for a cold start. Must stay before {@code -c} (Flink CLI option order). */
    public static List<String> restoreOptions(RestorePlan restore) {
        List<String> options = new ArrayList<>();
        for (String option : restore.yarnConfigOptions()) options.add("-D" + option);
        return options;
    }

    public void kill(String applicationId) { execute(Arrays.asList("yarn", "application", "-kill", applicationId), false); }

    public String state(String applicationId) {
        return execute(Arrays.asList("yarn", "application", "-status", applicationId), true).output;
    }

    /**
     * Finds the applications carrying exactly this name. An empty list is only returned when YARN answered:
     * a failing or unavailable YARN CLI throws, so a broken cluster is never reported as "nothing submitted".
     */
    public List<String> findByApplicationName(String applicationName) {
        String listing = execute(Arrays.asList("yarn", "application", "-list", "-appStates", "ALL"), false).output;
        List<String> ids = new ArrayList<>();
        for (String line : listing.split("\\R")) {
            String[] columns = line.trim().split("\\s+");
            if (columns.length >= 2 && columns[0].startsWith("application_") && columns[1].equals(applicationName)) ids.add(columns[0]);
        }
        return ids;
    }

    private Submission execute(List<String> command, boolean allowNonZero) {
        return execute(command, allowNonZero, env.getProperty("flink.yarn-conf-dir", ""));
    }

    private Submission execute(List<String> command, boolean allowNonZero, String conf) {
        try {
            ProcessBuilder builder = new ProcessBuilder(command).redirectErrorStream(true);
            if (!conf.trim().isEmpty()) builder.environment().put("FLINK_CONF_DIR", conf);
            Process process = builder.start();
            java.io.ByteArrayOutputStream outputBuffer = new java.io.ByteArrayOutputStream();
            Thread reader = new Thread(() -> {
                try {
                    byte[] chunk = new byte[8192]; int count;
                    while ((count = process.getInputStream().read(chunk)) != -1) {
                        synchronized (outputBuffer) {
                            if (outputBuffer.size() < 1024 * 1024) outputBuffer.write(chunk, 0, Math.min(count, 1024 * 1024 - outputBuffer.size()));
                        }
                    }
                } catch (IOException ignored) { }
            }, "flink-command-output");
            reader.setDaemon(true); reader.start();
            boolean finished = process.waitFor(10, TimeUnit.MINUTES);
            if (!finished) { process.destroyForcibly(); reader.join(TimeUnit.SECONDS.toMillis(5)); throw new IllegalStateException("YARN 提交超时"); }
            reader.join(TimeUnit.SECONDS.toMillis(5));
            String output;
            synchronized (outputBuffer) { output = new String(outputBuffer.toByteArray(), StandardCharsets.UTF_8); }
            for (String key : Arrays.asList("access-key", "secret-key")) {
                String sensitive = env.getProperty("flink.state-storage." + key, "");
                if (!sensitive.isEmpty()) output = output.replace(sensitive, "***");
            }
            if (process.exitValue() != 0 && !allowNonZero) throw new IllegalStateException("Flink YARN 命令失败: " + output);
            Matcher matcher = APPLICATION_ID.matcher(output);
            return new Submission(matcher.find() ? matcher.group() : null, output);
        } catch (IOException e) { throw new IllegalStateException("无法执行 Flink/YARN 命令，请检查 FLINK_YARN_FLINK_HOME 和 YARN 环境", e); }
          catch (InterruptedException e) { Thread.currentThread().interrupt(); throw new IllegalStateException("YARN 命令被中断", e); }
    }

    private String prop(String key, String value) { return key + "=" + value; }
    public static final class Submission { public final String applicationId; public final String output; Submission(String id, String output) { this.applicationId = id; this.output = output; } }
}
