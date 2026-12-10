package io.defy.cdc.service;

import io.defy.cdc.flink.FlinkRestClient;
import io.defy.cdc.flink.JobNameBuilder;
import io.defy.cdc.flink.YarnApplicationClient;
import io.defy.cdc.restore.RestorePlan;
import io.defy.cdc.restore.AutomaticRestore;
import io.defy.cdc.restore.TaskStateLocations;
import io.defy.cdc.flink.YarnFlinkJobMonitor;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.scheduling.annotation.Async;
import org.springframework.beans.factory.annotation.Qualifier;
import java.util.concurrent.CompletableFuture;

import java.io.File;
import java.nio.charset.StandardCharsets;
import java.sql.*;
import java.time.Instant;
import java.util.*;
import java.util.Base64;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/** Submits versioned, user-authored Flink SQL. Platform values are injected; business logic stays in SQL. */
@Service
public class SyncTaskService {
    private static final org.slf4j.Logger LOG = org.slf4j.LoggerFactory.getLogger(SyncTaskService.class);
    private static final String MAIN_CLASS = "io.defy.cdc.job.CdcJobMain";
    /** Terminal states, derived from the shared SQL list so both spellings can never drift apart. */
    private static final List<String> TERMINAL_STATUSES = Collections.unmodifiableList(Arrays.asList(TaskMutation.INACTIVE.replace("(", "").replace(")", "").replace("'", "").split(",")));
    /**
     * A submission that never produced a confirmed remote identifier within this window is parked as an
     * unresolved attempt (UNKNOWN) for human verification; it is never retried automatically.
     */
    private static final long SUBMIT_TIMEOUT_MINUTES = 10;
    private final JdbcTemplate jdbc;
    private final FlinkRestClient flink;
    private final YarnApplicationClient yarn;
    private final YarnFlinkJobMonitor yarnMonitor;
    private final String jobJar;
    private final org.springframework.core.env.Environment env;
    private final org.springframework.core.task.AsyncTaskExecutor submissionExecutor;

    public SyncTaskService(JdbcTemplate jdbc, FlinkRestClient flink, YarnApplicationClient yarn, org.springframework.core.env.Environment env) {
        this(jdbc, flink, yarn, env, null);
    }

    @org.springframework.beans.factory.annotation.Autowired
    public SyncTaskService(JdbcTemplate jdbc, FlinkRestClient flink, YarnApplicationClient yarn, org.springframework.core.env.Environment env, @Qualifier("cdcSubmissionExecutor") org.springframework.core.task.AsyncTaskExecutor submissionExecutor) {
        this.jdbc = jdbc; this.flink = flink; this.yarn = yarn; this.env = env; this.jobJar = env.getProperty("flink.job-jar");
        this.yarnMonitor = new YarnFlinkJobMonitor(env);
        this.submissionExecutor = submissionExecutor;
    }

    /**
     * Queues a submission and returns immediately. The existing start() method remains synchronous for
     * restore flows and unit tests; HTTP callers use this boundary to avoid holding a request thread while
     * the Flink/YARN CLI waits for an application identity.
     */
    public Map<String, Object> startAsync(long taskId) { return startAsync(taskId, null); }

    public Map<String, Object> startAsync(long taskId, RestorePlan restore) {
        Map<String, Object> task = jdbc.queryForMap("select id,status from sync_task where id=?", taskId);
        String status = str(task.get("status"));
        if (!TERMINAL_STATUSES.contains(status)) throw new IllegalStateException("任务不是可启动状态");
        if (submissionExecutor == null) throw new IllegalStateException("异步提交执行器未配置");
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("taskId", taskId);
        result.put("status", "SUBMITTING");
        result.put("accepted", true);
        submissionExecutor.submit(() -> {
            try { start(taskId, restore); }
            catch (Exception e) { LOG.warn("Async CDC submission failed for task {}: {}", taskId, e.getMessage()); }
        });
        return result;
    }

    public Map<String, Object> start(long taskId) { return start(taskId, null); }

    /** An absent override always uses the same automatic policy. */
    public Map<String, Object> start(long taskId, RestorePlan restore) {
        Map<String, Object> task = jdbc.queryForMap("select * from sync_task where id=?", taskId);
        if (!TERMINAL_STATUSES.contains(task.get("status"))) throw new IllegalStateException("任务不是可启动状态");
        if (Boolean.TRUE.equals(task.get("backend_change_pending"))
                && (task.get("recovery_job_id") != null || task.get("recovery_path") != null)
                && (restore == null || restore.source() == RestorePlan.Source.CHECKPOINT)) {
            throw new IllegalStateException("状态后端配置已变更，禁止自动沿用旧 Checkpoint。请验证 canonical Savepoint 后显式恢复，或确认重放风险后不恢复状态启动。");
        }
        RestorePlan plan = restore == null ? automaticPlan(taskId, task) : restore;
        Map<String, Object> source = jdbc.queryForMap("select * from data_source where id=?", task.get("source_id"));
        Map<String, Object> iceberg = null;
        String mode = env.getProperty("flink.deployment-mode", "session").trim().toLowerCase(Locale.ROOT);
        if (!"yarn-application".equals(mode) && !"session".equals(mode)) throw new IllegalArgumentException("未知部署模式: " + mode);
        // The attempt identity is written before any remote call: every later write, retry and reconciliation can be
        // tied to exactly one attempt, so a stale flow can never overwrite a newer one.
        String attemptId = UUID.randomUUID().toString();
        String recoveryJob = jobReference(taskId, attemptId);
        String jobReference = "session".equals(mode) ? recoveryJob : "";
        String applicationName = "yarn-application".equals(mode)
                ? JobNameBuilder.applicationName(str(task.get("source_database")), str(task.get("source_table")), str(task.get("name")), taskId, attemptId)
                : null;
        boolean pendingColdStart = !plan.restores();
        Object baselineSource = pendingColdStart ? task.get("recovery_source") : plan.source().apiValue();
        Object baselinePath = pendingColdStart ? task.get("recovery_path") : plan.statePath();
        int claimed = jdbc.update("update sync_task set cold_start_pending=" + (pendingColdStart ? "true" : "false") + ",status='SUBMITTING',submit_attempt_id=?,flink_job_reference=?,yarn_application_name=?,flink_job_id=null,yarn_application_id=null,last_error=null,submitted_at=CURRENT_TIMESTAMP,submit_unknown_at=null,submit_reconciled_at=null,recovery_source=?,recovery_path=?,recovery_job_id=null,recovery_revision=recovery_revision+1 where id=? and recovery_revision=? and status in " + TaskMutation.INACTIVE, attemptId, jobReference, applicationName, baselineSource, baselinePath, taskId, task.get("recovery_revision"));
        if (claimed != 1) throw new IllegalStateException("任务正在运行、提交中或等待人工核实，请勿重复启动");
        boolean remoteAttempted = false;
        try {
            Object rawScript = task.get("sql_script");
            String script = rawScript == null ? "" : String.valueOf(rawScript);
            if (script.trim().isEmpty() || "null".equals(script)) throw new IllegalArgumentException("任务 SQL 不能为空");
            iceberg = connection(task.get("iceberg_config_id"));
            script = render(script, source, task, iceberg);
            if (iceberg != null) {
                validateRenderedBinding(script, task);
                if (!hasCatalogSetup(script)) script = catalogSql(iceberg) + "\n" + script;
            }
            File jar = new File(jobJar);
            if (!jar.exists()) throw new IllegalStateException("Flink Job Jar 不存在: " + jar.getAbsolutePath());
            List<String> args = new ArrayList<>();
            add(args, "sql-base64", Base64.getEncoder().encodeToString(script.getBytes(StandardCharsets.UTF_8)));
            add(args, "job-name", JobNameBuilder.sessionName(
                    str(task.get("source_database")), str(task.get("source_table")), str(task.get("name")), taskId));
            Object storedInterval = task.get("checkpoint_interval_ms");
            int interval = storedInterval == null ? 0 : Integer.parseInt(storedInterval.toString());
            add(args, "checkpoint-interval", interval);
            add(args, "savepoint-dir", env.getProperty("flink.savepoint-dir"));
            add(args, "state-backend", io.defy.cdc.flink.TaskAdvancedConfig.value(task, "state_backend", env.getProperty("flink.state-backend", ""), ""));
            if (interval > 0) {
                add(args, "checkpoint-dir", checkpointDir(taskId));
                add(args, "checkpoint-incremental", io.defy.cdc.flink.TaskAdvancedConfig.value(task, "checkpoint_incremental", env.getProperty("flink.checkpoint-incremental", ""), ""));
                add(args, "checkpoint-timeout", io.defy.cdc.flink.TaskAdvancedConfig.value(task, "checkpoint_timeout_ms", env.getProperty("flink.checkpoint-timeout", "10 min"), " ms"));
                add(args, "checkpoint-min-pause", io.defy.cdc.flink.TaskAdvancedConfig.value(task, "checkpoint_min_pause_ms", env.getProperty("flink.checkpoint-min-pause", "10 s"), " ms"));
                add(args, "checkpoint-max-concurrent", env.getProperty("flink.checkpoint-max-concurrent", "1"));
                add(args, "checkpoint-tolerable-failures", io.defy.cdc.flink.TaskAdvancedConfig.value(task, "checkpoint_tolerable_failures", env.getProperty("flink.checkpoint-tolerable-failures", "3"), ""));
            }
            add(args, "restart-attempts", env.getProperty("flink.restart-attempts", "10"));
            add(args, "restart-delay", env.getProperty("flink.restart-delay", "30 s"));
            add(args, "parallelism", task.get("parallelism"));
            if (iceberg != null) {
                add(args, "iceberg-hive-uri", iceberg.get("hive_metastore_uri"));
                add(args, "iceberg-warehouse", iceberg.get("warehouse"));
                add(args, "kodo-endpoint", iceberg.get("kodo_endpoint"));
                add(args, "kodo-access-key", iceberg.get("kodo_access_key"));
                add(args, "kodo-secret-key", iceberg.get("kodo_secret_key"));
                add(args, "kodo-path-style", iceberg.get("path_style_access"));
                add(args, "kodo-ssl", iceberg.get("use_ssl"));
            }
            if ("yarn-application".equals(mode)) {
                YarnApplicationClient.Submission submission = null;
                Exception failure = null;
                markDispatch(taskId, attemptId, recoveryJob, mode);
                try {
                    Integer jmMemory = io.defy.cdc.flink.TaskMemory.parse(task.get("jobmanager_memory_mb"));
                    Integer tmMemory = io.defy.cdc.flink.TaskMemory.parse(task.get("taskmanager_memory_mb"));
                    remoteAttempted = true;
                    submission = jmMemory == null && tmMemory == null
                            ? yarn.submit(jar, MAIN_CLASS, args, applicationName, plan, recoveryJob)
                            : yarn.submit(jar, MAIN_CLASS, args, applicationName, plan, recoveryJob, jmMemory, tmMemory);
                }
                catch (Exception e) { failure = e; }
                String applicationId = submission == null ? null : submission.applicationId;
                if (applicationId == null) {
                    // Neither a failed/timed-out CLI call nor one unanswered lookup proves that nothing was submitted.
                    Reconciliation reconciled = reconcileAttempt(jobReference, applicationName);
                    if (!reconciled.found()) throw unresolved(taskId, attemptId, (failure == null ? "未能从 Flink 输出中获取 YARN Application ID" : message(failure)) + "；" + reconciled.detail, source, iceberg);
                    applicationId = reconciled.applicationId;
                }
                int recorded = jdbc.update("update sync_task set status='SUBMITTING',deployment_mode=?,yarn_application_id=?,flink_job_id=null where id=? and status='SUBMITTING' and submit_attempt_id=?", mode, applicationId, taskId, attemptId);
                if (recorded != 1) { yarn.kill(applicationId); throw new IllegalStateException("任务已被停止，已清理刚提交的 YARN Application"); }
                Map<String, Object> result = new LinkedHashMap<>();
                result.put("taskId", taskId); result.put("applicationId", applicationId); result.put("attemptId", attemptId); result.put("status", "SUBMITTING"); result.put("restore", plan.describe());
                return result;
            }
            flink.overview();
            Map upload = flink.uploadJar(jar);
            String jarId = String.valueOf(upload.get("filename"));
            jarId = jarId.substring(jarId.lastIndexOf('/') + 1);
            Map run = null;
            Exception failure = null;
            markDispatch(taskId, attemptId, recoveryJob, mode);
            try { remoteAttempted = true; run = flink.run(jarId, MAIN_CLASS, args.toArray(new String[0]), jobReference, plan); }
            catch (Exception e) { failure = e; }
            if (run != null && str(run.get("jobid")).isEmpty()) run = null;
            if (run == null) {
                // No usable answer: one lookup that finds nothing is not proof either, so this stays unresolved.
                Reconciliation reconciled = reconcileAttempt(jobReference, applicationName);
                if (!reconciled.found()) throw unresolved(taskId, attemptId, (failure == null ? "Flink 未返回 Job ID" : message(failure)) + "；" + reconciled.detail, source, iceberg);
            }
            if (run != null && !jobReference.equalsIgnoreCase(str(run.get("jobid")))) {
                // The cluster did not honour the pinned job id: refuse to track a job we cannot reconcile.
                flink.cancel(str(run.get("jobid")));
                throw new IllegalStateException("Flink 返回的 Job ID 与提交时指定的不一致，已取消该 Job: " + run.get("jobid"));
            }
            int recorded = jdbc.update("update sync_task set status='RUNNING',deployment_mode='session',flink_job_id=?,yarn_application_id=null,submitted_at=null,submit_reconciled_at=CURRENT_TIMESTAMP where id=? and status='SUBMITTING' and submit_attempt_id=?", jobReference, taskId, attemptId);
            if (recorded != 1) { flink.cancel(jobReference); throw new IllegalStateException("任务已被停止，已清理刚提交的 Flink Job"); }
            if (run != null && pendingColdStart) {
                Map<String,Object> confirmed = new org.springframework.util.LinkedCaseInsensitiveMap<>();
                confirmed.putAll(task);
                confirmed.put("submit_attempt_id", attemptId);
                confirmed.put("recovery_job_id", recoveryJob);
                confirmed.put("recovery_revision", ((Number)task.get("recovery_revision")).longValue() + 1);
                confirmed.put("cold_start_pending", true);
                confirmColdStart(confirmed);
            }
            Map<String, Object> result = new LinkedHashMap<>();
            result.put("taskId", taskId); result.put("jobId", jobReference); result.put("attemptId", attemptId); result.put("status", "RUNNING"); result.put("restore", plan.describe());
            return result;
        } catch (UnresolvedSubmissionException e) {
            throw e;
        } catch (Exception e) {
            String safe = sanitize(message(e), source, iceberg);
            // 恢复失败只报错，不自动退回冷启动：回退会从初始快照重放，静默改变目标表数据。
            if (plan.restores()) safe = "从 " + plan.statePath() + " 恢复失败（未回退冷启动）: " + safe;
            // Once the cluster was called, a failed write-back (or any other error) cannot prove nothing is running:
            // keep the attempt unresolved instead of turning it into a retryable FAILED.
            if (remoteAttempted) throw unresolvedQuietly(taskId, attemptId, safe, source, iceberg);
            jdbc.update("update sync_task set status='FAILED',last_error=? where id=? and status='SUBMITTING' and submit_attempt_id=?", safe, taskId, attemptId);
            throw new IllegalStateException(safe, e);
        }
    }

    private RestorePlan automaticPlan(long id, Map<String,Object> task) {
        TaskStateLocations locations = TaskStateLocations.of(env, id);
        String source = str(task.get("recovery_source"));
        String path = str(task.get("recovery_path"));
        // The persisted baseline is authoritative. A checkpoint poll may lag, but must not be required at launch.
        if (!path.isEmpty()) {
            // Legacy rows may lack a source: a nonblank path must still restore, never silently cold-start.
            RestorePlan.Source kind = "savepoint".equals(source) ? RestorePlan.Source.SAVEPOINT : RestorePlan.Source.CHECKPOINT;
            return RestorePlan.of(kind, path, false, locations);
        }
        // No persisted state is a normal first start (or an explicitly reset cold start).
        return RestorePlan.coldStart();
    }

    private void markDispatch(long id, String attempt, String job, String mode) {
        if (jdbc.update("update sync_task set recovery_job_id=?,deployment_mode=? where id=? and status='SUBMITTING' and submit_attempt_id=?", job, mode, id, attempt) != 1)
            throw new IllegalStateException("提交已失去本次 attempt，未提交远程任务");
    }

    public Map<String, Object> stop(long taskId) {
        Map<String, Object> before = jdbc.queryForMap("select * from sync_task where id=?", taskId);
        String current = String.valueOf(before.get("status"));
        if (TERMINAL_STATUSES.contains(current)) return Collections.singletonMap("status", current);
        String attemptId = str(before.get("submit_attempt_id"));
        // CAS on the attempt: a stop must never act on a different attempt than the one the operator saw.
        int claimed = jdbc.update("update sync_task set status='STOPPING' where id=? and status not in " + TaskMutation.INACTIVE + " and coalesce(submit_attempt_id,'')=?", taskId, attemptId);
        if (claimed != 1) throw new IllegalStateException("任务状态已变化，请刷新后重试");
        // Re-read after the claim: this same attempt may have stored its remote id in between.
        Map<String, Object> task = jdbc.queryForMap("select * from sync_task where id=?", taskId);
        if (!str(task.get("submit_attempt_id")).equals(attemptId)) throw new IllegalStateException("任务已在停止过程中重新提交，请刷新后重试");
        String application = str(task.get("yarn_application_id"));
        String job = str(task.get("flink_job_id"));
        if (application.isEmpty() && job.isEmpty()) {
            Reconciliation reconciled = reconcileAttempt(str(task.get("flink_job_reference")), str(task.get("yarn_application_name")));
            if (reconciled.found()) {
                jdbc.update("update sync_task set flink_job_id=coalesce(flink_job_id,?),yarn_application_id=coalesce(yarn_application_id,?),submit_reconciled_at=CURRENT_TIMESTAMP where id=? and status='STOPPING' and coalesce(submit_attempt_id,'')=?", reconciled.jobId, reconciled.applicationId, taskId, attemptId);
                task.put("flink_job_id", reconciled.jobId);
                task.put("yarn_application_id", reconciled.applicationId);
                if (reconciled.applicationId == null) recordCheckpoint(task, null);
                else {
                    try { recordCheckpoint(task, yarnMonitor.observe(reconciled.applicationId, yarn.state(reconciled.applicationId))); }
                    catch (Exception e) { LOG.warn("Checkpoint poll failed for task {} ({})", taskId, e.getClass().getSimpleName()); }
                }
                cancelRemote(reconciled.applicationId, reconciled.jobId);
                return Collections.singletonMap("status", "STOPPING");
            }
            // No confirmed id and nothing found: still not proof that nothing runs, so never report a stop.
            parkUnknown(taskId, "STOPPING", attemptId, "停止时无法证明远程状态，已停止自动处理：" + reconciled.detail + "；请人工核实");
            return Collections.singletonMap("status", "UNKNOWN");
        }
        if (!application.isEmpty()) {
            try { recordCheckpoint(task, yarnMonitor.observe(application, yarn.state(application))); }
            catch (Exception e) { LOG.warn("Checkpoint poll failed for task {} ({})", taskId, e.getClass().getSimpleName()); }
        } else recordCheckpoint(task, null);
        cancelRemote(application, job);
        return Collections.singletonMap("status", "STOPPING");
    }

    private String checkpointDir(long taskId) {
        String root = env.getRequiredProperty("flink.checkpoint-dir").trim();
        if (root.isEmpty()) throw new IllegalStateException("Checkpoint 根目录不能为空");
        return root + (root.endsWith("/") ? "" : "/") + taskId;
    }

    public Map<String, Object> status(long taskId) {
        Map<String, Object> task = jdbc.queryForMap("select * from sync_task where id=?", taskId);
        refreshTaskStatus(task);
        Map<String, Object> detail = jdbc.queryForMap("select * from sync_task where id=?", taskId);
        detail.put("checkpoint_dir", checkpointDir(taskId));
        // The poll only fills the task map; surface the observed layers so the detail response keeps them.
        for (String key : YarnFlinkJobMonitor.DETAIL_KEYS) if (task.containsKey(key)) detail.put(key, task.get(key));
        return detail;
    }

    /**
     * Polls confirmed remote identifiers and settles submissions that never reported one.
     * An unresolved attempt is parked as UNKNOWN (auditable, no automatic retry); it is never marked FAILED
     * just because the remote id did not arrive.
     */
    @Scheduled(fixedDelayString = "${flink.status-sync-interval-ms:10000}")
    public void syncRunningStatuses() {
        for (Map<String, Object> task : jdbc.queryForList("select * from sync_task where status in ('RUNNING','SUBMITTING','STOPPING','RESTARTING','UNKNOWN') and (flink_job_id is not null or yarn_application_id is not null)")) {
            try { refreshTaskStatus(task); } catch (Exception ignored) { }
        }
        Timestamp cutoff = new Timestamp(System.currentTimeMillis() - SUBMIT_TIMEOUT_MINUTES * 60_000L);
        for (Map<String, Object> task : jdbc.queryForList("select * from sync_task where status in ('SUBMITTING','STOPPING','UNKNOWN') and flink_job_id is null and yarn_application_id is null and coalesce(submit_reconciled_at,submitted_at,created_at) < ?", cutoff)) {
            try { settleAttempt(task); } catch (Exception ignored) { }
        }
    }

    /** Best-effort checkpoint observation. A failed poll never changes the lifecycle or clears its baseline. */
    private void recordCheckpoint(Map<String, Object> task, YarnFlinkJobMonitor.Observation observation) {
        try { recordRunningCheckpoint(task, observation); }
        catch (Exception e) { LOG.warn("Checkpoint poll failed for task {} ({})", task.get("id"), e.getClass().getSimpleName()); }
    }

    private void recordRunningCheckpoint(Map<String, Object> task, YarnFlinkJobMonitor.Observation observation) {
        String job = str(task.get("flink_job_id"));
        String application = str(task.get("yarn_application_id"));
        if (job.isEmpty() && application.isEmpty()) return;
        Map<String,Object> current = task;
        String currentJob = str(current.get("recovery_job_id"));
        if (!currentJob.matches("[a-fA-F0-9]{32}") || (!job.isEmpty() && !currentJob.equals(job))) return;
        Map stats = !job.isEmpty() ? flink.checkpoints(job) : yarnMonitor.checkpoints(observation, currentJob);
        RestorePlan checkpoint = AutomaticRestore.completed(currentJob, stats, TaskStateLocations.of(env, ((Number) task.get("id")).longValue()));
        if (checkpoint == null) return;
        String old = str(current.get("recovery_path"));
        if (old.contains("/" + currentJob + "/") && checkpointId(old) >= checkpointId(checkpoint.statePath())) return;
        jdbc.update("update sync_task set backend_change_pending=false,cold_start_pending=false,recovery_source='checkpoint',recovery_path=?,recovery_revision=recovery_revision+1 where id=? and recovery_job_id=? and recovery_revision=? and coalesce(submit_attempt_id,'')=? and status in ('RUNNING','SUBMITTING','RESTARTING','STOPPING','UNKNOWN')", checkpoint.statePath(), current.get("id"), currentJob, current.get("recovery_revision"), str(current.get("submit_attempt_id")));
    }

    /** Only a confirmed new job (or its completed checkpoint) retires the previous baseline. */
    private void confirmColdStart(Map<String,Object> task) {
        Object pending = task.get("cold_start_pending");
        if (!(Boolean.TRUE.equals(pending) || (pending instanceof Number && ((Number)pending).intValue() == 1))) return;
        jdbc.update("update sync_task set cold_start_pending=false,recovery_source='cold-start',recovery_path=null,recovery_revision=recovery_revision+1 where id=? and submit_attempt_id=? and recovery_job_id=? and recovery_revision=? and cold_start_pending=true and status in ('SUBMITTING','RUNNING','RESTARTING','STOPPING','UNKNOWN')",
                task.get("id"), task.get("submit_attempt_id"), task.get("recovery_job_id"), task.get("recovery_revision"));
    }

    private long checkpointId(String path) {
        Matcher matcher = Pattern.compile("/chk-(\\d+)$").matcher(path == null ? "" : path);
        return matcher.find() ? Long.parseLong(matcher.group(1)) : -1L;
    }

    private void refreshTaskStatus(Map<String, Object> task) {
        String observed = String.valueOf(task.get("status"));
        if (!Arrays.asList("SUBMITTING", "RUNNING", "STOPPING", "RESTARTING", "UNKNOWN").contains(observed)) return;
        Object application = task.get("yarn_application_id");
        Object job = task.get("flink_job_id");
        if ((job == null || String.valueOf(job).trim().isEmpty()) && application != null && !String.valueOf(application).trim().isEmpty()) {
            refreshYarnApplication(task, observed, String.valueOf(application));
            return;
        }
        if (job == null || String.valueOf(job).trim().isEmpty()) return;
        recordCheckpoint(task, null);
        try {
            Map state = flink.status(String.valueOf(job));
            String flinkState = String.valueOf(state.getOrDefault("state", "UNKNOWN"));
            if (String.valueOf(job).equals(state.get("jid")) && String.valueOf(job).equals(task.get("recovery_job_id"))
                    && Arrays.asList("RUNNING", "FINISHED").contains(flinkState)) confirmColdStart(task);
            String status;
            switch (flinkState) {
                case "CANCELLING": status = "STOPPING"; break;
                case "RUNNING": case "RESTARTING":
                    if ("STOPPING".equals(observed)) return;
                    // fall through: the remote and local state names match
                case "CANCELED": case "FINISHED": case "FAILED": status = flinkState; break;
                default: return;
            }
            jdbc.update("update sync_task set status=? where id=? and flink_job_id=? and status=?", status, task.get("id"), job, observed);
            task.put("flink_state", flinkState);
        } catch (org.springframework.web.client.HttpClientErrorException.NotFound e) {
            if (!e.getResponseBodyAsString().contains("JobNotFoundException: Could not find Flink job (" + job + ")")) throw e;
            jdbc.update("update sync_task set status='LOST',last_error=? where id=? and flink_job_id=? and status=?", "Flink Job 不存在或已从集群中丢失", task.get("id"), job, observed);
            task.put("flink_state", "LOST");
        }
    }

    /**
     * YARN Application mode: the container report drives the lifecycle, the inner Flink job only
     * feeds the detail. The inner job id is reported, never stored in {@code flink_job_id}, so stop
     * keeps calling yarn kill for this task instead of cancelling a session job.
     */
    private void refreshYarnApplication(Map<String, Object> task, String observed, String application) {
        YarnFlinkJobMonitor.Observation observation;
        try {
            observation = yarnMonitor.observe(application, yarn.state(application));
        } catch (Exception e) {
            // A failed yarn command is not evidence about the task: keep the last confirmed state.
            task.put("yarn_state", YarnFlinkJobMonitor.UNKNOWN);
            return;
        }
        recordCheckpoint(task, observation);
        task.putAll(observation.toDetail());
        if (str(task.get("recovery_job_id")).equals(task.get("yarn_flink_job_id"))
                && Arrays.asList("RUNNING", "FINISHED").contains(task.get("yarn_flink_job_state"))) confirmColdStart(task);
        String status = observation.getPlatformStatus();
        if (status == null) return;
        if ("STOPPING".equals(observed)) {
            if ("RUNNING".equals(status) || "SUBMITTING".equals(status)) return;
            if ("FINISHED".equals(status)) status = "CANCELED"; // the operator stopped it
        }
        jdbc.update("update sync_task set status=?,submitted_at=case when ? in ('RUNNING','FINISHED','CANCELED','FAILED') then null else submitted_at end,last_error=? where id=? and yarn_application_id=? and status=?", status, status, observation.getLastError(), task.get("id"), application, observed);
    }

    /**
     * Re-checks one unresolved submission attempt against the cluster. Auditable operator path for a task stuck in
     * SUBMITTING/STOPPING/UNKNOWN without a confirmed remote identifier.
     */
    public Map<String, Object> reconcile(long taskId) {
        Map<String, Object> task = jdbc.queryForMap("select * from sync_task where id=?", taskId);
        String observed = String.valueOf(task.get("status"));
        if (!Arrays.asList("SUBMITTING", "STOPPING", "UNKNOWN").contains(observed)
                || !str(task.get("flink_job_id")).isEmpty() || !str(task.get("yarn_application_id")).isEmpty()) {
            throw new IllegalStateException("只有尚未记录远程标识的 SUBMITTING/STOPPING/UNKNOWN 任务需要远程核实");
        }
        settleAttempt(task);
        return jdbc.queryForMap("select * from sync_task where id=?", taskId);
    }

    /**
     * Records an operator-verified outcome for an UNKNOWN submission. The note and the decision stay in last_error
     * so they are auditable, and the row is only touched while it is still UNKNOWN for the attempt that was reviewed.
     */
    public Map<String, Object> resolveUnknown(long taskId, String resolution, String note) {
        Map<String, Object> task = jdbc.queryForMap("select * from sync_task where id=?", taskId);
        if (!"UNKNOWN".equals(String.valueOf(task.get("status")))) throw new IllegalStateException("只有提交结果未知(UNKNOWN)的任务需要人工核实");
        String target = resolution == null ? "" : resolution.trim().toUpperCase(Locale.ROOT);
        if (!Arrays.asList("FAILED", "CANCELED").contains(target)) throw new IllegalArgumentException("人工核实结果只能是 FAILED（确认未产生远程任务）或 CANCELED（确认远程任务已清理）");
        String verified = note == null ? "" : note.trim();
        if (verified.isEmpty()) throw new IllegalArgumentException("请填写人工核实说明，用于审计");
        Reconciliation reconciled = reconcileAttempt(str(task.get("flink_job_reference")), str(task.get("yarn_application_name")));
        if (reconciled.found()) throw new IllegalStateException("远程仍存在本次提交的任务（" + reconciled.detail + "），请先停止任务");
        int updated = jdbc.update("update sync_task set status=?,last_error=?,submitted_at=null,submit_reconciled_at=CURRENT_TIMESTAMP where id=? and status='UNKNOWN' and coalesce(submit_attempt_id,'')=?", target, "人工核实(" + target + " @ " + Instant.now() + ")：" + verified, taskId, str(task.get("submit_attempt_id")));
        if (updated != 1) throw new IllegalStateException("任务状态已变化，请刷新后重试");
        return jdbc.queryForMap("select * from sync_task where id=?", taskId);
    }

    /**
     * Decides what an attempt without a confirmed remote identifier left behind. The cluster was called but gave no
     * identity, so the attempt stays UNKNOWN: one lookup that finds nothing is not proof, and reconciliation alone
     * never produces a retryable state.
     */
    private void settleAttempt(Map<String, Object> task) {
        String observed = String.valueOf(task.get("status"));
        String attemptId = str(task.get("submit_attempt_id"));
        Reconciliation reconciled = reconcileAttempt(str(task.get("flink_job_reference")), str(task.get("yarn_application_name")));
        if (reconciled.found()) {
            String status = reconciled.applicationId == null ? "RUNNING" : "SUBMITTING";
            int updated = jdbc.update("update sync_task set status=?,flink_job_id=coalesce(flink_job_id,?),yarn_application_id=coalesce(yarn_application_id,?),last_error=null,submitted_at=null,submit_reconciled_at=CURRENT_TIMESTAMP where id=? and status=? and coalesce(submit_attempt_id,'')=?", status, reconciled.jobId, reconciled.applicationId, task.get("id"), observed, attemptId);
            // A stop that was waiting for the missing identifier must now cancel what was just found.
            if (updated == 1 && "STOPPING".equals(observed)) cancelRemote(reconciled.applicationId, reconciled.jobId);
            return;
        }
        parkUnknown(task.get("id"), observed, attemptId, "提交结果未知，已停止自动重试：" + reconciled.detail + "；请人工核实远程 Flink/YARN 后再处理");
    }

    /**
     * Looks the attempt up by the handle that was persisted before submission: the pinned Flink job id, or the YARN
     * application name. A query that cannot reach the cluster reports unknown, and so does a query that finds
     * nothing: an absence seen once is not proof that nothing was submitted.
     */
    private Reconciliation reconcileAttempt(String jobReference, String applicationName) {
        try {
            if (!jobReference.isEmpty()) {
                return flink.find(jobReference) != null
                        ? Reconciliation.found(null, jobReference, "Flink 集群中存在提交时指定的 Job " + jobReference)
                        : Reconciliation.notFound("本次对账未在 Flink 集群中找到 Job " + jobReference + "（单次未查到不构成未提交的证明）");
            }
            if (!applicationName.isEmpty()) {
                List<String> ids = yarn.findByApplicationName(applicationName);
                if (ids.size() == 1) return Reconciliation.found(ids.get(0), null, "YARN 中存在应用名 " + applicationName + " 的 Application " + ids.get(0));
                if (ids.isEmpty()) return Reconciliation.notFound("本次对账未在 YARN 列表中找到应用名 " + applicationName + " 的 Application（单次未查到不构成未提交的证明）");
                return Reconciliation.notFound("YARN 中存在多个应用名 " + applicationName + " 的 Application: " + ids);
            }
            return Reconciliation.notFound("提交记录缺少可核实的远程标识（旧版本提交）");
        } catch (Exception e) {
            return Reconciliation.notFound("无法查询远程状态: " + message(e));
        }
    }

    /**
     * Parks an unresolved attempt as UNKNOWN. UNKNOWN is never retryable and never auto-resolved: only positive
     * remote evidence or an operator decision moves it, so the same attempt cannot silently resubmit.
     */
    private void parkUnknown(Object taskId, String observed, String attemptId, String reason) {
        jdbc.update("update sync_task set status='UNKNOWN',last_error=?,submitted_at=null,submit_unknown_at=coalesce(submit_unknown_at,CURRENT_TIMESTAMP),submit_reconciled_at=CURRENT_TIMESTAMP where id=? and status=? and coalesce(submit_attempt_id,'')=?", reason, taskId, observed, attemptId);
    }

    private void cancelRemote(String applicationId, String jobId) {
        if (!str(applicationId).isEmpty()) yarn.kill(applicationId);
        if (!str(jobId).isEmpty()) flink.cancel(jobId);
    }

    /** Session-mode job id of one attempt: stable, unique per attempt and never reused. */
    private String jobReference(long taskId, String attemptId) {
        return UUID.nameUUIDFromBytes(("cdc-task-" + taskId + ":" + attemptId).getBytes(StandardCharsets.UTF_8)).toString().replace("-", "");
    }

    private String str(Object value) { return value == null ? "" : String.valueOf(value).trim(); }

    /** One reconciliation outcome: an identity was found in the cluster, or it was not found by this one lookup. */
    private static final class Reconciliation {
        final String applicationId, jobId, detail;
        private Reconciliation(String applicationId, String jobId, String detail) {
            this.applicationId = applicationId; this.jobId = jobId; this.detail = detail;
        }
        static Reconciliation found(String applicationId, String jobId, String detail) { return new Reconciliation(applicationId, jobId, detail); }
        static Reconciliation notFound(String detail) { return new Reconciliation(null, null, detail); }
        boolean found() { return applicationId != null || jobId != null; }
    }

    /** The remote side of this attempt is still unknown: the row is already parked as UNKNOWN, do not retry. */
    private UnresolvedSubmissionException unresolved(long taskId, String attemptId, String detail, Map<String, Object> source, Map<String, Object> iceberg) {
        String reason = sanitize("提交结果未知，已停止自动重试：" + detail + "；请人工核实 Flink/YARN 后再处理", source, iceberg);
        parkUnknown(taskId, "SUBMITTING", attemptId, reason);
        return new UnresolvedSubmissionException(reason);
    }

    /** Same as {@link #unresolved} but the write-back itself may be what failed: never mask the original reason. */
    private UnresolvedSubmissionException unresolvedQuietly(long taskId, String attemptId, String detail, Map<String, Object> source, Map<String, Object> iceberg) {
        try {
            return unresolved(taskId, attemptId, detail, source, iceberg);
        } catch (Exception e) {
            // The row keeps SUBMITTING without an identity; the watchdog then parks it as UNKNOWN.
            return new UnresolvedSubmissionException(sanitize("提交结果未知，已停止自动重试：" + detail + "；请人工核实 Flink/YARN 后再处理", source, iceberg));
        }
    }

    /** Raised after the row is parked as UNKNOWN so the generic failure handler cannot overwrite it with FAILED. */
    static final class UnresolvedSubmissionException extends IllegalStateException {
        UnresolvedSubmissionException(String message) { super(message); }
    }

    public void validateBinding(Map<String, Object> body) {
        Object id = body.get("icebergConfigId");
        if (id == null || String.valueOf(id).trim().isEmpty()) return;
        connection(id);
        String sql = String.valueOf(body.getOrDefault("sqlScript", ""));
        String database = identifier(body.get("targetDatabase"), "目标数据库");
        String table = identifier(body.get("targetTable"), "目标表");
        String rendered = sql.replace("${TARGET_DATABASE}", quoted(database)).replace("${TARGET_TABLE}", quoted(table));
        if (!hasExpectedInsert(rendered, database, table)) {
            throw new IllegalArgumentException("SQL 的 INSERT 目标必须与目标表一致：lake." + database + "." + table + "；不支持的写法请显式修改 SQL");
        }
    }

    private Map<String, Object> connection(Object id) {
        if (id == null || String.valueOf(id).trim().isEmpty()) return null;
        try { return jdbc.queryForMap("select * from iceberg_config where id=?", id); }
        catch (Exception e) { throw new IllegalArgumentException("指定的 Iceberg 连接不存在"); }
    }

    private String identifier(Object value, String label) {
        String v = value == null ? "" : String.valueOf(value).trim();
        if (!v.matches("[A-Za-z_][A-Za-z0-9_]*")) throw new IllegalArgumentException(label + "必须是安全标识符");
        return v;
    }

    private boolean hasExpectedInsert(String sql, String database, String table) {
        boolean useLake = false; int inserts = 0;
        // Capture only the qualified table name, never the optional target column list.
        // Binding identifiers follow identifier(); column names may be backtick-quoted.
        String tablePart = "(?:[A-Za-z_][A-Za-z0-9_]*|`[A-Za-z_][A-Za-z0-9_]*`)";
        String column = "(?:[A-Za-z_][A-Za-z0-9_]*|`(?:[^`]|``)+`)";
        Pattern insertPattern = Pattern.compile("(?is)^insert\\s+into\\s+("
                + tablePart + "(?:\\s*\\.\\s*" + tablePart + "){1,2})"
                + "(?:\\s*\\(\\s*" + column + "(?:\\s*,\\s*" + column + ")*\\s*\\))?"
                + "\\s+(?:select|values|query)\\b");
        for (String statement : statements(sql)) {
            String s = statement.trim();
            Matcher use = Pattern.compile("(?is)^use\\s+catalog\\s+(`?)([A-Za-z_][A-Za-z0-9_]*)\\1$").matcher(s);
            if (use.find()) { useLake = "lake".equalsIgnoreCase(use.group(2)); continue; }
            if (Pattern.compile("(?is)^create\\s+catalog\\s+(`?)([A-Za-z_][A-Za-z0-9_]*)\\1\\b").matcher(s).find()) continue;
            Matcher insert = insertPattern.matcher(s);
            if (!insert.find()) {
                if (Pattern.compile("(?is)^(insert|execute|begin)\\b").matcher(s).find()) return false;
                continue;
            }
            inserts++;
            String target = insert.group(1).trim().replaceAll("\\s+", "").replace("`", "");
            String expected = database + "." + table;
            String expectedLake = "lake." + expected;
            if (!(target.equalsIgnoreCase(expected) && useLake) && !target.equalsIgnoreCase(expectedLake)) return false;
        }
        return inserts == 1;
    }

    private boolean hasCatalogSetup(String sql) {
        for (String statement : statements(sql)) {
            if (Pattern.compile("(?is)^create\\s+catalog\\s+`?lake`?\\b").matcher(statement.trim()).find()) return true;
        }
        return false;
    }

    private List<String> statements(String sql) {
        List<String> out = new ArrayList<>(); StringBuilder b = new StringBuilder(); char quote = 0; boolean line = false, block = false;
        for (int i = 0; i < sql.length(); i++) { char c = sql.charAt(i), n = i + 1 < sql.length() ? sql.charAt(i + 1) : 0;
            if (line) { if (c == '\n') line = false; continue; } if (block) { if (c == '*' && n == '/') { block = false; i++; } continue; }
            if (quote != 0) { b.append(c); if (c == quote && (i == 0 || sql.charAt(i - 1) != '\\')) quote = 0; continue; }
            if (c == '-' && n == '-') { line = true; i++; continue; } if (c == '/' && n == '*') { block = true; i++; continue; }
            if (c == '\'' || c == '"' || c == '`') { quote = c; b.append(c); continue; } if (c == ';') { out.add(b.toString()); b.setLength(0); } else b.append(c);
        } out.add(b.toString()); return out;
    }

    private String quoted(String value) { return "`" + value + "`"; }
    private void validateRenderedBinding(String sql, Map<String, Object> task) {
        String db = identifier(task.get("target_database"), "目标数据库"), table = identifier(task.get("target_table"), "目标表");
        if (!hasExpectedInsert(sql, db, table)) throw new IllegalArgumentException("SQL 的 INSERT 目标必须与目标表一致");
    }

    private String sanitize(String message, Map<String,Object> source, Map<String,Object> iceberg) {
        String safe = message == null ? "任务提交失败" : message;
        for (Map<String,Object> row : Arrays.asList(source, iceberg)) if (row != null) for (String key : Arrays.asList("password", "password_ciphertext", "kodo_access_key", "kodo_secret_key")) if (row.get(key) != null) safe = safe.replace(String.valueOf(row.get(key)), "[REDACTED]");
        return safe;
    }

    private String catalogSql(Map<String, Object> c) {
        return "CREATE CATALOG lake WITH (" +
                "'type'='iceberg', 'catalog-type'='hive', " +
                "'uri'='" + sql(c.get("hive_metastore_uri")) + "', " +
                "'warehouse'='" + sql(c.get("warehouse")) + "', " +
                "'io-impl'='org.apache.iceberg.aws.s3.S3FileIO', " +
                "'s3.endpoint'='" + sql(c.get("kodo_endpoint")) + "', " +
                "'s3.access-key-id'='" + sql(c.get("kodo_access_key")) + "', " +
                "'s3.secret-access-key'='" + sql(c.get("kodo_secret_key")) + "', " +
                "'s3.path-style-access'='" + sql(c.get("path_style_access")) + "', " +
                "'client.region'='" + sql(c.get("region")) + "');";
    }

    private String sql(Object value) { return value == null ? "" : String.valueOf(value).replace("'", "''"); }

    private String render(String sql, Map<String, Object> source, Map<String, Object> task, Map<String, Object> iceberg) {
        Map<String, String> values = new HashMap<>();
        put(values, "SOURCE_TYPE", source.get("type")); put(values, "SOURCE_HOST", source.get("host")); put(values, "SOURCE_PORT", source.get("port"));
        put(values, "SOURCE_DATABASE", task.get("source_database")); put(values, "SOURCE_TABLE", task.get("source_table"));
        put(values, "SOURCE_USER", source.get("username")); put(values, "SOURCE_PASSWORD", source.get("password_ciphertext")); put(values, "SOURCE_TYPE", source.get("type"));
        if (iceberg != null) put(values, "TARGET_DATABASE", quoted(identifier(task.get("target_database"), "目标数据库")));
        if (iceberg != null) put(values, "TARGET_TABLE", quoted(identifier(task.get("target_table"), "目标表")));
        if (iceberg != null) {
            put(values, "ICEBERG_HIVE_URI", iceberg.get("hive_metastore_uri")); put(values, "ICEBERG_WAREHOUSE", iceberg.get("warehouse"));
            put(values, "KODO_ENDPOINT", iceberg.get("kodo_endpoint")); put(values, "KODO_ACCESS_KEY", iceberg.get("kodo_access_key")); put(values, "KODO_SECRET_KEY", iceberg.get("kodo_secret_key"));
        }
        Matcher matcher = Pattern.compile("\\$\\{([A-Z0-9_]+)\\}").matcher(sql); StringBuffer rendered = new StringBuffer();
        while (matcher.find()) {
            String value = values.get(matcher.group(1));
            if (value == null) throw new IllegalArgumentException("SQL 包含未解析的平台变量");
            if (!matcher.group(1).startsWith("TARGET_")) value = value.replace("\\", "\\\\").replace("'", "''");
            matcher.appendReplacement(rendered, Matcher.quoteReplacement(value));
        }
        matcher.appendTail(rendered); if (rendered.toString().contains("${")) throw new IllegalArgumentException("SQL 包含未解析的平台变量");
        return rendered.toString();
    }
    private void put(Map<String, String> map, String key, Object value) { if (value != null) map.put(key, String.valueOf(value)); }
    private void add(List<String> args, String key, Object value) { args.add("--" + key); args.add(String.valueOf(value)); }
    private String message(Exception e) { return e.getMessage() == null ? e.toString() : e.getMessage(); }
}
