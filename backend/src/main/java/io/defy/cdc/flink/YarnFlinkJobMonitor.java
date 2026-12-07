package io.defy.cdc.flink;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.core.env.Environment;
import org.springframework.http.client.HttpComponentsClientHttpRequestFactory;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestClientException;
import org.springframework.web.client.RestTemplate;

import java.net.URI;
import java.util.*;
import java.util.concurrent.TimeUnit;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Reads both layers of one YARN-hosted Flink task: the YARN application report produced by
 * {@code yarn application -status} and the Flink job that application hosts, through the
 * JobManager REST endpoint of that application.
 *
 * <p>The YARN container owns the task lifecycle. The inner Flink job is diagnostic only:
 * Flink restarts a failed job under a new job id while the same application keeps running,
 * so an inner state must never drive {@code sync_task.status}, and the inner job id is never
 * written to {@code sync_task.flink_job_id} (that column is the session-mode job used by stop).
 *
 * <p>An unparseable report, a missing REST endpoint or an unreachable JobManager yields
 * {@link #UNKNOWN} / {@link #UNREACHABLE}; neither is ever reported as {@code RUNNING}.
 */
@Component
public class YarnFlinkJobMonitor {
    /** Reported when no evidence exists about a layer. */
    public static final String UNKNOWN = "UNKNOWN";
    /** Reported when the JobManager REST endpoint could not be read. */
    public static final String UNREACHABLE = "UNREACHABLE";
    /** Reported when the application runs but exposes no Flink job yet. */
    public static final String NOT_FOUND = "NOT_FOUND";

    /** Observation fields a task detail response exposes, so a discarded poll map is not the only consumer. */
    public static final List<String> DETAIL_KEYS = Collections.unmodifiableList(Arrays.asList(
            "yarn_state", "yarn_final_state", "yarn_flink_job_id", "yarn_flink_job_state",
            "yarn_flink_rest_url", "yarn_flink_rest_reachable"));

    private static final Pattern STATE = Pattern.compile("(?m)^[ \t]*State[ \t]*:[ \t]*([A-Z_]+)");
    private static final Pattern FINAL_STATE = Pattern.compile("(?m)^[ \t]*Final-State[ \t]*:[ \t]*([A-Z_]+)");
    private static final Pattern TRACKING_URL = Pattern.compile("(?m)^[ \t]*Tracking-URL[ \t]*:[ \t]*(\\S+)");
    private static final List<String> INNER_FAULTS = Arrays.asList("FAILED", "CANCELED", "FINISHED");

    private final Environment env;
    private final RestTemplate rest;

    @Autowired
    public YarnFlinkJobMonitor(Environment env) { this(env, restTemplate()); }

    YarnFlinkJobMonitor(Environment env, RestTemplate rest) { this.env = env; this.rest = rest; }

    /** Combines the YARN report with the inner Flink job state of the same application. */
    /** Reads the current inner JobManager checkpoint report through the YARN application's own REST endpoint. */
    public Map checkpoints(Observation observation, String expectedJobId) {
        if (!expectedJobId.equals(observation.flinkJobId))
            throw new IllegalStateException("YARN 内部 Job ID 与本次提交不一致，保留已有恢复点");
        if (observation.flinkJobId == null || observation.flinkRestUrl == null || !observation.flinkRestReachable)
            throw new IllegalStateException("YARN Application 的 Flink JobManager 尚不可访问");
        Map result = rest.getForObject(observation.flinkRestUrl + "/jobs/" + observation.flinkJobId + "/checkpoints", Map.class);
        if (result == null) throw new IllegalStateException("Flink 未返回 checkpoint 状态");
        return result;
    }

    public Observation observe(String applicationId, String yarnStatusOutput) {
        String state = first(STATE, yarnStatusOutput);
        String finalState = first(FINAL_STATE, yarnStatusOutput);
        if (state == null) return new Observation(null, null, null, UNKNOWN, null, false, null, null);
        if ("RUNNING".equals(state)) {
            Inner inner = inner(applicationId, first(TRACKING_URL, yarnStatusOutput));
            return new Observation(state, finalState, inner.jobId, inner.jobState, inner.restUrl, inner.reachable, "RUNNING", inner.fault);
        }
        return new Observation(state, finalState, null, UNKNOWN, null, false, lifecycle(state, finalState), fault(state, finalState));
    }

    private Inner inner(String applicationId, String trackingUrl) {
        String restUrl = restBase(applicationId, trackingUrl);
        // Unknown address stays unknown: the container state is the only confirmed evidence.
        if (restUrl == null) return new Inner(null, UNKNOWN, null, false, null);
        Map body;
        try {
            body = rest.getForObject(restUrl + "/jobs/overview", Map.class);
        } catch (RestClientException | IllegalArgumentException e) {
            return new Inner(null, UNREACHABLE, restUrl, false, null);
        }
        Object jobs = body == null ? null : body.get("jobs");
        if (!(jobs instanceof List) || ((List) jobs).isEmpty()) return new Inner(null, NOT_FOUND, restUrl, true, null);
        Map job = newest((List) jobs);
        String jobId = text(job.get("jid"));
        String jobState = text(job.get("state"));
        if (jobState == null)
            return new Inner(jobId, UNKNOWN, restUrl, true, null);
        String fault = INNER_FAULTS.contains(jobState)
                ? "内部 Flink Job " + (jobId == null ? "" : jobId + " ") + "状态为 " + jobState + "，但 YARN Application 仍在运行"
                : null;
        return new Inner(jobId, jobState, restUrl, true, fault);
    }

    private Map newest(List jobs) {
        Map newest = null;
        long started = Long.MIN_VALUE;
        for (Object candidate : jobs) {
            if (!(candidate instanceof Map)) continue;
            Map job = (Map) candidate;
            Object start = job.get("start-time");
            long value = start instanceof Number ? ((Number) start).longValue() : Long.MIN_VALUE;
            if (newest == null || value > started) { newest = job; started = value; }
        }
        return newest;
    }

    /**
     * The JobManager REST base: from cluster configuration when set, otherwise from the
     * Tracking-URL of the YARN report (produced by our own yarn client), restricted to the
     * configured hosts when an allowlist exists.
     */
    private String restBase(String applicationId, String trackingUrl) {
        String configured = text(env.getProperty("flink.yarn-rest-url", ""));
        String raw = configured == null ? trackingUrl : configured.replace("{applicationId}", applicationId);
        if (raw == null) return null;
        URI uri;
        try { uri = URI.create(raw.trim()); } catch (IllegalArgumentException e) { return null; }
        String scheme = uri.getScheme() == null ? "" : uri.getScheme().toLowerCase(Locale.ROOT);
        if (!"http".equals(scheme) && !"https".equals(scheme)) return null;
        if (uri.getHost() == null || uri.getRawUserInfo() != null) return null;
        if (configured == null && !allowedHost(uri.getHost())) return null;
        StringBuilder base = new StringBuilder(scheme).append("://").append(uri.getHost());
        if (uri.getPort() != -1) base.append(':').append(uri.getPort());
        String path = uri.getRawPath() == null ? "" : uri.getRawPath();
        while (path.endsWith("/")) path = path.substring(0, path.length() - 1);
        return base.append(path).toString();
    }

    private boolean allowedHost(String host) {
        String allowed = text(env.getProperty("flink.yarn-rest-allowed-hosts", ""));
        if (allowed == null) return true;
        String subject = host.toLowerCase(Locale.ROOT);
        for (String entry : allowed.split(",")) {
            String candidate = entry.trim().toLowerCase(Locale.ROOT);
            if (candidate.isEmpty()) continue;
            if (candidate.startsWith(".") ? subject.endsWith(candidate) || subject.equals(candidate.substring(1)) : subject.equals(candidate)) return true;
        }
        return false;
    }

    private String lifecycle(String state, String finalState) {
        switch (state) {
            case "NEW": case "NEW_SAVING": case "SUBMITTED": case "ACCEPTED": return "SUBMITTING";
            case "KILLING": return "STOPPING";
            case "KILLED": return "CANCELED";
            case "FAILED": case "REJECTED": return "FAILED";
            case "FINISHED":
                if ("FAILED".equals(finalState)) return "FAILED";
                if ("KILLED".equals(finalState)) return "CANCELED";
                // SUCCEEDED, and the UNDEFINED some cluster versions still print for a clean exit.
                return "FINISHED";
            default: return null; // No usable YARN report: keep the last confirmed state.
        }
    }

    private String fault(String state, String finalState) {
        if ("FAILED".equals(state) || "REJECTED".equals(state)) return "YARN Application 状态为 " + state;
        if ("FINISHED".equals(state) && "FAILED".equals(finalState)) return "YARN Application 以 FAILED 结束";
        return null;
    }

    private static String first(Pattern pattern, String text) {
        if (text == null) return null;
        Matcher matcher = pattern.matcher(text);
        return matcher.find() ? matcher.group(1) : null;
    }

    private static String text(Object value) {
        if (value == null) return null;
        String trimmed = String.valueOf(value).trim();
        return trimmed.isEmpty() ? null : trimmed;
    }

    private static RestTemplate restTemplate() {
        HttpComponentsClientHttpRequestFactory factory = new HttpComponentsClientHttpRequestFactory();
        factory.setConnectTimeout((int) TimeUnit.SECONDS.toMillis(2));
        factory.setConnectionRequestTimeout((int) TimeUnit.SECONDS.toMillis(2));
        factory.setReadTimeout((int) TimeUnit.SECONDS.toMillis(10));
        return new RestTemplate(factory);
    }

    /** One observation of both layers; {@code platformStatus} is {@code null} when nothing may change. */
    public static final class Observation {
        private final String yarnState;
        private final String yarnFinalState;
        private final String flinkJobId;
        private final String flinkJobState;
        private final String flinkRestUrl;
        private final boolean flinkRestReachable;
        private final String platformStatus;
        private final String lastError;

        Observation(String yarnState, String yarnFinalState, String flinkJobId, String flinkJobState,
                    String flinkRestUrl, boolean flinkRestReachable, String platformStatus, String lastError) {
            this.yarnState = yarnState;
            this.yarnFinalState = yarnFinalState;
            this.flinkJobId = flinkJobId;
            this.flinkJobState = flinkJobState;
            this.flinkRestUrl = flinkRestUrl;
            this.flinkRestReachable = flinkRestReachable;
            this.platformStatus = platformStatus;
            this.lastError = lastError;
        }

        public String getPlatformStatus() { return platformStatus; }
        public String getLastError() { return lastError; }

        /** Fields for the task detail response; never written to {@code sync_task.flink_job_id}. */
        public Map<String, Object> toDetail() {
            Map<String, Object> detail = new LinkedHashMap<>();
            detail.put("yarn_state", yarnState == null ? UNKNOWN : yarnState);
            detail.put("yarn_final_state", yarnFinalState == null ? UNKNOWN : yarnFinalState);
            detail.put("yarn_flink_job_id", flinkJobId);
            detail.put("yarn_flink_job_state", flinkJobState == null ? UNKNOWN : flinkJobState);
            detail.put("yarn_flink_rest_url", flinkRestUrl);
            detail.put("yarn_flink_rest_reachable", flinkRestReachable);
            return detail;
        }
    }

    private static final class Inner {
        private final String jobId;
        private final String jobState;
        private final String restUrl;
        private final boolean reachable;
        private final String fault;

        private Inner(String jobId, String jobState, String restUrl, boolean reachable, String fault) {
            this.jobId = jobId;
            this.jobState = jobState;
            this.restUrl = restUrl;
            this.reachable = reachable;
            this.fault = fault;
        }
    }
}
