package io.defy.cdc.monitoring;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import org.springframework.web.client.RestTemplate;

import java.sql.Timestamp;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

/** Exposes task health metrics and emits deduplicated operational alerts. */
@Service
public class CdcMonitoringService {
    private static final Logger LOG = LoggerFactory.getLogger(CdcMonitoringService.class);
    private final JdbcTemplate jdbc;
    private final RestTemplate http = new RestTemplate();
    private final String webhook;
    private final boolean enabled;
    private final int unknownMinutes;
    private final int checkpointFailures;
    private final AtomicInteger running = new AtomicInteger();
    private final AtomicInteger failed = new AtomicInteger();
    private final AtomicInteger unknown = new AtomicInteger();
    private final AtomicInteger submitting = new AtomicInteger();
    private final Map<String, Instant> activeAlerts = new ConcurrentHashMap<>();

    public CdcMonitoringService(JdbcTemplate jdbc, MeterRegistry registry, org.springframework.core.env.Environment env) {
        this.jdbc = jdbc;
        this.webhook = env.getProperty("cdc.alerting.webhook-url", "").trim();
        this.enabled = Boolean.parseBoolean(env.getProperty("cdc.alerting.enabled", "true"));
        this.unknownMinutes = Integer.parseInt(env.getProperty("cdc.alerting.unknown-threshold-minutes", "30"));
        this.checkpointFailures = Integer.parseInt(env.getProperty("cdc.alerting.checkpoint-failure-threshold", "3"));
        Gauge.builder("cdc_tasks", running, AtomicInteger::get).tag("status", "RUNNING").register(registry);
        Gauge.builder("cdc_tasks", failed, AtomicInteger::get).tag("status", "FAILED").register(registry);
        Gauge.builder("cdc_tasks", unknown, AtomicInteger::get).tag("status", "UNKNOWN").register(registry);
        Gauge.builder("cdc_tasks", submitting, AtomicInteger::get).tag("status", "SUBMITTING").register(registry);
    }

    @Scheduled(fixedDelayString = "${cdc.alerting.scan-interval-ms:30000}")
    public void scan() {
        try {
            Map<String, Object> counts = jdbc.queryForMap("select " +
                    "sum(case when status='RUNNING' then 1 else 0 end) running_count," +
                    "sum(case when status='FAILED' then 1 else 0 end) failed_count," +
                    "sum(case when status='UNKNOWN' then 1 else 0 end) unknown_count," +
                    "sum(case when status='SUBMITTING' then 1 else 0 end) submitting_count from sync_task");
            running.set(number(counts.get("running_count")));
            failed.set(number(counts.get("failed_count")));
            unknown.set(number(counts.get("unknown_count")));
            submitting.set(number(counts.get("submitting_count")));
            if (failed.get() > 0) alert("tasks.failed", "存在 " + failed.get() + " 个 FAILED 任务"); else clear("tasks.failed");
            if (unknown.get() > 0) alert("tasks.unknown", "存在 " + unknown.get() + " 个 UNKNOWN 任务，请人工核实"); else clear("tasks.unknown");
            scanUnknownAge();
            scanCheckpointFailures();
        } catch (Exception e) {
            LOG.warn("CDC monitoring scan failed: {}", e.getMessage());
            alert("monitoring.database", "CDC 监控无法读取管理库: " + e.getClass().getSimpleName());
        }
    }

    private void scanCheckpointFailures() {
        Integer count = jdbc.queryForObject("select count(*) from sync_task where status in ('RUNNING','SUBMITTING') and lower(coalesce(last_error,'')) like '%checkpoint%'", Integer.class);
        if (count != null && count >= checkpointFailures) alert("checkpoint.failures", count + " 个活动任务最近报告了 Checkpoint 错误"); else clear("checkpoint.failures");
    }

    private void scanUnknownAge() {
        Timestamp cutoff = new Timestamp(System.currentTimeMillis() - unknownMinutes * 60_000L);
        Integer count = jdbc.queryForObject("select count(*) from sync_task where status='UNKNOWN' and coalesce(submit_unknown_at, updated_at) < ?", Integer.class, cutoff);
        if (count != null && count > 0) alert("tasks.unknown.age", count + " 个 UNKNOWN 任务超过 " + unknownMinutes + " 分钟"); else clear("tasks.unknown.age");
    }

    private int number(Object value) { return value == null ? 0 : ((Number) value).intValue(); }

    private void alert(String key, String message) {
        if (!enabled || activeAlerts.putIfAbsent(key, Instant.now()) != null) return;
        LOG.error("CDC_ALERT key={} message={}", key, message);
        if (!webhook.isEmpty()) {
            try {
                Map<String, String> body = new LinkedHashMap<>();
                body.put("source", "cdc-platform"); body.put("severity", "critical"); body.put("key", key); body.put("message", message); body.put("time", Instant.now().toString());
                http.postForEntity(webhook, body, Void.class);
            } catch (Exception e) { LOG.warn("CDC alert webhook failed for {}: {}", key, e.getMessage()); }
        }
    }

    private void clear(String key) { activeAlerts.remove(key); }
}
