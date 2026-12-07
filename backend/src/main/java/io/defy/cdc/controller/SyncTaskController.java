package io.defy.cdc.controller;

import io.defy.cdc.service.SyncTaskService;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;
import java.util.*;

@RestController
@RequestMapping("/api/sync-tasks")
public class SyncTaskController {
    private final JdbcTemplate jdbc; private final SyncTaskService service;
    public SyncTaskController(JdbcTemplate jdbc, SyncTaskService service) { this.jdbc = jdbc; this.service = service; }
    private void validate(Map<String, Object> b) {
        if (blank(b.get("name"))) bad("任务名称不能为空");
        if (blank(b.get("sqlScript"))) bad("SQL 脚本不能为空");
        Object interval = b.get("checkpointIntervalMs");
        if (blank(interval) || "0".equals(interval.toString().trim())) b.put("checkpointIntervalMs", 0);
        else bounded(b, "checkpointIntervalMs", 0, 1000, 3600000);
        bounded(b, "parallelism", 1, 1, 64);
        try {
            io.defy.cdc.flink.TaskAdvancedConfig.validate(b);
            b.put("jobmanagerMemoryMb", io.defy.cdc.flink.TaskMemory.parse(b.get("jobmanagerMemoryMb")));
            b.put("taskmanagerMemoryMb", io.defy.cdc.flink.TaskMemory.parse(b.get("taskmanagerMemoryMb")));
        } catch (IllegalArgumentException e) { bad(e.getMessage()); }
    }
    private boolean blank(Object v) { return v == null || String.valueOf(v).trim().isEmpty(); }
    private void bad(String message) { throw new ResponseStatusException(HttpStatus.BAD_REQUEST, message); }
    private void bounded(Map<String, Object> b, String key, int fallback, int min, int max) {
        try { int n = Integer.parseInt(String.valueOf(b.getOrDefault(key, fallback))); if (n >= min && n <= max) return; } catch (NumberFormatException ignored) { }
        bad(key + " 必须是 " + min + " 到 " + max + " 之间的整数");
    }
    @GetMapping public List<Map<String, Object>> list() { return jdbc.queryForList("select *, iceberg_config_id from sync_task order by id desc"); }
    @PostMapping public Map<String, Object> create(@RequestBody Map<String, Object> b) { validate(b); service.validateBinding(b); jdbc.update("insert into sync_task(name,source_id,source_database,source_schema,source_table,target_database,target_table,primary_keys,startup_mode,mysql_server_id,checkpoint_interval_ms,parallelism,sql_script,iceberg_config_id,jobmanager_memory_mb,taskmanager_memory_mb,state_backend,checkpoint_incremental,checkpoint_timeout_ms,checkpoint_min_pause_ms,checkpoint_tolerable_failures,recovery_source) values(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,'cold-start')", b.get("name"), b.get("sourceId"), b.getOrDefault("sourceDatabase", ""), b.get("sourceSchema"), b.getOrDefault("sourceTable", ""), b.getOrDefault("targetDatabase", ""), b.getOrDefault("targetTable", ""), b.getOrDefault("primaryKeys", ""), b.getOrDefault("startupMode", "initial"), b.getOrDefault("mysqlServerId", 0), b.get("checkpointIntervalMs"), b.getOrDefault("parallelism", 1), b.get("sqlScript"), b.get("icebergConfigId"), b.get("jobmanagerMemoryMb"), b.get("taskmanagerMemoryMb"), b.get("stateBackend"), b.get("checkpointIncremental"), b.get("checkpointTimeoutMs"), b.get("checkpointMinPauseMs"), b.get("checkpointTolerableFailures")); return Collections.singletonMap("message", "created"); }
    @PutMapping("/{id}") public Map<String, Object> update(@PathVariable long id, @RequestBody Map<String, Object> b) { validate(b); service.validateBinding(b); int changed = jdbc.update("update sync_task set backend_change_pending=case when coalesce(state_backend,'')<>coalesce(?,'') then true else backend_change_pending end,name=?,source_id=?,source_database=?,source_schema=?,source_table=?,target_database=?,target_table=?,primary_keys=?,startup_mode=?,mysql_server_id=?,checkpoint_interval_ms=?,parallelism=?,sql_script=?,iceberg_config_id=?,jobmanager_memory_mb=?,taskmanager_memory_mb=?,state_backend=?,checkpoint_incremental=?,checkpoint_timeout_ms=?,checkpoint_min_pause_ms=?,checkpoint_tolerable_failures=?,status='DRAFT',recovery_revision=recovery_revision+1,recovery_job_id=case when recovery_source is null and recovery_job_id is null and deployment_mode='session' and length(flink_job_id)=32 then flink_job_id else recovery_job_id end,flink_job_id=null,yarn_application_id=null,last_error=null where id=? and status in " + io.defy.cdc.service.TaskMutation.INACTIVE, b.get("stateBackend"), b.get("name"), b.get("sourceId"), b.getOrDefault("sourceDatabase", ""), b.get("sourceSchema"), b.getOrDefault("sourceTable", ""), b.getOrDefault("targetDatabase", ""), b.getOrDefault("targetTable", ""), b.getOrDefault("primaryKeys", ""), b.getOrDefault("startupMode", "initial"), b.getOrDefault("mysqlServerId", 0), b.get("checkpointIntervalMs"), b.getOrDefault("parallelism", 1), b.get("sqlScript"), b.get("icebergConfigId"), b.get("jobmanagerMemoryMb"), b.get("taskmanagerMemoryMb"), b.get("stateBackend"), b.get("checkpointIncremental"), b.get("checkpointTimeoutMs"), b.get("checkpointMinPauseMs"), b.get("checkpointTolerableFailures"), id); requireChanged(changed); return Collections.singletonMap("message", "updated"); }
    @DeleteMapping("/{id}") public Map<String, Object> delete(@PathVariable long id) { requireChanged(jdbc.update("delete from sync_task where id=? and status in " + io.defy.cdc.service.TaskMutation.INACTIVE, id)); return Collections.singletonMap("message", "deleted"); }
    private void requireChanged(int count) { if (count != 1) throw new ResponseStatusException(HttpStatus.CONFLICT, "任务不存在或仍处于活动状态，请刷新后重试"); }
    @PostMapping("/{id}/reconcile") public Map reconcile(@PathVariable long id) { return service.reconcile(id); }
    @PostMapping("/{id}/resolve") public Map resolve(@PathVariable long id, @RequestBody Map<String,String> body) { return service.resolveUnknown(id, body.get("resolution"), body.get("note")); }
    @PostMapping("/{id}/start") public org.springframework.http.ResponseEntity<Map> start(@PathVariable long id) {
        return org.springframework.http.ResponseEntity.accepted().body(service.startAsync(id));
    }
    @PostMapping("/{id}/stop") public Map stop(@PathVariable long id) { return service.stop(id); }
    @GetMapping("/{id}/status") public Map status(@PathVariable long id) { return service.status(id); }
}
