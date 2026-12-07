package io.defy.cdc.controller;

import io.defy.cdc.restore.RestorePlan;
import io.defy.cdc.restore.TaskStateLocations;
import io.defy.cdc.service.SyncTaskService;
import org.springframework.core.env.Environment;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;

import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;

/**
 * 显式状态恢复入口：操作员必须贴出已完成的状态路径（{@code chk-<编号>} 或 {@code savepoint-*}），
 * 平台不猜最新状态；恢复失败时任务标记为 FAILED，不会自动退回冷启动。
 */
@RestController
@RequestMapping("/api/sync-tasks")
public class SyncTaskRestoreController {
    private final JdbcTemplate jdbc;
    private final SyncTaskService service;
    private final Environment env;

    public SyncTaskRestoreController(JdbcTemplate jdbc, SyncTaskService service, Environment env) {
        this.jdbc = jdbc; this.service = service; this.env = env;
    }

    @GetMapping("/{id}/restore-options")
    public Map<String, Object> options(@PathVariable long id) {
        Map<String, Object> task = jdbc.queryForMap("select id,status,deployment_mode from sync_task where id=?", id);
        TaskStateLocations locations = TaskStateLocations.of(env, id);
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("taskId", Long.valueOf(id));
        body.put("status", task.get("status"));
        body.put("deploymentMode", deploymentMode());
        body.put("checkpointDir", locations.checkpointDir());
        body.put("savepointDir", locations.savepointDir());
        body.put("modes", Arrays.asList(RestorePlan.Source.COLD_START.apiValue(),
                RestorePlan.Source.CHECKPOINT.apiValue(), RestorePlan.Source.SAVEPOINT.apiValue()));
        body.put("checkpointHint", "粘贴已完成检查点的完整外部路径：" + locations.checkpointDir()
                + "/<原 Flink Job ID>/chk-<编号>。填写包含 _metadata 的目录，不要填写 _metadata 文件本身。平台的普通“停止”是 cancel，外部化检查点会保留；普通启动使用上次作业最近成功的检查点；无法确认时不会冷启动。");
        body.put("savepointHint", "带 savepoint 停止任务后才会有 savepoint 路径，平台的普通“停止”不产生 savepoint："
                + ("yarn-application".equals(deploymentMode())
                ? "flink stop -p " + savepointTarget(locations) + " <jobId>"
                : "POST <FLINK_REST_URL>/jobs/<jobId>/stop {\"targetDirectory\":\"" + escape(savepointTarget(locations)) + "\"}，"
                + "再用 GET <FLINK_REST_URL>/jobs/<jobId>/savepoints/<triggerId> 取 operation.location")
                + "。把返回的 savepoint-* 目录贴到恢复路径。");
        return body;
    }

    @PostMapping("/{id}/restore")
    public Map<String, Object> restore(@PathVariable long id, @RequestBody(required = false) Map<String, Object> body) {
        if (body == null || body.isEmpty()) return service.startAsync(id);
        if (body.get("mode") == null || body.get("mode").toString().trim().isEmpty())
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "请显式指定恢复方式");
        RestorePlan plan;
        try {
            plan = RestorePlan.parse(body, TaskStateLocations.of(env, id));
        } catch (IllegalArgumentException e) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, e.getMessage());
        }
        return service.startAsync(id, plan);
    }

    private String deploymentMode() {
        return env.getProperty("flink.deployment-mode", "session").trim().toLowerCase(Locale.ROOT);
    }

    private String savepointTarget(TaskStateLocations locations) {
        return locations.savepointDir().isEmpty() ? locations.checkpointDir() + "/savepoints" : locations.savepointDir();
    }

    private String escape(String value) { return value.replace("\\", "\\\\").replace("\"", "\\\""); }
}
