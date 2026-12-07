# 提交 attempt 防重与远程对账

任务提交是「平台写库 → 远端启动」两段式动作，中间任何一步断开都会留下**结果未知**的提交。
本页说明平台如何为每次提交建立可核实的身份、超时后做什么，以及运维怎么人工收口。

## 1. 一次提交的身份

`SyncTaskService.start()` 在调用 Flink/YARN 之前，先用一条 claim 语句把 attempt 标识写进 `sync_task`：

```sql
update sync_task
   set status='SUBMITTING', submit_attempt_id=?, flink_job_reference=?, yarn_application_name=?,
       flink_job_id=null, yarn_application_id=null, last_error=null,
       submitted_at=CURRENT_TIMESTAMP, submit_unknown_at=null, submit_reconciled_at=null
 where id=? and status in ('DRAFT','FINISHED','FAILED','CANCELED','LOST')
```

- `submit_attempt_id`：本次提交的 UUID，claim 时生成。**任何**后续写回都带
  `and status='SUBMITTING' and submit_attempt_id=?`（停止/对账路径用
  `coalesce(submit_attempt_id,'')=?`，兼容 V5 之前的老行）。旧 attempt 的迟到写回因此既不生效，
  也不会覆盖新 attempt —— 没有 ABA。`uk_sync_task_submit_attempt` 唯一索引再加一道库级约束。
- `flink_job_reference`：session 模式这次提交**固定使用**的 Flink jobId
  （`UUID.nameUUIDFromBytes("cdc-task-<taskId>:<attemptId>")`）。Flink 1.20 的
  `POST /jars/:jarid/run` 支持 `jobId` 字段，JobManager 通过 `PIPELINE_FIXED_JOB_ID` 采用它，
  所以返回的 `jobid` 必须等于它；不一致说明集群没有采用，平台取消该 Job 并判失败，绝不跟踪无法对账的 Job。
- `yarn_application_name`：yarn-application 模式这次提交的 `yarn.application.name`
  （`cdc-task-<taskId>-<attemptId 前 8 位>`），是丢失 CLI 输出后按名称找回 Application 的把手。
- claim 条件用白名单（`status in <TaskMutation.INACTIVE>`）：只有明确处于终态的任务才允许启动，
  任何新状态/未知状态都 fail closed。

## 2. 提交返回什么就算成功

| 情况 | 判定依据 | 落库 |
| --- | --- | --- |
| session 返回 `jobid` | 等于 `flink_job_reference` | `RUNNING` + `flink_job_id` |
| session 返回的 `jobid` 不一致 | 集群未采用固定 id | 取消该 Job，`FAILED` |
| YARN 输出含 `application_*` | CLI 输出 | `SUBMITTING` + `yarn_application_id` |
| YARN 输出没有 id，但按名称查到唯一 Application | `yarn application -list -appStates ALL` 中名称精确匹配 | `SUBMITTING` + `yarn_application_id` |
| 调用抛错/超时，但按 `flink_job_reference` 查到 Job | `GET /jobs/<ref>` 返回 200 | `RUNNING` + `flink_job_id` |
| 调用抛错/超时，但按名称查到唯一 Application | 同上 | `SUBMITTING` + `yarn_application_id` |
| 查不到、或证明不了（集群不可达、代理 404、YARN 命令失败、多个同名应用、**单次未查到**、旧版本老行无标识） | 无肯定性证据 | **`UNKNOWN`** |
| 远端已调用，但平台写回数据库失败（含写回 RUNNING/SUBMITTING 时 DB 异常） | 远端可能已在跑 | **`UNKNOWN`**，绝不写 `FAILED` |

`404` 只有响应体是 `JobNotFoundException: Could not find Flink job (<id>)` 才算"这个 id 不存在"；
其它 404 视为集群不可达。**注意"一次不存在"也不是"没提交过"的证明**：YARN 列表、RM 状态、Flink
持久化都可能滞后，所以对账结果里"没查到"只写进 `last_error` 作为证据，状态仍然是 `UNKNOWN`。

会自动变成可重试（`FAILED`/`CANCELED`）的只有三类，都必须有肯定性证据：

1. 远端调用**之前**就失败（SQL 校验、Jar 缺失、参数渲染等）；
2. 远端有明确契约冲突（返回的 jobId 与固定 id 不一致，平台已取消该 Job；或写回时发现本次attempt 已被停止并已清理）；
3. 已确认标识的任务被轮询到远端终态（YARN `FAILED/KILLED/FINISHED`、Flink `FAILED/CANCELED/FINISHED`）。

## 3. 新状态 `UNKNOWN`

- 语义：这次提交在远端**可能**已经启动，平台拒绝猜测。
- 行为：`start()` 的 claim 白名单不含它，因此**不会自动重试**（避免重复作业同时写同一张表）。
- 没有任何自动路径把 `UNKNOWN` 变成 `FAILED`/`CANCELED`：对账查不到不算证明，所以`UNKNOWN` 永远要人参与。
- 出口只有两个：远端自己给出终态（看门狗轮询已确认标识后转成 `RUNNING`/`FAILED`/`CANCELED` 等），
  或运维人工核实后收口（第 5 节）。
- 前端/控制器需要把 `UNKNOWN` 当作"活动状态"：不可编辑、不可删除、不可再次启动，只能停止或核实。
  `TaskMutation.INACTIVE` 已天然把 `UNKNOWN` 排除在可编辑集合外。

## 4. 看门狗（无 ID 超时）

`syncRunningStatuses()` 每 `flink.status-sync-interval-ms`（默认 10s）跑一次，两段：

1. **已确认标识**的任务照旧轮询远端，写状态。
2. **没有确认标识**的 `SUBMITTING`/`STOPPING`/`UNKNOWN` 且
   `coalesce(submit_reconciled_at,submitted_at,created_at)` 超过 `SUBMIT_TIMEOUT_MINUTES`（10 分钟）：
   按 `flink_job_reference` / `yarn_application_name` 对账一次，然后
   - 找到 → 写回标识（`STOPPING` 的顺带取消），状态继续走正常轮询；
   - 没找到 / 查不动 → `UNKNOWN`，备注"本次对账未找到…（单次未查到不构成未提交的证明）"。
     看门狗**不会**把它转成可重试状态。

每次对账都会刷新 `submit_reconciled_at`，所以对账节奏也是 10 分钟一次，不会每 10 秒打一次 YARN CLI。

## 5. 人工核实（可审计）

运维在 Flink Web UI / `yarn application -list` / YARN RM 页面核实后，二选一：

```bash
# 立刻再对账一次（不需要管理台按钮）
curl -X POST http://<backend>/api/sync-tasks/<id>/reconcile

# 记录核实结论：FAILED=确认远端没有产生任务；CANCELED=确认远端任务已清理
curl -X POST http://<backend>/api/sync-tasks/<id>/resolve \
  -H 'Content-Type: application/json' \
  -d '{"resolution":"FAILED","note":"已在 YARN RM 页面确认无该 application，容器未启动"}'
```

- `reconcile` 只对"没有确认标识"的 `SUBMITTING`/`STOPPING`/`UNKNOWN` 生效。
- `resolve` 只接受 `UNKNOWN` 行、只接受 `FAILED`/`CANCELED`、必须带说明；远端仍能查到该 attempt 的任务时拒绝，
  防止把还在跑的作业标成已结束。
- 结论写在 `last_error`：`人工核实(FAILED @ <时间>)：<说明>`，和 `submit_attempt_id`、`submit_unknown_at`、
  `submit_reconciled_at` 一起构成审计链。

控制器尚未接入时，等价 SQL（人工操作，需自行确认远端）：

```sql
select id,status,submit_attempt_id,flink_job_reference,yarn_application_name,
       submitted_at,submit_unknown_at,submit_reconciled_at,last_error
  from sync_task where status='UNKNOWN';

update sync_task
   set status='FAILED',
       last_error=concat('人工核实(FAILED @ ', CURRENT_TIMESTAMP, ')：已确认无远程任务'),
       submitted_at=null
 where id=? and status='UNKNOWN' and coalesce(submit_attempt_id,'')=?;
```

## 6. 迁移与兼容

- `V5__submission_attempt_reconciliation.sql`：新增 `submit_attempt_id`、`flink_job_reference`、
  `yarn_application_name`、`submit_unknown_at`、`submit_reconciled_at` 与唯一索引；
  可重复执行，不改任何任务状态。
- 旧行（V5 之前提交、没有 attempt 标识）若卡在 `SUBMITTING`，看门狗不会把它们判成 `FAILED`，
  而是转成 `UNKNOWN` 等人工核实——平台无法事后补出当时的远端标识。
- 新列只增不改，旧代码/旧测试读不到的字段保持 NULL；`status()`/详情接口用 `select *` 自动带出。

## 7. 停止路径的竞态与 attempt CAS

`stop()` 对 attempt 做 CAS，不会把上一个 attempt 的停止请求作用到新 attempt 上：

1. 先读一行，记下 `submit_attempt_id`（A）；
2. claim：`update ... set status='STOPPING' where id=? and status not in <INACTIVE> and coalesce(submit_attempt_id,'')=?`（A）。
   期间若已被新 attempt 接管，claim 不生效 → 报"状态已变化"；
3. claim 成功后**重读**同一行：提交可能恰好在"第一次读"和 claim 之间把
   `flink_job_id`/`yarn_application_id` 写进去，用旧快照会漏掉这次远端取消；
   如果重读到的 `submit_attempt_id` 已经不是 A → 直接报错，不取消别人的作业；
4. 仍无标识时按 attempt 把手对账：找到就写回标识并取消（保持 `STOPPING`，等轮询确认）；
   **没找到也只是 `UNKNOWN`**，不会把任务报成已停止或可重试。

结论："没有 ID 就当已停止""一次查不到就当没提交"都已被移除。

## 8. 自检

```bash
mvn -o -pl backend test -Dtest=SyncTaskServiceTest   # attempt 防重、单次 absent 不判可重试、写回失败留 UNKNOWN、看门狗、停止 CAS
mvn -o -pl backend test                              # 全量后端测试
```
