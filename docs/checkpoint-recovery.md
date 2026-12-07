# 自动启动与 Checkpoint 记录

普通启动仅以 `sync_task.recovery_path` 是否非空决定是否恢复：非空时使用该具体路径，`recovery_source=savepoint` 保留 Savepoint 类型，其余情况（包括旧行 source 缺失）按 Checkpoint 校验与恢复；显式 Savepoint 基线在新 Checkpoint 成功采集前保留。路径为 null、空字符串或纯空白时正常不带状态启动，不论是否记录上次 JobID，可能按 SQL 配置重新快照或重放。非空路径校验或实际恢复失败均报错，不会静默退回冷启动。普通启动不扫描状态目录、不读取最终归档、不要求终态 checkpoint 证据；活动任务与 UNKNOWN 的防重复提交规则不变。

平台按 `flink.status-sync-interval-ms`（默认 10 秒）轮询，Session 读取活 JobManager，YARN Application 读取已有 Tracking-URL/配置代理对应的内部 JobManager，不使用 Session REST 地址或 History Server。无需 history-url 或作业归档配置。

只记录远端确认 COMPLETED、非 savepoint、未 discarded、具有有效外部路径且路径属于本任务本次 Job 的 checkpoint。保存时使用 attempt、recovery_job_id 和 recovery_revision CAS；同一 Job 内只接受更大的 checkpoint 编号。编号来自已验证的 REST 报告，不扫描目录选择状态。YARN 内部 Job ID 若与提交时记录不一致，保守保留原基线并记录轮询告警。

普通停止前尽力采集一次，但不是触发 Checkpoint 或 Savepoint。轮询存在滞后，JobManager 提前消失、网络故障或 checkpoint 在两次轮询间完成都可能导致最新状态未记录；轮询失败不会清空旧路径或阻止生命周期同步。失败日志包含 task ID 和异常类别，避免泄露路径凭据。

数据库路径只是最后观察结果，不保证对象仍存在。需在 Flink 设置外部 checkpoint 保留策略，并让对象存储生命周期保留所需 checkpoint 及其共享状态文件；不要独立删除共享文件。已记录 checkpoint 后续可能被 Flink 保留策略清理。平台不读取对象存储验证可恢复性，最终由 Flink 实际恢复检查路径、权限、完整性及状态兼容性。

## 本次忽略 Checkpoint

显式 `cold-start` 只对本次提交生效，不是永久配置。claim SUBMITTING 时保存 `cold_start_pending=true` 并保留原 recovery_source/path；明确未提交的失败或 UNKNOWN 都不清除旧路径。Session 收到与本次固定 JobID 匹配的提交成功响应后清除；响应丢失而通过立即/延后对账找到 Job 时，需后续确认同 Job RUNNING/FINISHED。YARN 仅返回 Application ID、应用 RUNNING 或找到应用名都不足以清除，必须观察到匹配本次 recovery_job_id 的内部 Job RUNNING/FINISHED，或采集到本次已完成 Checkpoint。

清除通过 attempt、JobID、revision、pending 和活动状态 CAS。新 Checkpoint 写入同时结束 pending；过时的清除样本不能删除新路径。后端重启不丢 pending 意图。未观察到成功就已终止的尝试保守保留旧路径，下一次普通启动仍恢复它，用户可以再次明确选择本次忽略。显式 checkpoint/savepoint 的原有行为不变。

前端启动对话框提供重试恢复与本次忽略选项，展示原始错误；忽略需确认重放风险：initial 会重新全量快照，平台不清空目标表。UNKNOWN/活动任务不能绕过防重规则。

升级需先执行 `backend/src/main/resources/db/migration/V9__pending_cold_start.sql`（已有库需先具备 V8 recovery 字段）；新库 schema 已包含该列。V9 幂等增加 `cold_start_pending BOOLEAN NOT NULL DEFAULT FALSE`，不会让既有行触发清除。没有恢复点的旧任务也会无状态启动，操作前务必确认目标表重放风险。后端重启本身不自动提交作业。
