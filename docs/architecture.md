# SQL 任务执行与部署边界

React 管理台 → Spring Boot API（`io.defy.cdc`）→ Flink REST → 通用 SQL Job。MySQL 管理库保存任务定义、数据源和 Catalog 配置。用户 SQL 决定数据处理逻辑和目标端；添加新 Source 不应改变 Job 入口。

- 数据源测试从**后端节点**访问数据库；CDC 读取从 **Flink 节点**发起。这两条网络路径都必须放行。
- Flink 1.20.5 / JDK 11、SQL CDC connectors 3.7.0-1.20、Iceberg runtime 1.7.2。所有 JobManager / TaskManager 使用相同依赖。已有 JVM 不会因 `lib/` 新增 JAR 而自动加载它。
- 后端与通用 Job JAR 应配套发版。通过版本目录和 `FLINK_JOB_JAR` 指向不可变制品，不要覆盖运行中 JVM 正在使用的 JAR。Java 包改名不要求修改现有任务 SQL 或迁移业务表。
- 有状态升级必须预先验证 savepoint 恢复，涉及变更的 Job 应逐一安排停机和回滚。API 的普通“停止”是 cancel，不等于带 savepoint 停止。

## 上线门槛

当前 API 不能作为未经鉴权的公共服务。限定可信网络、用户及 SQL 作者，在反向代理和 Flink REST 前实施认证、授权与 TLS。平台账号、MongoDB 账号、CDC 复制账号和对象存储账号应独立授权，禁止使用共享管理员凭据。库字段 `password_ciphertext` 的命名并不表示已加密，SQL 提交参数的 Base64 也不是加密；上线前需要密钥托管、敏感信息脱敏和审计。配置可恢复的外部 checkpoint/savepoint 存储、元数据库备份，以及作业重启、延迟、checkpoint 失败与源库日志保留告警。Compose 是单机联调拓扑，不提供生产 HA。
