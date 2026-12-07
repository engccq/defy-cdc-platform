# Defy CDC Platform

使用 Flink SQL 定义数据处理任务，通过管理台维护数据源、任务和 Iceberg 存储配置。Java 命名空间 `io.defy.cdc`，Maven groupId `io.defy`。

## 构建与部署

生产首次部署、已有库升级和放行检查请看 [生产内网试运行部署手册](docs/production-deployment.md)。

使用 JDK 11、Maven 3.8+ 和 Node.js 22.12+：

```sh
mvn clean verify
(cd frontend && npm ci && npm run build)
```

仅对**全新管理库**导入 `backend/src/main/resources/schema.sql`。管理库和 Hive Metastore 使用不同的数据库，不要通过删除数据卷升级。为后端设置 `SPRING_DATASOURCE_URL`、`SPRING_DATASOURCE_USERNAME`、`SPRING_DATASOURCE_PASSWORD`、`FLINK_REST_URL` 和 `FLINK_JOB_JAR`（部署版本的绝对路径）。Spring Boot 不自动加载项目根目录 `.env`，应由服务管理器注入配置。

1. 在所有 Flink 1.20.5 节点指定 `FLINK_HOME` 并执行 `scripts/install-flink-libs.sh`。升级前检查是否残留同一 connector 的其他版本。为运行中的作业安排 savepoint 和维护窗口，再用 JDK 11 启动新 JVM 加载依赖。
2. 启动后端：`java -jar backend/target/cdc-platform-backend-0.1.0.jar`。健康端点 `/api/health`；通过 `/api/flink/overview` 确认后端能连接集群。现有任务 SQL 和数据源 ID 不随包名迁移改变。
3. 将 `frontend/dist/` 部署到静态文件服务器，同源反代 `/api` 至后端。`npm run dev` 只用于开发。Hive 的单机 Compose 配置在 `deploy/`。

## MongoDB CDC

- 选择 MongoDB 数据源，配置一个可达的种子节点、数据库名与连接凭据；认证库为 `admin`。副本集各成员通告的地址须在 Flink 节点可达；分片集群通过 `mongos` 访问。**Standalone 不支持 Change Streams**。单节点种子表单目前不是 SRV、多种子或任意 TLS 参数的配置界面。
- 测试连接、浏览集合后，在任务中声明 `_id` 和需要投影的 BSON 字段，使用 `mongodb-cdc`，不要把集合采样结果当作固定 schema。为目标表配置能处理更新/删除的主键和 sink。授权必须覆盖快照读取及 Change Streams，且 oplog 的保留时长应覆盖停机/追赶时间。数据库登录成功不等于 CDC 权限已验证。
- SQL 使用 `${SOURCE_HOST}`、`${SOURCE_PORT}`、`${SOURCE_DATABASE}`、`${SOURCE_TABLE}`、`${SOURCE_USER}`、`${SOURCE_PASSWORD}` 等占位符；管理台 Iceberg 配置由后端在提交时取值。切勿将真实凭据直接写入任务 SQL。
- 验收时检查初始记录和一条真实变更、Flink checkpoint，以及目标端查询结果；仅看 `RUNNING` 不足以判定同步正确。
- 本地验证样例投影：`bash tests/smoke-mongodb.sh` 用一次性 MongoDB 副本集和 Flink 1.20 SQL 客户端跑通 `mongodb-cdc` 的 ObjectId、Date、数组字段，逐行校验快照、插入、更新和删除的实际值（约 45 秒，默认 900 秒超时）；`SMOKE_KEEP=1` 保留 `job.sql` 与 taskmanager 日志，退出时自动删除自己创建的容器、网络和临时目录。

[运行架构与上线门槛](docs/architecture.md) · [Flink CDC 3.7 MongoDB SQL Connector 文档](https://nightlies.apache.org/flink/flink-cdc-docs-release-3.7/docs/connectors/flink-sources/mongodb-cdc/)
