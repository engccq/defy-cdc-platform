# CDC Platform 生产部署手册（YARN Application）

本文只覆盖生产环境，按服务逐个部署。生产模式为：

```text
前端 Nginx → CDC Platform 后端 → YARN → 独立 Flink Application
                                      ↓
                              Hive Metastore / Kodo S3
```

## 0. 生产机器和目录

假设后端部署在 `gateway` 机器，以下目录可按实际情况调整：

```text
/opt/jdk-11                         JDK 11
/opt/flink-1.20.5                   Flink 1.20.5
/opt/cdc-platform/releases/v2/      本次发布包
/opt/cdc-platform/frontend/         前端静态文件
/etc/hadoop/conf/                   Hadoop/YARN 配置
```

生产环境已有 Flink 1.13 和 JDK 8 时，**不要删除或覆盖**。本项目使用 Flink 1.20.5、Flink CDC 3.7.0、Iceberg 1.7.2，需要额外安装 JDK 11 和 Flink 1.20.5。

---

## 1. 构建发布包（构建机）

构建机需要 JDK 11、Maven、Node.js。

```bash
mvn clean verify
cd frontend
npm ci
npm run build
cd ..
```

准备目录并复制文件：

```bash
# 使用全新暂存目录和 v2 目录，避免把旧 JAR/前端包混入发布物。
STAGE=$(mktemp -d)
mkdir -p "$STAGE/v2/sql" "$STAGE/v2/config"
cp backend/target/cdc-platform-backend-0.1.0.jar "$STAGE/v2/"
cp flink-job/target/cdc-platform-flink-job-0.1.0.jar "$STAGE/v2/"
cp backend/src/main/resources/schema.sql "$STAGE/v2/sql/"
cp backend/src/main/resources/db/migration/V[2-9]__*.sql "$STAGE/v2/sql/"
cp backend/src/main/resources/db/migration/V1[0-2]__*.sql "$STAGE/v2/sql/"
sed 's@/opt/cdc/releases/v1/@/opt/cdc-platform/releases/v2/@g' release/v1/config/application.yml > "$STAGE/v2/config/application.yml"
sed 's@/opt/cdc/releases/v1/@/opt/cdc-platform/releases/v2/@g' release/v1/cdc-platform.service > "$STAGE/v2/cdc-platform.service"
sed 's@/opt/cdc/releases/v1/@/opt/cdc-platform/releases/v2/@g' release/v1/README-START.md | sed 's/REL=v1/REL=v2/' > "$STAGE/v2/README-START.md"
cp release/v1/{submission-reconciliation.md,install-flink-libs.sh,start-backend.sh,stop-backend.sh,serve-dist.mjs,nginx-cdc-platform.conf} "$STAGE/v2/"
tar -czf "$STAGE/v2/frontend.tar.gz" -C frontend/dist .
cp docs/production-deployment.md "$STAGE/v2/production-deployment.md"
# 归档名和目录独立于旧发布包，校验内容后再上传。
tar -czf release/cdc-platform-v2.tar.gz -C "$STAGE" v2
rm -rf "$STAGE"
tar -tzf release/cdc-platform-v2.tar.gz
```

上传到生产网关机：

```bash
scp release/cdc-platform-v2.tar.gz cdc@gateway:/tmp/
```

在网关机解压：

```bash
sudo mkdir -p /opt/cdc-platform/releases
sudo tar -xzf /tmp/cdc-platform-v2.tar.gz -C /opt/cdc-platform/releases
```

---

## 2. 部署 MySQL 管理库

管理库只保存数据源、Iceberg 连接和任务配置，不是 Hive Metastore 数据库。

### 2.1 新建管理库

在能连接管理 MySQL 的机器执行：

```bash
mysql -h <MYSQL_HOST> -u <DBA_USER> -p \
  < /opt/cdc-platform/releases/v2/sql/schema.sql
```

### 2.2 已有管理库升级

已有库不要重新执行 `schema.sql`。先停止管理库配置写入并备份。V7 删除旧迁移标记表，不修改任务绑定；执行后不要再运行旧发布包里的 V2。

```bash
mysqldump -h <MYSQL_HOST> -u <DBA_USER> -p \
  cdc_platform > cdc_platform-backup.sql
```

执行迁移：

```bash
mysql -h <MYSQL_HOST> -u <DBA_USER> -p cdc_platform \
  < /opt/cdc-platform/releases/v2/sql/V2__multi_iceberg_connections.sql

mysql -h <MYSQL_HOST> -u <DBA_USER> -p cdc_platform \
  < /opt/cdc-platform/releases/v2/sql/V3__yarn_application_mode.sql

mysql -h <MYSQL_HOST> -u <DBA_USER> -p cdc_platform \
  < /opt/cdc-platform/releases/v2/sql/V4__submission_watchdog.sql

# V5 持久化提交凭证；V6 持久化 PostgreSQL 源 schema。必须在启动新后端前完成。
for migration in /opt/cdc-platform/releases/v2/sql/V[56789]__*.sql \
                 /opt/cdc-platform/releases/v2/sql/V1[012]__*.sql; do
  [ -f "$migration" ] || { echo "Missing migration: $migration" >&2; exit 1; }
  mysql -h <MYSQL_HOST> -u <DBA_USER> -p cdc_platform < "$migration" || exit 1
done
```

检查字段：

```bash
mysql -h <MYSQL_HOST> -u <DBA_USER> -p cdc_platform -e \
  "SHOW COLUMNS FROM sync_task;"
```

应包含：

```text
iceberg_config_id
deployment_mode
yarn_application_id
```

---

## 3. 部署 Hadoop/YARN 客户端配置

YARN 配置不是本项目生成的，需要 Hadoop 管理员提供。网关机上应存在：

```text
/etc/hadoop/conf/core-site.xml
/etc/hadoop/conf/hdfs-site.xml
/etc/hadoop/conf/yarn-site.xml
/etc/hadoop/conf/mapred-site.xml
```

确认文件存在：

```bash
ls -l /etc/hadoop/conf/core-site.xml
ls -l /etc/hadoop/conf/yarn-site.xml
```

如果实际目录不是 `/etc/hadoop/conf`，使用实际目录替换下面的 `HADOOP_CONF_DIR`。

以运行后端的用户测试：

```bash
sudo -u cdc -H bash
export HADOOP_CONF_DIR=/etc/hadoop/conf
export YARN_CONF_DIR=/etc/hadoop/conf

yarn application -list
hadoop classpath
hdfs dfs -ls /user/cdc
exit
```

以上命令能正常返回，说明网关机可以连接 YARN。Kerberos 环境还需要先按集群规范执行 `kinit`。

---

## 4. 部署 JDK 11

不要修改系统默认 JDK 8。安装 JDK 11 到独立目录：

```bash
sudo mkdir -p /opt/jdk-11
sudo tar -xzf /tmp/jdk-11-linux.tar.gz \
  -C /opt/jdk-11 --strip-components=1
```

验证：

```bash
/opt/jdk-11/bin/java -version
```

应显示 Java 11。

YARN 的 ApplicationMaster 和 TaskManager 也必须能够使用 JDK 11。请 Hadoop 管理员确认所有可调度节点或统一容器镜像都提供相同路径的 JDK 11。

---

## 5. 部署 Flink 1.20.5

下载并解压 Flink 1.20.5：

```bash
sudo tar -xzf /tmp/flink-1.20.5-bin-scala_2.12.tgz -C /opt
```

验证：

```bash
/opt/flink-1.20.5/bin/flink --version
```

安装项目需要的 Connector 和 Iceberg 依赖：

```bash
export JAVA_HOME=/opt/jdk-11
export FLINK_HOME=/opt/flink-1.20.5
bash /opt/cdc-platform/releases/v2/install-flink-libs.sh
```

如果发布包没有该脚本，从项目的 `scripts/install-flink-libs.sh` 一并复制过去，或者由构建机下载同版本 JAR 后上传。

安装 S3 文件系统插件：

```bash
sudo mkdir -p /opt/flink-1.20.5/plugins/s3-fs-hadoop
sudo cp /opt/flink-1.20.5/opt/flink-s3-fs-hadoop-1.20.5.jar \
  /opt/flink-1.20.5/plugins/s3-fs-hadoop/
```

生产不执行：

```bash
/opt/flink-1.20.5/bin/start-cluster.sh
```

因为生产使用 YARN Application，每个任务会由平台单独提交一个 Flink Application。

---

## 6. 部署 Checkpoint 和 Savepoint 配置

需要周期性 Checkpoint 的任务，请在高级配置中填写触发间隔；留空或填 `0` 表示关闭，不会产生新的周期性 Checkpoint。持续写入 Iceberg 的流任务通常依赖已完成的 Checkpoint 提交数据，请配置有效间隔，并在 Flink UI 验证。关闭周期性 Checkpoint 不等于忽略已保存的恢复点。

Checkpoint 路径由后端统一配置，不在前端填写。

Kodo/S3 路径示例：

```text
s3a://<BUCKET>/flink/checkpoints/<任务ID>
s3a://<BUCKET>/flink/savepoints
```

Iceberg Warehouse 使用另一个目录，例如：

```text
s3a://<BUCKET>/iceberg/warehouse
```

不要让 Checkpoint、Savepoint 和 Iceberg Warehouse 使用同一目录。

Flink 容器必须具备访问 Kodo/S3 的权限，并能读写上述目录。Endpoint、Path Style 和凭据由 Hadoop/Flink 集群管理员按实际 Kodo 配置提供。先确认 S3 插件和凭据，再启动后端。

---

## 7. 部署后端服务

### 7.1 application.yml 与 backend.env 的关系

后端 JAR 内已经包含项目的 `application.yml`，不需要把源码里的 `backend/src/main/resources/application.yml` 单独复制到服务器。Spring Boot 启动时会先加载 JAR 内的默认配置；`backend.env` 中的环境变量会替换配置文件里的 `${...}` 占位符。例如：

```yaml
flink:
  deployment-mode: ${FLINK_DEPLOYMENT_MODE:session}
```

当服务环境中设置 `FLINK_DEPLOYMENT_MODE=yarn-application` 时使用 YARN；没有设置时使用冒号后的默认值 `session`。生产建议把环境差异放在 `backend.env`，不要修改 JAR 内文件；这样同一个发布包可以用于测试和生产。

`/etc/cdc-platform/backend.env` 只是当前后端服务的 systemd `EnvironmentFile`：

- 只对 `cdc-platform.service` 进程生效；
- 也会被该进程启动的 Flink/YARN 子进程继承；
- 不会写入 `/etc/environment`、用户 shell 配置或 Hadoop 全局配置；
- 不会覆盖或修改机器上其他服务的环境变量；
- 同名变量只在这个服务进程内覆盖该服务原本继承到的值。

因此可以放心使用。若服务器已有同名全局变量，优先级只影响 CDC Platform 这个 systemd 服务，不影响其他服务。修改后需要执行 `systemctl restart cdc-platform` 才会生效。

创建配置文件：

```bash
sudo mkdir -p /etc/cdc-platform
sudo vi /etc/cdc-platform/backend.env
sudo chmod 600 /etc/cdc-platform/backend.env
```

写入以下内容，替换尖括号中的值：

```ini
JAVA_HOME=/opt/jdk-11
HADOOP_CONF_DIR=/etc/hadoop/conf
YARN_CONF_DIR=/etc/hadoop/conf
PATH=/opt/jdk-11/bin:/opt/flink-1.20.5/bin:/opt/hadoop/bin:/usr/bin:/bin

SPRING_DATASOURCE_URL=jdbc:mysql://<MYSQL_HOST>:3306/cdc_platform?serverTimezone=Asia/Shanghai
SPRING_DATASOURCE_USERNAME=<MYSQL_USER>
SPRING_DATASOURCE_PASSWORD=<MYSQL_PASSWORD>
# 上面变量只注入 cdc-platform.service，不会修改机器全局配置

FLINK_DEPLOYMENT_MODE=yarn-application
FLINK_YARN_FLINK_HOME=/opt/flink-1.20.5
FLINK_YARN_CONF_DIR=/opt/flink-1.20.5/conf
FLINK_YARN_QUEUE=<YARN_QUEUE>
FLINK_YARN_JOBMANAGER_MEMORY=1024m
FLINK_YARN_TASKMANAGER_MEMORY=2048m
FLINK_YARN_SLOTS=1

FLINK_JOB_JAR=/opt/cdc-platform/releases/v2/cdc-platform-flink-job-0.1.0.jar
FLINK_CHECKPOINT_DIR=s3a://<BUCKET>/flink/checkpoints
FLINK_SAVEPOINT_DIR=s3a://<BUCKET>/flink/savepoints

# 可选：YARN Application 模式下读取内部 Flink Job 状态的 JobManager REST 地址。
# 留空时使用 `yarn application -status` 报告中的 Tracking-URL（集群代理地址）。
# FLINK_YARN_REST_URL=http://<RM_HOST>:8088/proxy/{applicationId}
# FLINK_YARN_REST_ALLOWED_HOSTS=.internal,<RM_HOST>

# 说明：HIVE_METASTORE_URI、ICEBERG_WAREHOUSE 等 Iceberg 参数不建议放在这里。
# 当前任务使用管理台中绑定的 Iceberg 连接（保存到 iceberg_config 表）。
# 如果仍使用旧的单连接接口，可额外配置：
# HIVE_METASTORE_URI=thrift://<HIVE_METASTORE_HOST>:9083
# ICEBERG_WAREHOUSE=s3a://<BUCKET>/iceberg/warehouse
```

配置 systemd：

```bash
sudo vi /etc/systemd/system/cdc-platform.service
```

内容：

```ini
[Unit]
Description=CDC Platform Backend
After=network.target

[Service]
User=cdc
WorkingDirectory=/opt/cdc-platform
EnvironmentFile=/etc/cdc-platform/backend.env
ExecStart=/opt/jdk-11/bin/java -jar /opt/cdc-platform/releases/v2/cdc-platform-backend-0.1.0.jar
Restart=on-failure
RestartSec=5

[Install]
WantedBy=multi-user.target
```

启动：

```bash
sudo systemctl daemon-reload
sudo systemctl enable cdc-platform
sudo systemctl start cdc-platform
sudo systemctl status cdc-platform --no-pager
# 查看该服务实际拿到的环境，不会显示其他服务的环境
sudo systemctl show cdc-platform --property=Environment
```

查看日志：

```bash
sudo journalctl -u cdc-platform -f
```

验证：

```bash
curl http://127.0.0.1:8080/api/health
curl http://127.0.0.1:8080/api/sync-tasks
```

健康接口应返回：

```json
{"status":"UP"}
```

YARN Application 模式下，不需要配置或访问 Session 的 `/api/flink/overview`。

---

## 8. 部署前端

前端只需要 Nginx，不需要 Node.js。

```bash
sudo mkdir -p /opt/cdc-platform/frontend
sudo tar -xzf /opt/cdc-platform/releases/v2/frontend.tar.gz \
  -C /opt/cdc-platform/frontend
```

配置 Nginx：

```bash
sudo vi /etc/nginx/conf.d/cdc-platform.conf
```

内容：

```nginx
server {
    listen 80;
    server_name <CDC_DOMAIN>;

    root /opt/cdc-platform/frontend;
    index index.html;

    location / {
        try_files $uri $uri/ /index.html;
    }

    location /api/ {
        proxy_pass http://127.0.0.1:8080;
        proxy_set_header Host $host;
        proxy_set_header X-Real-IP $remote_addr;
        proxy_set_header X-Forwarded-For $proxy_add_x_forwarded_for;
        proxy_read_timeout 180s;
    }
}
```

检查并重载：

```bash
sudo nginx -t
sudo systemctl reload nginx
```

浏览器访问：

```text
http://<CDC_DOMAIN>/
```

验证反向代理：

```bash
curl http://<CDC_DOMAIN>/api/health
```

应返回后端的 `{"status":"UP"}`，而不是前端 HTML。

---

## 9. 创建并验证第一个任务

1. 打开前端，创建数据源。
2. 点击「测试连接」，确认成功后保存。
3. 创建 Iceberg 连接，填写以下信息：
   - **Hive Metastore URI**：`thrift://<HIVE_METASTORE_HOST>:9083`，例如 `thrift://hive-metastore.internal:9083`；
   - **Warehouse**：`s3a://<BUCKET>/iceberg/warehouse`；
   - **Kodo Endpoint**：实际区域的 S3 Endpoint；
   - **Region、Access Key、Secret Key、Path Style、SSL**：按对象存储配置填写；
   - **默认目标库**：例如 `ods`。

   这些值通过「Iceberg 连接」页面保存到管理库的 `iceberg_config` 表，任务启动时由后端读取并注入 Flink。**生产任务绑定的 Iceberg 连接不依赖 `HIVE_METASTORE_URI` 环境变量**；该变量只是 `application.yml` 中的旧版默认配置/兼容项。
4. 新建同步任务，选择一张测试源表和测试目标表。
5. 保存并启动任务。
6. 在 YARN 查询 Application：

   ```bash
   yarn application -list
   yarn application -status <APPLICATION_ID>
   ```

7. 在 YARN Application 的 Tracking URL 中打开 Flink UI。
8. 确认任务状态由 `SUBMITTING` 变为 `RUNNING`。
9. 在 Flink UI 的 Checkpoints 页面确认至少两次 `Completed`。
10. 确认对象存储中存在：

    ```text
    s3a://<BUCKET>/flink/checkpoints/<任务ID>/
    ```

11. 在源表执行新增、更新、删除，查询目标 Iceberg 表确认结果。
12. 测试停止和重新启动；生产关键任务不要把普通停止当作 Savepoint 恢复。

---

## 10. 常用运维命令

查看后端状态：

```bash
systemctl status cdc-platform
journalctl -u cdc-platform -n 100 --no-pager
```

查看 YARN Application：

```bash
yarn application -list
 yarn application -status <APPLICATION_ID>
yarn logs -applicationId <APPLICATION_ID>
```

停止一个 YARN Application：

```bash
yarn application -kill <APPLICATION_ID>
```

重启后端不会自动重新提交任务。任务是否仍存在，以 YARN Application 和 Flink UI 为准。

---

## 11. 失败排查

| 问题 | 先检查 |
|---|---|
| 后端启动失败 | `journalctl -u cdc-platform`、MySQL 地址和账号、JAR 路径 |
| YARN 提交失败 | `JAVA_HOME`、`HADOOP_CONF_DIR`、`YARN_CONF_DIR`、`yarn application -list` |
| Application 一直 ACCEPTED | YARN 队列资源、队列名、TaskManager 内存和 Slot |
| 容器启动失败 | YARN 日志中的 JDK 路径、Flink 版本和依赖 JAR |
| Checkpoint 失败 | S3 插件、Endpoint、Path Style、容器凭据和桶权限 |
| 页面打不开 | Nginx 配置、`curl /api/health`、后端 systemd 状态 |
| 页面状态不更新 | 后端日志、YARN Application 状态、数据库中的 `yarn_application_id` |

## 11.1 任务状态的两层观测

任务详情里的状态来自两层证据，两层互不冒充：

- **YARN Application（容器层）**：由 `yarn application -status` 报告决定 `sync_task.status`。
  `NEW/NEW_SAVING/SUBMITTED/ACCEPTED` → `SUBMITTING`，`RUNNING` → `RUNNING`，`KILLING` → `STOPPING`，
  `KILLED` → `CANCELED`，`FAILED/REJECTED` → `FAILED`；`FINISHED` 按 `Final-State` 细分：`SUCCEEDED` → `FINISHED`，
  `FAILED` → `FAILED`，`KILLED` → `CANCELED`。取不到可信报告时保持上一次已确认的状态，不会凭空变成 `RUNNING`。
- **内部 Flink Job（Job 层）**：只用于诊断，写入详情的 `yarn_flink_job_id` / `yarn_flink_job_state`，
  **不写入 `sync_task.flink_job_id`**（该列是 session 模式的 Job，会被停止流程使用）。
  Flink 会在同一个 Application 内用新 Job ID 自动重启，因此内部 Job 状态不会覆盖任务生命周期状态；
  内部 Job 处于 `FAILED/CANCELED/FINISHED` 时写入 `last_error` 说明容器仍在运行。

Job 层通过 JobManager REST（`/jobs/overview`）读取，地址来源优先级：

1. `FLINK_YARN_REST_URL`（可信集群配置，支持 `{applicationId}` 占位）；
2. `yarn application -status` 报告中的 `Tracking-URL`（YARN 代理地址）；
3. 都没有时记为未知（`UNREACHABLE` / `UNKNOWN` / `NOT_FOUND`），**不会冒充 `RUNNING`**。

配置 `FLINK_YARN_REST_ALLOWED_HOSTS` 后，只接受这些主机（逗号分隔，`.suffix` 表示域名后缀）报告或配置的地址。

---

## 12. 上线前最低验收

- [ ] 后端健康接口返回 `UP`。
- [ ] 页面可以读取数据源、Iceberg 连接和任务列表。
- [ ] 测试任务可以创建 YARN Application。
- [ ] YARN Application 处于正确队列并进入 `RUNNING`。
- [ ] Flink UI 至少有两次成功 Checkpoint。
- [ ] Checkpoint 实际写入 `checkpoints/<任务ID>/`。
- [ ] 源表新增、更新、删除均能正确写入 Iceberg。
- [ ] 停止后 YARN Application 进入终态。
- [ ] 连续点击两次启动不会产生两个 Application。
- [ ] 已备份管理库，并保留本次发布包。

以上验收通过后，再接入正式业务表。