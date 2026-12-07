# cdc-platform 发布包（v1）—— 在服务器上启动后端

**配置全部走 YAML 文件，不使用 backend.env / 环境变量。** 服务包内自带默认 `application.yml`，
生产值写在独立的 `/etc/cdc-platform/application.yml`，用 `--spring.config.additional-location` 加载，
优先级高于包内默认值。

包内容：

```
cdc-platform-backend-0.1.0.jar      后端（Spring Boot，默认端口 8080）
cdc-platform-flink-job-0.1.0.jar    提交给 Flink 的作业 JAR（配置里的 flink.job-jar 指向它）
cdc-platform-frontend.tar.gz        前端静态文件（解包后顶层是 index.html 和 assets/）
config/application.yml              配置文件模板（复制到 /etc/cdc-platform/application.yml 再改）
sql/schema.sql                      仅全新管理库使用
sql/V2__multi_iceberg_connections.sql
sql/V3__yarn_application_mode.sql   已有旧库按版本补跑
install-flink-libs.sh               Flink 1.20.5 节点/lib 依赖安装
start-backend.sh / stop-backend.sh  非 systemd 场景的启停（后台 + PID + 日志 + 健康等待）
cdc-platform.service                systemd 单元模板（无 EnvironmentFile）
serve-dist.mjs                      无 Nginx 时的前端服务器（静态 dist + /api 反代，Node 零依赖）
nginx-cdc-platform.conf             Nginx 站点示例
production-deployment.md            完整生产部署手册（含验收项）
```

## 1. 解包到发布目录

```bash
set -eu
REL=v1
sudo install -d -m 0755 /opt/cdc/releases
sudo tar -xzf /var/tmp/cdc-$REL.tar.gz -C /opt/cdc/releases
ls -lh /opt/cdc/releases/$REL/
```

## 2. 写配置文件（唯一必须改的东西）

```bash
sudo install -d -m 0750 /etc/cdc-platform
sudo cp /opt/cdc/releases/v1/config/application.yml /etc/cdc-platform/application.yml
sudo chown root:root /etc/cdc-platform/application.yml
sudo chmod 0600 /etc/cdc-platform/application.yml     # 含数据库口令
sudoedit /etc/cdc-platform/application.yml
```

必改项：

| 键 | 说明 |
|---|---|
| `spring.datasource.url/username/password` | 管理库连接（如 `jdbc:mysql://db.internal:3306/cdc_platform?...`） |
| `flink.job-jar` | 绝对路径，指向 `/opt/cdc/releases/v1/cdc-platform-flink-job-0.1.0.jar` |
| `flink.deployment-mode` | 单机/测试用 `session`（同时配 `flink.rest-url`）；生产 `yarn-application`（配 `flink.yarn-*`） |
| `flink.checkpoint-dir` / `flink.savepoint-dir` | 默认 `file:///var/lib/cdc-platform/...`；生产改对象存储前缀 |
| `server.port` | 默认 8080，与 Nginx 反代一致 |

Iceberg/Kodo 的 endpoint、AK/SK **不写进这个文件**：连接信息在管理台「Iceberg 连接」里维护（落 `iceberg_config` 表），
任务提交时后端按 `iceberg_config_id` 取值。数据库口令只出现在这份 0600 的 YAML 里，不要写进任务 SQL。

## 3. 启动后端（二选一）

### A. systemd（生产推荐，无 EnvironmentFile）

```bash
sudo cp /opt/cdc/releases/v1/cdc-platform.service /etc/systemd/system/cdc-platform.service
sudo systemctl daemon-reload
sudo systemctl enable --now cdc-platform
sudo systemctl status cdc-platform --no-pager
sudo journalctl -u cdc-platform -n 80 --no-pager
```

单元里的关键参数（换发布目录/端口时改这里）：

```
ExecStart=/bin/bash -ec 'command -v hadoop >/dev/null && export HADOOP_CLASSPATH="$(hadoop classpath)"; \
  exec /opt/jdk-11/bin/java -jar /opt/cdc/releases/v1/cdc-platform-backend-0.1.0.jar \
  --spring.config.additional-location=file:/etc/cdc-platform/application.yml'
```

`HADOOP_CLASSPATH` 只在 `yarn-application` 模式提交作业时需要，是 Flink CLI 的运行时接线，不是应用配置项；
纯 session 模式可去掉这半句。

### B. 脚本（临时机 / 无 systemd 权限）

```bash
cd /opt/cdc/releases/v1 && chmod +x start-backend.sh stop-backend.sh
CONFIG=/etc/cdc-platform/application.yml ./start-backend.sh   # 后台启动并等待健康检查
tail -n 50 logs/backend.log
CONFIG=/etc/cdc-platform/application.yml ./stop-backend.sh    # 停止
# 前台调试：FOREGROUND=1 CONFIG=/etc/cdc-platform/application.yml ./start-backend.sh
# 换端口先改配置里的 server.port，健康检查跟随 PORT=：PORT=18080 CONFIG=... ./start-backend.sh
```

脚本只接受三个选项：`CONFIG`（配置文件路径）、`PORT`（健康检查端口，需与 `server.port` 一致）、`FOREGROUND=1`。

## 4. 验收（不要只看启动日志）

```bash
curl -fsS http://127.0.0.1:8080/api/health     # {"status":"UP"}
curl -fsS http://127.0.0.1:8080/api/sync-tasks # JSON 数组，首次可为 []
# 仅 session 模式：验证配置里的 flink.rest-url 能连上集群
curl -fsS http://127.0.0.1:8080/api/flink/overview
```

若 YAML 写错或必填项缺失，启动会在日志里直接报 `Could not resolve placeholder` / 数据源连接失败，不会静默降级。

## 5. 前端（二选一）

### A. 无 Nginx：用包内 serve-dist.mjs（Node 零依赖）

前端代码用相对路径 `fetch('/api/...')`，所以**光起静态服务器会 404**，必须带 /api 反代。这个脚本同时做静态托管和反代：

```bash
sudo install -d -m 0755 /opt/cdc/frontend
sudo tar -xzf /opt/cdc/releases/v1/cdc-platform-frontend.tar.gz -C /opt/cdc/frontend
ls /opt/cdc/frontend/index.html

cd /opt/cdc/releases/v1
node serve-dist.mjs /opt/cdc/frontend http://127.0.0.1:8080 8088 &
# 前端已启动: http://0.0.0.0:8088  (静态根 /opt/cdc/frontend)
# /api 代理到: http://127.0.0.1:8080

curl -fsS http://127.0.0.1:8088/            # HTML
curl -fsS http://127.0.0.1:8088/api/health  # {"status":"UP"}
```

从自己电脑访问需要放行 8088（或先 `ssh -L 8088:127.0.0.1:8088 <user>@<host>` 本地转发），然后浏览器打开 `http://<host>:8088/`。
参数顺序：`[dist目录] [后端地址] [端口]`，也支持 `DIST=/ BACKEND= PORT=` 环境变量。
常驻建议用 systemd（无 Nginx 也要开机自启）：

```ini
[Unit]
Description=CDC Platform frontend static server
After=network-online.target
[Service]
User=cdc
ExecStart=/usr/bin/node /opt/cdc/releases/v1/serve-dist.mjs /opt/cdc/frontend http://127.0.0.1:8080 8088
Restart=on-failure
[Install]
WantedBy=multi-user.target
```

### B. 有 Nginx：静态文件 + 同源反代

```bash
sudo install -d -m 0755 /var/www/cdc/v1
sudo tar -xzf /opt/cdc/releases/v1/cdc-platform-frontend.tar.gz -C /var/www/cdc/v1
test -r /var/www/cdc/v1/index.html
sudo ln -sfnT /var/www/cdc/v1 /var/www/cdc/current
sudo cp /opt/cdc/releases/v1/nginx-cdc-platform.conf /etc/nginx/conf.d/cdc-platform.conf
sudo nginx -t && sudo systemctl reload nginx
curl -fsS -H 'Host: cdc.internal' http://127.0.0.1/api/health
```

## 6. 首次使用前

- 全新管理库：`mysql -h <db> -u <dba> -p < sql/schema.sql`；**已有库不要重导 schema.sql**，只补跑缺的 V2/V3。
- Flink 1.20.5 节点：`FLINK_HOME=... JAVA_HOME=... bash install-flink-libs.sh`，S3 插件按手册第 2 节复制到 `plugins/s3-fs-hadoop`。
- 升级换发布目录（v2、v3…）时，只改 `cdc-platform.service` 里的 JAR 路径和 YAML 里的 `flink.job-jar`，配置文件可继续复用。
