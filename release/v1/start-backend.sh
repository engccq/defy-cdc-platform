#!/usr/bin/env bash
# 启动 cdc-platform 后端。配置全部来自 YAML 文件，不读取 backend.env 之类的环境变量。
#   ./start-backend.sh                                  # 用 /etc/cdc-platform/application.yml
#   CONFIG=/opt/cdc/releases/v1/config/application.yml ./start-backend.sh
#   FOREGROUND=1 CONFIG=... ./start-backend.sh          # 前台运行（调试/容器）
set -euo pipefail
APP_DIR="$(cd "$(dirname "$0")" && pwd)"
CONFIG="${CONFIG:-/etc/cdc-platform/application.yml}"
JAR="${JAR:-$APP_DIR/cdc-platform-backend-0.1.0.jar}"
LOG="${LOG:-$APP_DIR/logs/backend.log}"
PID_FILE="${PID_FILE:-$APP_DIR/run/backend.pid}"
PORT="${PORT:-8080}"           # 必须与配置里的 server.port 一致，仅用于健康检查
JAVA_BIN="${JAVA_BIN:-java}"

[[ -r "$CONFIG" ]] || { echo "缺少配置文件：$CONFIG（从 config/application.yml 复制后改实际值）" >&2; exit 1; }
[[ -r "$JAR" ]]    || { echo "缺少后端 JAR：$JAR" >&2; exit 1; }
CONFIG_ABS="$(cd "$(dirname "$CONFIG")" && pwd)/$(basename "$CONFIG")"

# yarn-application 模式提交作业时 Flink CLI 需要 Hadoop 类路径；这是运行时接线，不是配置项
if grep -Eq '^[[:space:]]*deployment-mode:[[:space:]]*yarn-application' "$CONFIG_ABS" && command -v hadoop >/dev/null 2>&1; then
  export HADOOP_CLASSPATH="$(hadoop classpath)"
fi

if [[ "${FOREGROUND:-0}" == "1" ]]; then
  exec "$JAVA_BIN" -jar "$JAR" --spring.config.additional-location="file:$CONFIG_ABS"
fi

mkdir -p "$(dirname "$LOG")" "$(dirname "$PID_FILE")"
if [[ -f "$PID_FILE" ]] && kill -0 "$(cat "$PID_FILE")" 2>/dev/null; then
  echo "已在运行：pid=$(cat "$PID_FILE")，如需重启先执行 ./stop-backend.sh"; exit 0
fi
if curl -fsS --max-time 2 "http://127.0.0.1:$PORT/api/health" >/dev/null 2>&1; then
  echo "警告：127.0.0.1:$PORT 已有服务响应 /api/health，可能重复启动。" >&2
fi

nohup "$JAVA_BIN" -jar "$JAR" --spring.config.additional-location="file:$CONFIG_ABS" >>"$LOG" 2>&1 &
echo $! >"$PID_FILE"
echo "已启动：pid=$(cat "$PID_FILE") 配置=$CONFIG_ABS 日志=$LOG"

for _ in $(seq 1 60); do
  if curl -fsS --max-time 2 "http://127.0.0.1:$PORT/api/health" >/dev/null 2>&1; then
    echo "健康检查通过：$(curl -fsS "http://127.0.0.1:$PORT/api/health")"; exit 0
  fi
  sleep 1
done
echo "60 秒内未通过 /api/health，请查看日志：tail -n 80 $LOG" >&2
exit 1
