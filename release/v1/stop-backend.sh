#!/usr/bin/env bash
# 停止由 start-backend.sh 启动的后端（SIGTERM，最多等 30 秒；PID 文件缺失时按 JAR 名兜底）。
set -euo pipefail
APP_DIR="$(cd "$(dirname "$0")" && pwd)"
PID_FILE="${PID_FILE:-$APP_DIR/run/backend.pid}"
JAR="${JAR:-$APP_DIR/cdc-platform-backend-0.1.0.jar}"

if [[ -f "$PID_FILE" ]] && kill -0 "$(cat "$PID_FILE")" 2>/dev/null; then
  PID="$(cat "$PID_FILE")"
else
  PID="$(pgrep -f -- "$JAR" | head -n1 || true)"
fi
[[ -n "${PID:-}" ]] || { echo "没有找到运行中的后端进程"; rm -f "$PID_FILE"; exit 0; }

echo "停止 pid=$PID ..."
kill "$PID"
for _ in $(seq 1 30); do kill -0 "$PID" 2>/dev/null || { rm -f "$PID_FILE"; echo "已停止"; exit 0; }; sleep 1; done
echo "30 秒未退出，发送 SIGKILL" >&2
kill -9 "$PID" 2>/dev/null || true
rm -f "$PID_FILE"
