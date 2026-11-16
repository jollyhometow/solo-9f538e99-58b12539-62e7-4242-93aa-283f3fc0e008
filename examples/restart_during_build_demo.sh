#!/usr/bin/env bash
# 样例 2：构建中重启应用
# 流程：造大数据量 -> 启动任务与持续写入 -> 构建过程中重启 web 进程
#       -> 重启后任务被自动对账接管（不重复启动新任务）-> 最终 succeeded，约束生效
#
# Docker Compose 环境：
#   RESTART_CMD='docker compose restart web' \
#     bash examples/restart_during_build_demo.sh
# 本地 uvicorn 环境（默认）：自动向监听 8000 的进程发 SIGTERM 后重新拉起，
#   可用 Uvicorn_CMD / PID_FILE 调整。
set -euo pipefail
BASE="${BASE_URL:-http://localhost:8000}"
j() { python3 -c "import sys,json;d=json.load(sys.stdin);print(d$1)"; }

echo "== 重置并造 300 万行，使 CONCURRENTLY 构建持续足够久 =="
curl -sS -X POST "$BASE/api/admin/reset" >/dev/null
curl -sS -X POST "$BASE/api/admin/seed" \
  -H 'Content-Type: application/json' -d '{"rows":3000000}' | python3 -m json.tool

echo "== 启动持续写入（构建期间普通写入不中断） =="
curl -sS -X POST "$BASE/api/writer/start" \
  -H 'Content-Type: application/json' -d '{"interval_seconds":0.02}' >/dev/null

echo "== 启动唯一约束任务 =="
TASK_ID=$(curl -sS -X POST "$BASE/api/tasks" | j '["task_id"]')
echo "task_id=$TASK_ID"

if [ -z "${RESTART_CMD:-}" ]; then
  echo "== 本地模式：在构建窗口内 SIGTERM 重启 uvicorn =="
  # 找到监听端口的进程（需要 ss/lsof；无权限时请改用 Docker 模式）
  PORT="${PORT:-8000}"
  PID=$(ss -ltnp 2>/dev/null | grep ":$PORT " | grep -oP 'pid=\K[0-9]+' | head -1 || true)
  if [ -z "$PID" ]; then
    echo "!! 未能定位本地 uvicorn 进程。Docker Compose 环境请这样运行："
    echo "   RESTART_CMD='docker compose restart web' bash examples/restart_during_build_demo.sh"
    exit 2
  fi
  echo "  向 uvicorn PID=$PID 发送 SIGTERM"
  kill -TERM "$PID"
  for _ in $(seq 1 20); do kill -0 "$PID" 2>/dev/null || break; sleep 0.5; done
  : "${UVICORN_CMD:=uvicorn app.main:app --host 0.0.0.0 --port $PORT --workers 1}"
  # shellcheck disable=SC2086
  DATABASE_URL="${DATABASE_URL:-postgresql://ucapp:ucapp@localhost:5432/ucdb}" \
    nohup $UVICORN_CMD > /tmp/uc_uvicorn_restart.log 2>&1 &
  echo "  已重新拉起: $UVICORN_CMD"
else
  echo "== 执行重启: $RESTART_CMD =="
  eval "$RESTART_CMD"
fi

echo "== 等待 web 恢复 =="
for i in $(seq 1 40); do
  if curl -fsS "$BASE/api/health" >/dev/null 2>&1; then echo "  web 已恢复"; break; fi
  sleep 1
done

echo "== 重启后任务仍为同一条（不会产生第二条任务），自动对账接管 =="
curl -sS "$BASE/api/tasks" | python3 -m json.tool

for i in $(seq 1 120); do
  P=$(curl -sS "$BASE/api/tasks/$TASK_ID/progress")
  STATUS=$(echo "$P" | j '["status"]')
  echo "  [$i] status=$STATUS phase=$(echo "$P" | j '["phase"]') constraint=$(echo "$P" | j '["catalog"]["constraint_exists"]')"
  if [ "$STATUS" = "succeeded" ] || [ "$STATUS" = "failed" ] || [ "$STATUS" = "cancelled" ]; then break; fi
  sleep 2
done

echo "== 最终状态与目录实况 =="
curl -sS "$BASE/api/tasks/$TASK_ID/progress" | python3 -m json.tool
echo "== 约束生效后重复写入必须被拒绝（HTTP 409） =="
curl -sS -X POST "$BASE/api/releases" -H 'Content-Type: application/json' \
  -d '{"service_name":"payments","version":"1.0.0"}' >/dev/null || true
curl -sS -X POST "$BASE/api/releases" -H 'Content-Type: application/json' \
  -d '{"service_name":"payments","version":"1.0.0"}' -i | head -1
curl -sS -X POST "$BASE/api/writer/stop" >/dev/null
curl -sS "$BASE/api/writer" | python3 -m json.tool
