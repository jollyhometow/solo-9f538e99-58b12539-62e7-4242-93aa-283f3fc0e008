#!/usr/bin/env bash
# 样例 1：重复值场景
# 流程：造含重复 (service_name, version) 的数据 -> 启动任务 -> 轮询到 failed
#       -> 校验本任务遗留索引已被清除、既有索引/写入规则未被改动
set -euo pipefail
BASE="${BASE_URL:-http://localhost:8000}"
j() { python3 -c "import sys,json;d=json.load(sys.stdin);print(d$1)"; }

echo "== 重置环境 =="
curl -sS -X POST "$BASE/api/admin/reset" >/dev/null

echo "== 造 5 万行数据并注入 3 对重复值 =="
curl -sS -X POST "$BASE/api/admin/seed" \
  -H 'Content-Type: application/json' \
  -d '{"rows":50000,"duplicates":3}' | python3 -m json.tool

echo "== 启动唯一约束任务（预期最终 failed） =="
TASK_ID=$(curl -sS -X POST "$BASE/api/tasks" | j '["task_id"]')
echo "task_id=$TASK_ID"

for i in $(seq 1 60); do
  P=$(curl -sS "$BASE/api/tasks/$TASK_ID/progress")
  STATUS=$(echo "$P" | j '["status"]')
  echo "  [$i] status=$STATUS phase=$(echo "$P" | j '["phase"]')"
  if [ "$STATUS" != "pending" ] && [ "$STATUS" != "running" ]; then break; fi
  sleep 1
done

echo "== 最终进度（注意 catalog.index_exists 必须为 false，说明遗留索引已清除） =="
curl -sS "$BASE/api/tasks/$TASK_ID/progress" | python3 -m json.tool

echo "== 普通写入仍可正常完成 =="
curl -sS -X POST "$BASE/api/releases" -H 'Content-Type: application/json' \
  -d '{"service_name":"demo","version":"9.9.9","note":"after failure"}' | python3 -m json.tool
