#!/usr/bin/env bash
# Docker Compose 一键演练：构建并启动 collector + scale，然后运行 drill 画像服务。
# 网页排障台：http://localhost:8000 （可手动按页面按钮走同样流程）
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

echo "[compose] 构建并启动采集器与模拟地磅"
docker compose up -d --build

echo "[compose] 等待 collector 健康"
for i in $(seq 1 60); do
  if curl -fsS http://localhost:8000/api/health >/dev/null 2>&1; then break; fi
  sleep 1
done
curl -fsS http://localhost:8000/api/health; echo

echo "[compose] 运行端到端卡单/恢复演练（drill profile）"
docker compose --profile drill run --rm drill

echo "[compose] 演练报告："
ls -t "$ROOT"/reports/drill-report-*.md | head -1
echo "[compose] 排障页仍可访问：http://localhost:8000 ；停止：docker compose down"
