#!/usr/bin/env bash
# 停止 native_run.sh --keep 保留的采集器与模拟地磅
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
ART="$ROOT/reports/artifacts"
[ -f "$ART/collector.pid" ] && kill "$(cat "$ART/collector.pid")" 2>/dev/null || true
[ -f "$ART/scale.pid" ] && kill "$(cat "$ART/scale.pid")" 2>/dev/null || true
pkill -f "uvicorn app.main:app" 2>/dev/null || true
pkill -f "scale/scale_sim.py" 2>/dev/null || true
# strace 包装进程
pkill -f "strace -f -tt -T -yy" 2>/dev/null || true
echo "stopped"
