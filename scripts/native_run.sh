#!/usr/bin/env bash
# 本机（无 Docker）端到端试跑：建 venv、装依赖、取用户态 strace、
# 用 strace 作为父进程包装启动采集器（这样能录到工作线程阻塞在管道 write 的全过程），
# 启动模拟地磅，然后运行 scripts/run_drill.py 完成卡单/恢复演练并产出报告。
#
# 用法: bash scripts/native_run.sh [--keep]
#   --keep  演练结束后保留采集器/地磅进程（便于打开 http://127.0.0.1:8000 查看页面）
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
VENV="$ROOT/.venv"
TOOLS="$ROOT/.tools"
STRACE_BIN="$TOOLS/strace61-root/usr/bin/strace"
UNWIND_LIB="$TOOLS/lu8/usr/lib/x86_64-linux-gnu"
DATA="$ROOT/data"
REPORTS="$ROOT/reports"
ART="$REPORTS/artifacts"
KEEP=0
[ "${1:-}" = "--keep" ] && KEEP=1

mkdir -p "$TOOLS" "$DATA/traces" "$ART"

# ---------- 1. Python 虚拟环境 + 依赖 ----------
if [ ! -x "$VENV/bin/python" ]; then
  echo "[native] 创建 venv（--without-pip，随后用 get-pip 引导）"
  python3 -m venv "$VENV" --without-pip
  curl -sS https://bootstrap.pypa.io/get-pip.py | "$VENV/bin/python" -I -
fi
"$VENV/bin/python" -m pip install -q --upgrade pip
"$VENV/bin/python" -m pip install -q -r "$ROOT/requirements.txt"

# ---------- 2. 用户态 strace 6.1 + libunwind（Debian 包解包到 .tools，无需 root） ----------
if [ ! -x "$STRACE_BIN" ]; then
  echo "[native] 下载并解包 strace 6.1 与 libunwind8"
  curl -fsSL -o "$TOOLS/strace61.deb" http://deb.debian.org/debian/pool/main/s/strace/strace_6.1-0.1_amd64.deb
  curl -fsSL -o "$TOOLS/libunwind8.deb" http://deb.debian.org/debian/pool/main/libu/libunwind/libunwind8_1.6.2-3_amd64.deb
  mkdir -p "$TOOLS/strace61-root" "$TOOLS/lu8"
  dpkg-deb -x "$TOOLS/strace61.deb" "$TOOLS/strace61-root"
  dpkg-deb -x "$TOOLS/libunwind8.deb" "$TOOLS/lu8"
fi
export LD_LIBRARY_PATH="$UNWIND_LIB${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
"$STRACE_BIN" --version | head -1

# ---------- 3. 清理旧进程/旧数据（保留 traces 目录由本次重写） ----------
pkill -f "uvicorn app.main:app" 2>/dev/null || true
pkill -f "scale/scale_sim.py" 2>/dev/null || true
sleep 1
rm -f "$DATA/archive.db" "$DATA/archive.db-wal" "$DATA/archive.db-shm" \
      "$DATA/scale-events.jsonl" "$DATA/debug-pipe.log" "$DATA/traces/"*.log "$DATA/traces/"*.txt

# ---------- 4. 启动模拟地磅 ----------
echo "[native] 启动模拟地磅 (control :8081)"
DATA_DIR="$DATA" SCALE_ID="WB01" SCALE_RATE="6" SCALE_WORKERS="24" \
  nohup "$VENV/bin/python" "$ROOT/scale/scale_sim.py" >"$ART/scale.log" 2>&1 &
SCALE_PID=$!
echo "$SCALE_PID" > "$ART/scale.pid"

# ---------- 5. 用 strace 包装启动采集器（strace 是父进程，有权 ptrace 子进程/线程） ----------
echo "[native] 以 strace -f 包装启动采集器 (:8000)"
cd "$ROOT/collector"
DATA_DIR="$DATA" SCALE_CONTROL_URL="http://127.0.0.1:8081" DEBUG_PIPE_SIZE="4096" \
PYTHONPATH="$ROOT/collector" \
  nohup "$STRACE_BIN" -f -tt -T -yy -s 300 \
    -e trace=write,read,close \
    -o "$DATA/traces/native-strace.log" \
    "$VENV/bin/python" -m uvicorn app.main:app --host 127.0.0.1 --port 8000 \
    >"$ART/collector.log" 2>&1 &
COL_PID=$!
echo "$COL_PID" > "$ART/collector.pid"
cd "$ROOT"

cleanup() {
  if [ "$KEEP" -eq 0 ]; then
    echo "[native] 停止进程"
    kill "$COL_PID" "$SCALE_PID" 2>/dev/null || true
    pkill -f "uvicorn app.main:app" 2>/dev/null || true
    pkill -f "scale/scale_sim.py" 2>/dev/null || true
  else
    echo "[native] --keep：进程保留。页面 http://127.0.0.1:8000 ；停止: bash scripts/native_stop.sh"
  fi
}
trap cleanup EXIT

# ---------- 6. 等待健康 ----------
echo "[native] 等待采集器健康"
for i in $(seq 1 60); do
  if curl -fsS http://127.0.0.1:8000/api/health >/dev/null 2>&1; then break; fi
  sleep 0.5
done
curl -fsS http://127.0.0.1:8000/api/health; echo

# ---------- 7. 运行演练 ----------
"$VENV/bin/python" "$ROOT/scripts/run_drill.py" \
  --base-url http://127.0.0.1:8000 \
  --scale-control-url http://127.0.0.1:8081 \
  --data-dir "$DATA" \
  --report-dir "$REPORTS" \
  --strace-seconds 16

echo "[native] 完成。最新报告："
ls -t "$REPORTS"/drill-report-*.md | head -1
