#!/usr/bin/env python3
"""生成地磅事件 JSONL 日志样例（默认约 16 MiB 与 128 MiB 各一份）。

用途：在没有真实地磅长时间报送的环境里，本地即可造出大日志，
验证「旧方式整文件读入」与「新方式尾部块读」的读入字节差异。

样例事件结构与 scale/scale_sim.py 写出的 scale-events.jsonl 完全一致
（kind / ticket_no / receipt_no / weight_kg / latency_ms / ts_ms / ts_iso …），
采集器可以直接把样例放到 DATA_DIR/scale-events.jsonl 上查询。

用法（仅用标准库）：
  python3 -I scripts/gen_sample_logs.py                 # 生成 16MiB + 128MiB 到 samples/
  python3 -I scripts/gen_sample_logs.py --out-dir /tmp/x --sizes 16
  python3 -I scripts/gen_sample_logs.py --install /workspace/data/scale-events.jsonl --size-mib 16
      # 直接覆盖安装为采集器读取的事件文件（先自行备份原文件）

注意：脚本只做文件写入，不 import 业务代码；处理外部数据时请用 `python -I`。
"""
from __future__ import annotations

import argparse
import json
import os
import random
import time
from datetime import datetime, timezone
from pathlib import Path

MIB = 1024 * 1024
VEHICLES = ["鲁A·D8231", "鲁B·K5520", "冀J·T1187", "豫E·M7742", "苏C·H3096", "皖K·Q6618"]
SCALE_ID = "WB01"


def iso_from_ms(ms: int) -> str:
    return datetime.fromtimestamp(ms / 1000.0, tz=timezone.utc).strftime(
        "%Y-%m-%dT%H:%M:%S.") + f"{ms % 1000:03d}Z"


def make_event(seq: int, base_ms: int) -> dict:
    """模拟 scale_sim.write_event 的回执事件（含完整 JSONL 字段）。"""
    ts_ms = base_ms + seq * 160  # 约 6 单/秒的节奏
    day = datetime.fromtimestamp(ts_ms / 1000.0).strftime("%Y%m%d")
    # 让每行字节量接近真实日志（实测 scale 回执行约 300~340 B）
    return {
        "kind": "receipt",
        "ticket_no": f"WB{day}-{SCALE_ID}-{seq:06d}",
        "receipt_no": f"R{day}-{seq:06d}",
        "weight_kg": round(random.uniform(12000, 48000), 1),
        "vehicle": random.choice(VEHICLES),
        "latency_ms": round(random.uniform(2, 180), 1),
        "duplicate": False,
        "pid": 1,
        "attempt": 1,
        "worker": seq % 24,
        "ts_ms": ts_ms,
        "ts_iso": iso_from_ms(ts_ms),
    }


def write_target(path: Path, target_bytes: int) -> dict:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    rng = random.Random(20261209)
    random.seed(20261209)
    base_ms = int(time.time() * 1000) - int(target_bytes / 320) * 160
    seq = 0
    # 先按目标字节估算行数，再用真实写入字节收敛，保证成品大小贴近目标
    estimated = max(1, target_bytes // 320)
    with tmp.open("w", encoding="utf-8") as fh:
        written = 0
        while written < target_bytes:
            seq += 1
            ev = make_event(seq, base_ms)
            ev["weight_kg"] = round(rng.uniform(12000, 48000), 1)
            ev["vehicle"] = VEHICLES[rng.randrange(len(VEHICLES))]
            ev["latency_ms"] = round(rng.uniform(2, 180), 1)
            line = json.dumps(ev, ensure_ascii=False) + "\n"
            fh.write(line)
            written += len(line.encode("utf-8"))
            if seq >= estimated and written >= target_bytes:
                break
    os.replace(tmp, path)
    return {
        "path": str(path),
        "bytes": path.stat().st_size,
        "mib": round(path.stat().st_size / MIB, 2),
        "lines": seq,
    }


def main() -> None:
    ap = argparse.ArgumentParser(description="生成地磅事件 JSONL 日志样例")
    ap.add_argument("--out-dir", default=str(Path(__file__).resolve().parents[1] / "samples"),
                    help="样例输出目录（默认 ./samples）")
    ap.add_argument("--sizes", default="16,128",
                    help="逗号分隔的目标大小（MiB），默认 16,128")
    ap.add_argument("--install", default=None,
                    help="只生成一份并安装到该路径（如 DATA_DIR/scale-events.jsonl）")
    ap.add_argument("--size-mib", type=int, default=16, help="--install 模式的目标 MiB")
    args = ap.parse_args()

    if args.install:
        info = write_target(Path(args.install), args.size_mib * MIB)
        print(json.dumps(info, ensure_ascii=False))
        return

    out_dir = Path(args.out_dir)
    sizes = [int(x) for x in args.sizes.split(",") if x.strip()]
    results = []
    for mib in sizes:
        path = out_dir / f"scale-events-{mib}MiB.jsonl"
        results.append(write_target(path, mib * MIB))
    for r in results:
        print(f"{r['path']}  {r['mib']} MiB  {r['bytes']} bytes  {r['lines']} lines")


if __name__ == "__main__":
    main()
