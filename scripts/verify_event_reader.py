#!/usr/bin/env python3
"""地磅事件「新旧读取方式」端到端验证（标准库即可运行；HTTP 部分需要 fastapi/uvicorn）。

覆盖需求：
  1. 运行中切换 tail / legacy 两种读取方式（经 HTTP API）；
  2. 最近 50 条事件、本次查询读入字节、同期地磅回执耗时（min/avg/p95/max）；
  3. 新方式只返回以换行结束的完整记录（末尾半行被丢弃）；
  4. 日志改名轮转后发起的查询只看新文件；新文件为空 -> 无事件、读入 0 字节；
  5. 新方式慢查询期间，新单能在查询返回前收到回执；旧方式慢查询会拖住回执；
  6. 16 MiB / 128 MiB 样例首次各查 50 条，新方式读入字节 < 旧方式的 1/10；
  7. /api/status 与 /api/scale/events 沿用原响应格式（events 数组与原状态字段保留）。

用法：
  # 纯函数级（无需起服务）
  python3 -I scripts/verify_event_reader.py --unit-only --samples-dir ./samples
  # 端到端（先在另一个终端启动采集器，或用本脚本的 --start-server 自动拉起）
  python3 -I scripts/verify_event_reader.py --base-url http://127.0.0.1:8000 \\
      --data-dir ./data --samples-dir ./samples
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import time
import urllib.error
import urllib.request
import urllib.parse
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "collector"))

from app.event_reader import (  # noqa: E402
    MODE_LEGACY, MODE_TAIL, EventReaderManager, read_tail, read_legacy,
)

MIB = 1024 * 1024
PASS = "PASS"
FAIL = "FAIL"
results: list[tuple[str, bool, str]] = []


def check(name: str, ok: bool, detail: str = "") -> bool:
    results.append((name, bool(ok), detail))
    print(f"[{PASS if ok else FAIL}] {name} {('- ' + detail) if detail else ''}")
    return ok


def http_json(method: str, url: str, body: dict | None = None, timeout: float = 30) -> dict:
    data = None
    headers = {}
    if body is not None:
        data = json.dumps(body).encode("utf-8")
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return json.loads(resp.read().decode("utf-8"))


def write_jsonl(path: Path, lines: list[dict], partial: bytes | None = None) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("wb") as fh:
        for ev in lines:
            fh.write((json.dumps(ev, ensure_ascii=False) + "\n").encode("utf-8"))
        if partial:
            fh.write(partial)


def ev(i: int, kind: str = "receipt", latency: float = 12.5) -> dict:
    return {"kind": kind, "ticket_no": f"WB-T-{i:06d}", "receipt_no": f"R-T-{i:06d}",
            "weight_kg": 20000.0, "latency_ms": latency, "ts_ms": 1_700_000_000_000 + i,
            "ts_iso": f"2026-12-09T00:00:{i % 60:02d}.000Z"}


# ---------------- 函数级验证 ----------------
def unit_tests(work: Path) -> None:
    events_path = work / "scale-events.jsonl"

    # 1) 空文件 / 不存在
    events_path.write_bytes(b"")
    r = read_tail(str(events_path), limit=50)
    check("tail 空文件返回无事件且读入0字节", r.events == [] and r.stats.bytes_read == 0 and r.stats.empty_file,
          f"bytes={r.stats.bytes_read}")
    missing = work / "nope.jsonl"
    r = read_tail(str(missing), limit=50)
    check("tail 文件不存在返回无事件", r.events == [] and r.stats.file_exists is False)
    r = read_legacy(str(missing), limit=50)
    check("legacy 文件不存在返回无事件", r.events == [])

    # 2) 完整记录 + 末尾半行
    lines = [ev(i) for i in range(200)]
    write_jsonl(events_path, lines, partial=b'{"kind":"receipt", "incomplete":')  # 无换行的半行
    rt = read_tail(str(events_path), limit=50)
    rl = read_legacy(str(events_path), limit=50)
    check("tail 只返回以换行结束的完整记录（半行被丢弃）",
          len(rt.events) == 50 and all(e["ticket_no"] != "incomplete" for e in rt.events),
          f"records={rt.stats.complete_records} partial_skipped={rt.stats.skipped_partial_lines}")
    check("tail 返回最近50条（时间序）",
          [e["ticket_no"] for e in rt.events] == [f"WB-T-{i:06d}" for i in range(150, 200)])
    check("legacy 同样不返回末尾半行", len(rl.events) == 50 and
          rl.stats.skipped_partial_lines >= 1)
    check("两种方式返回的50条事件一致",
          [e["ticket_no"] for e in rt.events] == [e["ticket_no"] for e in rl.events])

    # 3) 块边界残行拼接：块大小调到极小，强制跨多块且每行被切开
    rt_small = read_tail(str(events_path), limit=50, block_size=4096)
    check("tail 小块（4096B）跨块读取结果不变",
          [e["ticket_no"] for e in rt_small.events] == [e["ticket_no"] for e in rt.events],
          f"blocks={rt_small.stats.blocks_read} bytes={rt_small.stats.bytes_read}")

    # 4) 轮转：改名旧文件、新建小文件
    old_inode = events_path.stat().st_ino
    os.rename(events_path, work / "scale-events.rotated.jsonl")
    new_lines = [ev(1000 + i) for i in range(5)]
    write_jsonl(events_path, new_lines)
    mgr = EventReaderManager(str(events_path), default_mode=MODE_TAIL)
    r1 = mgr.query(limit=50)  # 第一次：建立基线
    r2 = mgr.query(limit=50)  # 同文件
    os.rename(events_path, work / "scale-events.rotated2.jsonl")
    write_jsonl(events_path, [ev(2000 + i) for i in range(3)])
    r3 = mgr.query(limit=50)
    check("轮转后查询只看新文件（5条旧 -> 3条新）",
          len(r3.events) == 3 and r3.events[0]["ticket_no"] == "WB-T-002000" and r3.stats.rotated,
          f"rotated={r3.stats.rotated} inode_old={old_inode} new={r3.stats.file_inode}")
    check("未轮转时不误报", r2.stats.rotated is False)

    # 5) 轮转后新文件为空
    os.rename(events_path, work / "scale-events.rotated3.jsonl")
    events_path.write_bytes(b"")
    r4 = mgr.query(limit=50)
    check("轮转后新文件为空 -> 无事件、读入0字节、标记轮转",
          r4.events == [] and r4.stats.bytes_read == 0 and r4.stats.empty_file and r4.stats.rotated,
          f"bytes={r4.stats.bytes_read}")

    # 6) 运行中切换方式
    mgr2 = EventReaderManager(str(events_path), default_mode=MODE_TAIL)
    check("默认新方式 tail", mgr2.mode == MODE_TAIL)
    mgr2.set_mode(MODE_LEGACY)
    check("运行中切换到 legacy", mgr2.mode == MODE_LEGACY and mgr2.switch_count == 1)
    mgr2.set_mode(MODE_TAIL)
    check("运行中切回 tail", mgr2.mode == MODE_TAIL and mgr2.switch_count == 2)

    # 7) 回执耗时统计（rotated2 是轮转前那份 5 条事件的文件）
    rr = read_tail(str(work / "scale-events.rotated2.jsonl"), limit=50)
    check("同期回执耗时统计含 count/min/avg/p95/max",
          rr.receipt_latency["count"] == 5 and rr.receipt_latency["avg_ms"] == 12.5,
          json.dumps(rr.receipt_latency))

    # 8) 大样例：读入字节 < 1/10
    for mib in (16, 128):
        sample = work / f"scale-events-{mib}MiB.jsonl"
        if not sample.exists():
            print(f"[SKIP] 缺少样例 {sample}（先运行 scripts/gen_sample_logs.py）")
            continue
        rt = read_tail(str(sample), limit=50)
        rl = read_legacy(str(sample), limit=50)
        ratio = rt.stats.bytes_read / max(1, rl.stats.bytes_read)
        check(f"{mib}MiB 首次各查50条：tail 读入 < legacy 1/10",
              rt.stats.bytes_read < rl.stats.bytes_read / 10 and len(rt.events) == 50,
              f"tail={rt.stats.bytes_read}B legacy={rl.stats.bytes_read}B ratio={ratio:.4f} blocks={rt.stats.blocks_read}")
        check(f"{mib}MiB 两方式事件内容一致",
              [e["ticket_no"] for e in rt.events] == [e["ticket_no"] for e in rl.events])


# ---------------- HTTP 端到端验证 ----------------
def http_tests(base_url: str, data_dir: Path, work: Path) -> None:
    events_path = data_dir / "scale-events.jsonl"
    # 轮转改名必须在同一文件系统内（os.rename 不能跨设备），放到 data 下的子目录
    rotate_dir = data_dir / "verify-rotated"
    rotate_dir.mkdir(parents=True, exist_ok=True)
    backup = work / "scale-events.backup.jsonl"
    if events_path.exists():
        import shutil
        shutil.copy2(events_path, backup)

    try:
        # 响应格式：/api/status 原字段保留，追加 event_reader
        st = http_json("GET", base_url + "/api/status")
        check("/api/status 保留原字段并追加 event_reader",
              all(k in st for k in ("pid", "counts", "debug_pipe", "scale_last_event", "event_reader")),
              f"mode={st['event_reader']['mode']}")

        # 安装 16MiB 样例做 HTTP 对比
        sample = work / "scale-events-16MiB.jsonl"
        if not sample.exists():
            import subprocess
            subprocess.run([sys.executable, "-I", str(ROOT / "scripts/gen_sample_logs.py"),
                            "--install", str(sample), "--size-mib", "16"], check=True)
        import shutil
        shutil.copy2(sample, events_path)

        # 显式 mode 单次查询，不改开关
        q_tail = http_json("GET", base_url + "/api/scale/events?limit=50&mode=tail")
        q_legacy = http_json("GET", base_url + "/api/scale/events?limit=50&mode=legacy")
        check("/api/scale/events 沿用 events 数组格式",
              isinstance(q_tail["events"], list) and len(q_tail["events"]) == 50)
        check("HTTP 16MiB: tail 读入 < legacy 1/10",
              q_tail["query"]["bytes_read"] < q_legacy["query"]["bytes_read"] / 10,
              f"tail={q_tail['query']['bytes_read']} legacy={q_legacy['query']['bytes_read']}")
        check("HTTP 返回回执耗时统计",
              q_tail["receipt_latency"]["count"] >= 1 and "p95_ms" in q_tail["receipt_latency"])

        # 运行中切换开关
        http_json("POST", base_url + "/api/event-reader/mode", {"mode": "legacy"})
        m = http_json("GET", base_url + "/api/event-reader/mode")
        check("HTTP 运行中切换到 legacy", m["mode"] == "legacy")
        q_default = http_json("GET", base_url + "/api/scale/events?limit=50")
        check("缺省 mode 跟随开关（legacy）", q_default["query"]["mode"] == "legacy")
        http_json("POST", base_url + "/api/event-reader/mode", {"mode": "tail"})
        m = http_json("GET", base_url + "/api/event-reader/mode")
        check("HTTP 运行中切回 tail（进程不重启，PID 不变）",
              m["mode"] == "tail" and http_json("GET", base_url + "/api/status")["pid"] == st["pid"])
        bad = False
        try:
            http_json("POST", base_url + "/api/event-reader/mode", {"mode": "bogus"})
        except urllib.error.HTTPError as e:
            bad = e.code == 400
        check("非法 mode 返回 400", bad)

        # 轮转 + 空文件（HTTP）
        if events_path.exists():
            os.rename(events_path, rotate_dir / "http-rotated.jsonl")
        events_path.write_bytes(b"")
        q_empty = http_json("GET", base_url + "/api/scale/events?limit=50&mode=tail")
        check("HTTP 轮转后空文件：无事件、0字节",
              q_empty["events"] == [] and q_empty["query"]["bytes_read"] == 0
              and q_empty["query"]["empty_file"] and q_empty["query"]["rotated"],
              json.dumps(q_empty["query"]))
        write_jsonl(events_path, [ev(i) for i in range(100)],
                    partial=b'{"kind":"receipt", "incomplete":')
        q_partial = http_json("GET", base_url + "/api/scale/events?limit=50&mode=tail")
        check("HTTP 新方式丢弃末尾半行、只给完整50条",
              len(q_partial["events"]) == 50 and
              q_partial["query"]["skipped_partial_lines"] >= 1)

        # 慢查询期间新单回执：tail 不阻塞事件循环
        import threading
        concurrency = {}

        def slow_query(mode: str) -> None:
            t0 = time.monotonic()
            http_json("GET", base_url +
                      f"/api/scale/events?limit=50&mode={mode}&delay_ms=3000", timeout=30)
            concurrency[mode + "_query_s"] = round(time.monotonic() - t0, 2)

        th = threading.Thread(target=slow_query, args=(MODE_TAIL,))
        th.start()
        time.sleep(0.4)  # 让慢查询先在工作线程里跑起来
        t0 = time.monotonic()
        ticket = {"ticket_no": f"WB-CONC-TAIL-{int(time.time()*1000)}", "weight_kg": 12345.0}
        resp = http_json("POST", base_url + "/api/tickets", ticket, timeout=15)
        tail_receipt_ms = (time.monotonic() - t0) * 1000
        th.join()
        check("新方式慢查询期间，新单在查询返回前收到回执",
              "receipt_no" in resp and tail_receipt_ms < 2000,
              f"receipt_wait={tail_receipt_ms:.0f}ms query={concurrency.get('tail_query_s')}s")

        th = threading.Thread(target=slow_query, args=(MODE_LEGACY,))
        th.start()
        time.sleep(0.4)
        t0 = time.monotonic()
        ticket = {"ticket_no": f"WB-CONC-LEG-{int(time.time()*1000)}", "weight_kg": 23456.0}
        resp2 = http_json("POST", base_url + "/api/tickets", ticket, timeout=30)
        legacy_receipt_ms = (time.monotonic() - t0) * 1000
        th.join()
        check("旧方式慢查询期间，新单回执被拖住（对照组）",
              "receipt_no" in resp2 and legacy_receipt_ms > 2500 and
              legacy_receipt_ms > tail_receipt_ms,
              f"receipt_wait={legacy_receipt_ms:.0f}ms vs tail={tail_receipt_ms:.0f}ms")
    finally:
        # 恢复现场
        if backup.exists():
            import shutil
            shutil.copy2(backup, events_path)
        else:
            events_path.unlink(missing_ok=True)


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--base-url", default=None)
    ap.add_argument("--data-dir", default=str(ROOT / "data"))
    ap.add_argument("--samples-dir", default=str(ROOT / "samples"))
    ap.add_argument("--work-dir", default=None)
    ap.add_argument("--unit-only", action="store_true")
    args = ap.parse_args()

    work = Path(args.work_dir or (ROOT / "samples" / "verify-work"))
    work.mkdir(parents=True, exist_ok=True)
    samples = Path(args.samples_dir)

    # 确保样例存在（函数级大文件断言需要）
    for mib in (16, 128):
        p = samples / f"scale-events-{mib}MiB.jsonl"
        if not p.exists():
            import subprocess
            subprocess.run([sys.executable, "-I", str(ROOT / "scripts/gen_sample_logs.py"),
                            "--out-dir", str(samples), "--sizes", str(mib)], check=True)

    unit_work = work / "unit"
    unit_work.mkdir(parents=True, exist_ok=True)
    # 让函数级测试复用同一份样例目录
    cwd = os.getcwd()
    os.chdir(work)
    try:
        # 把样例链接/复制到工作目录便于统一路径
        for mib in (16, 128):
            src = samples / f"scale-events-{mib}MiB.jsonl"
            dst = unit_work / src.name
            if src.exists() and not dst.exists():
                os.symlink(src, dst)
        unit_tests(unit_work)
    finally:
        os.chdir(cwd)

    if not args.unit_only and args.base_url:
        http_tests(args.base_url, Path(args.data_dir), work)

    failed = [n for n, ok, _ in results if not ok]
    print("\n" + "=" * 60)
    print(f"检查 {len(results) - len(failed)}/{len(results)} 通过")
    if failed:
        print("失败项：" + "；".join(failed))
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
