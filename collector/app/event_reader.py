"""地磅事件日志（JSONL）读取：旧方式（整文件读入）与新方式（尾部反向块读）。

需求背景
--------
值班员在排障页查看最近的地磅事件。日志越长，旧方式每次刷新都把整个文件
读进内存并逐行解析，占用读取带宽、拖慢同一进程内的新单回执链路。

本模块提供两种可在**采集进程运行中切换**的读取方式：

- ``legacy`` 旧方式：``open`` 后 ``readlines`` 读入整个文件，取最后 N 行。
  日志越大读入字节越多，且会在调用线程内持续占用（端点运行在事件循环上时
  会卡住整个事件循环，期间新单 HTTP 回执无法返回）。
- ``tail`` 新方式：从文件末尾按块（默认 64 KiB）反向读取，只在块内解析，
  凑够所需条数即停；只返回以换行结束的完整记录（文件末尾正在写入的半行、
  块边界上的拼接残行都不会作为记录返回）。日志改名轮转后重新按路径打开，
  只看新文件；新文件为空时返回 0 条事件。

两种方式返回统一的统计结构（本次读入字节数、耗时、文件标识、轮转判定等），
``/api/scale/events`` 与 ``/api/status`` 的响应只做字段追加、沿用原格式。
"""
from __future__ import annotations

import json
import os
import threading
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

# 读取方式标识
MODE_LEGACY = "legacy"   # 旧方式：整文件读入
MODE_TAIL = "tail"       # 新方式：尾部反向块读，只要完整记录
VALID_MODES = (MODE_LEGACY, MODE_TAIL)

# 新方式单次反向读取的块大小（字节）。64 KiB 在“约 320 B/行、取 50 条”
# 的场景下通常 1 个块即可凑齐，读入量与文件总大小无关。
DEFAULT_BLOCK_SIZE = 64 * 1024

# 演练/演示用的“慢查询”模拟延迟上限（毫秒），防止外部传入过大值。
MAX_DELAY_MS = 10_000


@dataclass
class QueryStats:
    """一次事件查询的读取统计（两种读取方式共用同一结构）。"""

    mode: str
    bytes_read: int = 0                 # 本次查询实际 read 进用户态的日志字节
    elapsed_ms: float = 0.0             # 读取+解析总耗时（毫秒）
    file_path: str = ""
    file_exists: bool = False
    file_size: int = 0
    file_inode: int | None = None
    rotated: bool = False               # 相对上次查询，路径上的文件已改名/换 inode
    truncated: bool = False             # 文件被截断（新 inode 相同但 size 变小）
    blocks_read: int = 0                # 新方式：读取的块数（旧方式记 1）
    complete_records: int = 0           # 解析成功的完整 JSON 记录条数
    skipped_partial_lines: int = 0      # 未以换行结束/块边界残行被丢弃的条数
    skipped_blank_or_bad_json: int = 0
    simulated_delay_ms: int = 0
    empty_file: bool = False
    error: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "mode": self.mode,
            "bytes_read": self.bytes_read,
            "elapsed_ms": round(self.elapsed_ms, 2),
            "file_exists": self.file_exists,
            "file_size": self.file_size,
            "file_inode": self.file_inode,
            "rotated": self.rotated,
            "truncated": self.truncated,
            "blocks_read": self.blocks_read,
            "complete_records": self.complete_records,
            "skipped_partial_lines": self.skipped_partial_lines,
            "skipped_blank_or_bad_json": self.skipped_blank_or_bad_json,
            "simulated_delay_ms": self.simulated_delay_ms,
            "empty_file": self.empty_file,
            "error": self.error,
        }


@dataclass
class QueryResult:
    events: list[dict[str, Any]] = field(default_factory=list)
    stats: QueryStats | None = None
    receipt_latency: dict[str, Any] = field(default_factory=dict)


def _apply_simulated_delay(delay_ms: int) -> int:
    """模拟慢查询：在读取线程内同步睡眠（用于演示新旧方式对回执的不同影响）。"""
    delay_ms = max(0, min(int(delay_ms or 0), MAX_DELAY_MS))
    if delay_ms > 0:
        time.sleep(delay_ms / 1000.0)
    return delay_ms


def _parse_lines(lines: list[str], stats: QueryStats) -> list[dict[str, Any]]:
    """把文本行解析为 JSON 事件；空行与坏 JSON 只计数、不抛错。"""
    out: list[dict[str, Any]] = []
    for raw in lines:
        line = raw.strip()
        if not line:
            stats.skipped_blank_or_bad_json += 1
            continue
        try:
            out.append(json.loads(line))
        except json.JSONDecodeError:
            stats.skipped_blank_or_bad_json += 1
    return out


def read_legacy(path: str, limit: int = 50, delay_ms: int = 0) -> QueryResult:
    """旧方式：把整个日志读入内存（``readlines``），再取最后 ``limit`` 行。

    读入字节数即文件大小（与要取多少条无关）——日志越长刷新越重。
    """
    stats = QueryStats(mode=MODE_LEGACY, file_path=path, blocks_read=1)
    started = time.monotonic()
    stats.simulated_delay_ms = _apply_simulated_delay(delay_ms)
    p = Path(path)
    try:
        if not p.exists():
            stats.file_exists = False
            stats.elapsed_ms = (time.monotonic() - started) * 1000.0
            return QueryResult(stats=stats, receipt_latency=receipt_latency_summary([]))
        st = p.stat()
        stats.file_exists = True
        stats.file_size = st.st_size
        stats.file_inode = st.st_ino
        stats.empty_file = st.st_size == 0
        with p.open("r", encoding="utf-8", errors="replace") as fh:
            lines = fh.readlines()           # 整文件读入：读入字节随日志线性增长
        stats.bytes_read = st.st_size
        if lines and not lines[-1].endswith("\n"):
            # 与旧实现保持一致：末尾半行不参与展示（旧 json.loads 失败被跳过）
            stats.skipped_partial_lines += 1
            lines = lines[:-1]
        tail = lines[-limit:]
        events = _parse_lines(tail, stats)
        stats.complete_records = len(events)
    except OSError as exc:
        stats.error = repr(exc)
        events = []
    stats.elapsed_ms = (time.monotonic() - started) * 1000.0
    return QueryResult(events=events, stats=stats,
                       receipt_latency=receipt_latency_summary(events))


def read_tail(path: str, limit: int = 50, block_size: int = DEFAULT_BLOCK_SIZE,
              delay_ms: int = 0) -> QueryResult:
    """新方式：从文件尾部反向按块读取，只返回以换行结束的完整记录。

    保证：
      * 只返回完整记录——文件末尾没有 ``\\n`` 的半行（正在写入）直接丢弃；
      * 块边界处被切开的行先缓存、与下一块拼接后再判定，绝不返回拼接残行；
      * 凑够 ``limit`` 条完整记录立即停止，读入字节与文件总大小无关；
      * 文件不存在或为空时返回 0 条事件，且读入字节为 0；
      * 每次调用都按路径重新 ``open``：日志改名轮转后只看当前新文件。
    """
    stats = QueryStats(mode=MODE_TAIL, file_path=path)
    started = time.monotonic()
    stats.simulated_delay_ms = _apply_simulated_delay(delay_ms)
    p = Path(path)
    events: list[dict[str, Any]] = []
    try:
        if not p.exists():
            stats.file_exists = False
            stats.elapsed_ms = (time.monotonic() - started) * 1000.0
            return QueryResult(stats=stats, receipt_latency=receipt_latency_summary([]))
        st = p.stat()
        stats.file_exists = True
        stats.file_size = st.st_size
        stats.file_inode = st.st_ino
        stats.empty_file = st.st_size == 0
        if st.st_size == 0:
            # 文件为空就显示无事件：一次 read 都不做
            stats.elapsed_ms = (time.monotonic() - started) * 1000.0
            return QueryResult(stats=stats, receipt_latency=receipt_latency_summary([]))

        block_size = max(4096, int(block_size))
        collected: list[str] = []   # 已确认完整的记录行（反向收集，最新在前）
        carry = b""                 # 块边界处被切开的行片段（字节）
        pos = st.st_size            # 下一次读取的终点（exclusive）

        with p.open("rb") as fh:
            # 文件最后一个字节不是换行 => 末尾存在一条尚未写完的半行，整条丢弃
            fh.seek(st.st_size - 1)
            tail_complete = fh.read(1) == b"\n"
            if not tail_complete:
                stats.skipped_partial_lines = 1

            while pos > 0 and len(collected) < limit:
                size = min(block_size, pos)
                pos -= size
                fh.seek(pos)
                chunk = fh.read(size)
                stats.bytes_read += len(chunk)
                stats.blocks_read += 1
                data = chunk + carry

                if not tail_complete:
                    # 仅首个（最靠近 EOF 的）块带未结束半行：截掉最后一个换行之后的内容
                    nl = data.rfind(b"\n")
                    if nl < 0:
                        # 整块都是那条半行的一部分，全部丢弃
                        carry = b""
                        tail_complete = True
                        continue
                    data = data[: nl + 1]
                    tail_complete = True   # 半行已剔除，更早的内容全部是完整行

                lines = data.split(b"\n")
                # lines[0] 只有在读到文件头（pos == 0）时才是完整行；
                # 否则它是被块边界切开的残行，交给下一轮与更早的块拼接。
                if pos > 0:
                    carry = lines[0]
                    body = lines[1:]
                else:
                    carry = b""
                    body = lines

                # body 在本块内是“从旧到新”，反向遍历取最新的完整行
                for raw in reversed(body):
                    if len(collected) >= limit:
                        break
                    line = raw.decode("utf-8", errors="replace").strip()
                    # 空串可能是文件中的空行，也可能是 split 对结尾换行产生的
                    # 空元素（二者无法区分且都不是有效记录），统一静默跳过、不计数。
                    if not line:
                        continue
                    collected.append(line)

        # collected 是反向收集的（最新在前），翻回时间顺序后解析
        collected.reverse()
        events = _parse_lines(collected, stats)
        stats.complete_records = len(events)
    except OSError as exc:
        stats.error = repr(exc)
        events = []
    stats.elapsed_ms = (time.monotonic() - started) * 1000.0
    return QueryResult(events=events, stats=stats,
                       receipt_latency=receipt_latency_summary(events))


def receipt_latency_summary(events: list[dict[str, Any]]) -> dict[str, Any]:
    """同期地磅回执耗时：基于本次查询返回事件中的回执类事件统计。

    地磅在收到采集器回执时写出 ``kind=receipt`` / ``replay_receipt`` 事件，
    其 ``latency_ms`` 就是这张单从地磅发出到收到回执的端到端耗时。
    """
    values = [
        float(e["latency_ms"])
        for e in events
        if e.get("kind") in ("receipt", "replay_receipt") and isinstance(e.get("latency_ms"), (int, float))
    ]
    if not values:
        return {"count": 0, "min_ms": None, "avg_ms": None, "p95_ms": None, "max_ms": None}
    ordered = sorted(values)
    n = len(ordered)
    # 最近秩法 p95（ceil(0.95*n) 秩，1-based）
    p95_rank = max(0, min(n - 1, int(__import__("math").ceil(0.95 * n)) - 1))
    return {
        "count": n,
        "min_ms": round(ordered[0], 1),
        "avg_ms": round(sum(ordered) / n, 1),
        "p95_ms": round(ordered[p95_rank], 1),
        "max_ms": round(ordered[-1], 1),
    }


class EventReaderManager:
    """进程内读取方式开关 + 轮转状态记忆（线程安全，运行中可切换）。"""

    def __init__(self, path: str, default_mode: str = MODE_TAIL,
                 block_size: int = DEFAULT_BLOCK_SIZE):
        self.path = path
        self.block_size = block_size
        self._lock = threading.RLock()
        mode = default_mode if default_mode in VALID_MODES else MODE_TAIL
        self._mode = mode
        # 每个查询路径记住上次看到的 inode/size，用于判定改名轮转与截断
        self._last_inode: dict[str, int] = {}
        self._last_size: dict[str, int] = {}
        self._last_stats: QueryStats | None = None
        self._switch_count = 0

    @property
    def mode(self) -> str:
        with self._lock:
            return self._mode

    def set_mode(self, mode: str) -> str:
        if mode not in VALID_MODES:
            raise ValueError(f"unknown reader mode: {mode!r}, valid={VALID_MODES}")
        with self._lock:
            if mode != self._mode:
                self._mode = mode
                self._switch_count += 1
            return self._mode

    @property
    def switch_count(self) -> int:
        with self._lock:
            return self._switch_count

    def last_stats_dict(self) -> dict[str, Any] | None:
        with self._lock:
            return self._last_stats.to_dict() if self._last_stats else None

    def query(self, limit: int = 50, mode: str | None = None,
              delay_ms: int = 0) -> QueryResult:
        """执行一次查询。``mode`` 为 None 时使用当前开关指向的方式。"""
        with self._lock:
            use_mode = mode if mode in VALID_MODES else self._mode
        if use_mode == MODE_LEGACY:
            result = read_legacy(self.path, limit=limit, delay_ms=delay_ms)
        else:
            result = read_tail(self.path, limit=limit,
                               block_size=self.block_size, delay_ms=delay_ms)
        self._remember_rotation(result.stats)
        with self._lock:
            self._last_stats = result.stats
        return result

    def _remember_rotation(self, stats: QueryStats) -> None:
        """根据本次与上次查询的 inode/size 判定日志是否改名轮转/被截断。"""
        with self._lock:
            key = self.path
            if not stats.file_exists or stats.file_inode is None:
                self._last_inode.pop(key, None)
                self._last_size.pop(key, None)
                return
            last_inode = self._last_inode.get(key)
            last_size = self._last_size.get(key)
            if last_inode is not None and last_inode != stats.file_inode:
                # 路径上已经是另一个文件：旧文件被改名/删除，新查询只看新文件
                stats.rotated = True
            elif last_size is not None and stats.file_size < last_size:
                # 同 inode 但体积变小：被截断（等价于一次新日志起点）
                stats.truncated = True
            self._last_inode[key] = stats.file_inode
            self._last_size[key] = stats.file_size

    def snapshot(self) -> dict[str, Any]:
        with self._lock:
            return {
                "mode": self._mode,
                "available_modes": list(VALID_MODES),
                "block_size": self.block_size,
                "switch_count": self._switch_count,
                "events_path": self.path,
                "last_query": self._last_stats.to_dict() if self._last_stats else None,
            }
