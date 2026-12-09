"""过磅采集排障平台 —— FastAPI 主应用。

一个进程同时提供：
  POST /api/tickets                  模拟地磅报送过磅单（归档 -> 调试管道 -> 回执）
  GET  /                             排障页（FastAPI 托管的单页控制台）
  /api/debug/*                       调试读端暂停/恢复、调试输出在线停用/启用
  /api/drill/*                       演练状态、对照、strace 采集/解析、重报原单、重置
  /api/status /api/health /api/receipts /api/tickets /api/scale/events
"""
from __future__ import annotations

import asyncio
import json
import os
import time
from pathlib import Path
from typing import Any

import anyio
from fastapi import FastAPI, HTTPException
from fastapi.responses import HTMLResponse, JSONResponse, PlainTextResponse
from pydantic import BaseModel, Field

from . import config, trace as trace_mod
from .debug_pipe import DebugPipeManager
from .drill import DrillSession
from .event_reader import (
    MAX_DELAY_MS,
    MODE_LEGACY,
    MODE_TAIL,
    VALID_MODES,
    EventReaderManager,
)
from .storage import Storage, iso_ms, now_ms

config.ensure_dirs()

app = FastAPI(title="过磅采集排障平台", version=config.APP_VERSION)

storage = Storage(config.DB_PATH)
pipe = DebugPipeManager(size=config.DEBUG_PIPE_SIZE, log_path=config.DEBUG_LOG_PATH)
session = DrillSession(storage, pipe)
# 地磅事件 JSONL 读取器：默认新方式（尾部块读），可在进程运行中切换旧方式
event_reader = EventReaderManager(
    config.SCALE_EVENTS_PATH,
    default_mode=config.EVENT_READER_MODE,
    block_size=config.EVENT_READER_BLOCK_SIZE,
)

_START_MONO = time.monotonic()
_START_WALL = now_ms()


# ---------------- 数据模型 ----------------
class TicketIn(BaseModel):
    ticket_no: str = Field(min_length=1, max_length=80)
    weight_kg: float = Field(gt=0, lt=1_000_000)
    vehicle: str | None = None


class StracerReq(BaseModel):
    seconds: int | None = Field(default=None, ge=2, le=60)


class ReplayReq(BaseModel):
    ticket_no: str | None = None


class ReaderModeReq(BaseModel):
    mode: str = Field(description="读取方式：tail(新方式/尾部块读) 或 legacy(旧方式/整文件读入)")


# ---------------- 核心受理路径 ----------------
def ingest_ticket(t: TicketIn) -> dict[str, Any]:
    """受理一张过磅单。顺序是本故障复现/修复的关键：

    1) 先归档（主键幂等：重报不新增归档行）；
    2) 再向本地调试管道同步写一行调试记录 —— 管道满且读端暂停时阻塞在这里；
    3) 调试写失败（停用后读端关闭 -> EPIPE）只记录、不影响回执；
    4) 最后生成并落库回执，返回给地磅。
    """
    pid = os.getpid()
    accepted_ms = now_ms()

    existing_receipt = storage.get_receipt(t.ticket_no)
    archived = storage.archive_ticket(t.ticket_no, t.weight_kg, t.vehicle)

    debug_error: str | None = None
    try:
        pipe.emit_debug(
            t.ticket_no,
            t.weight_kg,
            extra=f"report_count={archived['report_count']}",
        )
    except OSError as exc:
        # 调试管道已被在线停用（读端关闭唤醒阻塞写）：调试失败不得拖住回执
        debug_error = str(exc)
        storage.log_event("debug_write_swallowed", f"ticket={t.ticket_no} err={exc}")

    if existing_receipt is not None:
        # 重报一张已完成的原单：幂等返回原回执，归档仍只有一条
        r = existing_receipt
        return {
            "receipt_no": r["receipt_no"],
            "ticket_no": t.ticket_no,
            "weight_kg": r["weight_kg"],
            "vehicle": t.vehicle,
            "pid": pid,
            "archived": True,
            "duplicate": True,
            "idempotent_replay": True,
            "report_count": archived["report_count"],
            "accepted_at_iso": iso_ms(r["accepted_ms"]),
            "receipt_at_iso": iso_ms(r["receipt_ms"]),
            "wait_ms": r["wait_ms"],
            "debug_error": debug_error,
        }

    receipt_no = storage.next_receipt_no()
    receipt_ms = now_ms()
    r = storage.insert_receipt(
        receipt_no=receipt_no,
        ticket_no=t.ticket_no,
        weight_kg=t.weight_kg,
        pid=pid,
        accepted_ms=accepted_ms,
        receipt_ms=receipt_ms,
    )
    storage.log_event(
        "receipt_issued",
        f"receipt={receipt_no} ticket={t.ticket_no} weight={t.weight_kg} wait={r['wait_ms']}ms",
    )
    return {
        "receipt_no": receipt_no,
        "ticket_no": t.ticket_no,
        "weight_kg": t.weight_kg,
        "vehicle": t.vehicle,
        "pid": pid,
        "archived": True,
        "duplicate": False,
        "idempotent_replay": False,
        "report_count": archived["report_count"],
        "accepted_at_iso": iso_ms(accepted_ms),
        "receipt_at_iso": iso_ms(receipt_ms),
        "wait_ms": r["wait_ms"],
        "debug_error": debug_error,
    }


@app.post("/api/tickets")
def post_ticket(t: TicketIn) -> JSONResponse:
    # 同步 def 会被 FastAPI/Starlette 放到 AnyIO 工作线程池（启动时把上限提到 256），
    # 阻塞在调试管道写时只占用工作线程，不会卡住事件循环，也不会饿死控制接口
    # （控制类同步端点共用同一大池；asyncio 默认执行器仅用于监控等轻任务）。
    result = ingest_ticket(t)
    return JSONResponse(result, status_code=200)


# ---------------- 页面 ----------------
@app.get("/", response_class=HTMLResponse)
async def dashboard() -> HTMLResponse:
    html_path = Path(__file__).parent / "dashboard.html"
    return HTMLResponse(html_path.read_text(encoding="utf-8"))


# ---------------- 基础观测 ----------------
@app.get("/api/health")
async def health() -> dict[str, Any]:
    return {"ok": True, "pid": os.getpid(), "service": "wb-collector", "version": config.APP_VERSION, "ts_ms": now_ms()}


@app.get("/api/status")
async def status() -> dict[str, Any]:
    tickets = storage.count_tickets()
    receipts = storage.count_receipts()
    # 排障页每秒轮询：始终走新方式尾部块读只取 1 条，避免刷新把整份日志读入。
    # 注意这里刻意不跟随旧方式开关——旧方式的整文件读取只在显式事件查询时发生。
    tail_one = await asyncio.to_thread(event_reader.query, 1, MODE_TAIL, 0)
    return {
        "pid": os.getpid(),
        "hostname": os.uname().nodename,
        "uptime_s": round(time.monotonic() - _START_MONO, 1),
        "started_at_iso": iso_ms(_START_WALL),
        "phase": session.phase,
        "counts": {
            "tickets_archived": tickets,
            "receipts_issued": receipts,
            "pending_receipts": max(0, tickets - receipts),
        },
        "debug_pipe": pipe.snapshot(),
        "scale_last_event": tail_one.events[-1] if tail_one.events else None,
        "scale_control_url": config.SCALE_CONTROL_URL,
        # 追加字段（原响应字段全部保留）：当前读取方式开关 + 最近一次事件查询统计
        "event_reader": event_reader.snapshot(),
        "server_ms": now_ms(),
    }


@app.get("/api/receipts")
async def get_receipts(limit: int = 30) -> dict[str, Any]:
    return {"receipts": storage.recent_receipts(min(limit, 200))}


@app.get("/api/tickets")
async def get_tickets(limit: int = 30) -> dict[str, Any]:
    return {"tickets": storage.recent_tickets(min(limit, 200))}


@app.get("/api/scale/events")
async def scale_events(limit: int = 50, mode: str | None = None,
                       delay_ms: int = 0) -> dict[str, Any]:
    """最近地磅事件（默认最近 50 条）。

    - ``mode`` 缺省：使用运行中可切换的读取方式开关（``/api/event-reader/mode``）；
      显式传 ``tail`` / ``legacy`` 可单次指定方式、不改开关。
    - ``delay_ms``：在读取线程内注入模拟慢查询延迟（上限 MAX_DELAY_MS 毫秒），
      用于现场对比「慢查询期间新单回执是否被拖慢」。
    - 新方式(tail)在线程中执行，不占事件循环；旧方式(legacy)保留「在事件循环上
      整文件读入」的原始行为，以真实复现日志变大后刷新拖慢回执的现象。
    """
    # 仅做参数校验，真正读取在下面按方式分流
    limit = min(max(1, limit), 500)
    delay_ms = min(max(0, int(delay_ms or 0)), MAX_DELAY_MS)
    if mode is not None and mode not in VALID_MODES:
        raise HTTPException(status_code=400,
                            detail=f"invalid mode={mode!r}, valid={list(VALID_MODES)}")
    use_mode = mode or event_reader.mode

    if use_mode == MODE_TAIL:
        # 新方式：工作线程内反向块读，慢查询也不会阻塞事件循环，
        # 新单的 HTTP 回执可以在查询返回前正常发出。
        result = await asyncio.to_thread(event_reader.query, limit, MODE_TAIL, delay_ms)
    else:
        # 旧方式：保留历史行为——同步在事件循环线程上把整份日志读入。
        # 大文件 + 慢查询期间，事件循环被占住，新单回执只能排队等待。
        result = event_reader.query(limit=limit, mode=MODE_LEGACY, delay_ms=delay_ms)

    stats = result.stats
    return {
        # 沿用原响应格式：events 仍是事件数组
        "events": result.events,
        "receipt_latency": result.receipt_latency,
        "event_reader": event_reader.snapshot(),
        "query": stats.to_dict(),
    }


# ---------------- 地磅事件读取方式开关（运行中切换，进程不重启） ----------------
@app.get("/api/event-reader/mode")
async def get_reader_mode() -> dict[str, Any]:
    return event_reader.snapshot()


@app.post("/api/event-reader/mode")
def set_reader_mode(req: ReaderModeReq) -> dict[str, Any]:
    try:
        current = event_reader.set_mode(req.mode)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    storage.log_event("event_reader_mode_switched", f"mode={current}")
    return {"ok": True, "action": "event_reader_mode_set", "event_reader": event_reader.snapshot()}


# ---------------- 调试输出控制（网页在线开关） ----------------
@app.post("/api/debug/reader/pause")
def pause_reader() -> dict[str, Any]:
    snap = pipe.pause_reader()
    session.on_reader_paused()
    return {"ok": True, "action": "reader_paused", "debug_pipe": snap, "state": session.state_dict()}


@app.post("/api/debug/reader/resume")
def resume_reader() -> dict[str, Any]:
    snap = pipe.resume_reader()
    session.on_reader_resumed()
    return {"ok": True, "action": "reader_resumed", "debug_pipe": snap}


@app.post("/api/debug/output/disable")
def disable_output() -> dict[str, Any]:
    # 关键补救动作：先冻结积压清单/T0，再直接关闭读端唤醒所有阻塞写。
    # 该端点是同步端点，运行在 AnyIO 大线程池中 —— 即使全部受理线程都卡在
    # 管道 write 上，这里仍能拿到线程执行 close()，不会发生线程池饥饿自锁。
    mark = session.on_output_disabled()
    snap = pipe.disable_output()
    storage.log_event("debug_output_disabled_via_web", json.dumps(mark, ensure_ascii=False))
    return {"ok": True, "action": "output_disabled", "mark": mark, "debug_pipe": snap, "state": session.state_dict()}


@app.post("/api/debug/output/enable")
def enable_output() -> dict[str, Any]:
    snap = pipe.enable_output()
    info = session.on_output_enabled()
    storage.log_event("debug_output_enabled_via_web", json.dumps(info, ensure_ascii=False))
    return {"ok": True, "action": "output_enabled", "reenable": info, "debug_pipe": snap}


# ---------------- 演练控制与对照 ----------------
@app.post("/api/drill/reset")
def drill_reset() -> dict[str, Any]:
    storage.reset()
    snap = pipe.reset()
    session.reset()
    return {"ok": True, "action": "reset", "debug_pipe": snap}


@app.get("/api/drill/state")
async def drill_state() -> dict[str, Any]:
    return session.state_dict()


@app.get("/api/drill/comparison")
async def drill_comparison() -> dict[str, Any]:
    return session.comparison()


@app.post("/api/drill/replay-original")
def drill_replay(req: ReplayReq) -> dict[str, Any]:
    try:
        result = session.request_scale_replay(req.ticket_no)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    return {"ok": result["ok"], "replay": result}


@app.post("/api/drill/strace")
async def drill_strace(req: StracerReq) -> dict[str, Any]:
    result = await trace_mod.capture_strace(seconds=req.seconds, pid=os.getpid())
    # 用当前卡单代次调试管道 inode 做元凶比对
    inode = (session.incident or {}).get("pipe_inode") or pipe.pipe_inode
    if result.get("available") and result.get("trace_file"):
        result["analysis"] = trace_mod.parse_trace_file(result["trace_file"])
        result["analysis"]["verdict"] = _verdict_with_debug_inode(result["analysis"], inode)
    elif result.get("trace_file") and Path(config.TRACE_DIR, result["trace_file"]).exists():
        analysis = trace_mod.parse_trace_file(result["trace_file"], debug_pipe_inode=inode)
        result["analysis"] = analysis
    return result


def _verdict_with_debug_inode(analysis: dict[str, Any], inode: int | None) -> dict[str, Any] | None:
    if not inode:
        return analysis.get("verdict")
    return trace_mod.parse_trace_file(  # 重新解析以带上精确 inode 比对
        analysis["trace_file"], debug_pipe_inode=inode
    ).get("verdict")


@app.get("/api/drill/traces")
async def drill_traces() -> dict[str, Any]:
    return {"traces": trace_mod.list_traces()}


@app.get("/api/drill/trace/analyze")
async def drill_trace_analyze(name: str, debug_inode: int | None = None) -> dict[str, Any]:
    # 优先用本次卡单代次的调试管道 inode（恢复后可能已换新管道）
    if debug_inode is None:
        debug_inode = (session.incident or {}).get("pipe_inode") or pipe.pipe_inode
    try:
        # 解析可能耗时（大日志），放到工作线程，避免阻塞事件循环
        return await asyncio.to_thread(trace_mod.parse_trace_file, name, debug_inode)
    except (FileNotFoundError, ValueError) as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc


@app.get("/api/drill/trace/raw")
async def drill_trace_raw(name: str) -> PlainTextResponse:
    try:
        p = trace_mod._safe_trace_path(name)  # noqa: SLF001
    except (FileNotFoundError, ValueError) as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    return PlainTextResponse(p.read_text(encoding="utf-8", errors="replace")[-200_000:])


@app.get("/api/drill/evidence")
async def drill_evidence() -> dict[str, Any]:
    # 轻量证据汇总：trace 清单 + 最新 fd 映射 + 当前管道状态。
    # 日志解析由 /api/drill/trace/analyze 按需在线程中执行（页面切换记录时触发）。
    traces = trace_mod.list_traces()
    fd_map_text = ""
    fd_maps = sorted(Path(config.TRACE_DIR).glob("fd-map-*.txt"), key=lambda p: p.stat().st_mtime, reverse=True)
    if fd_maps:
        fd_map_text = fd_maps[0].read_text(encoding="utf-8", errors="replace")
    return {
        "pid": os.getpid(),
        "fault_pipe_inode": (session.incident or {}).get("pipe_inode"),
        "debug_pipe": pipe.snapshot(),
        "strace_available": trace_mod.strace_available(),
        "traces": traces,
        "fd_map": fd_map_text,
    }


# ---------------- 后台监控：积压补齐判定 ----------------
@app.on_event("startup")
async def _start_monitor() -> None:
    # FastAPI 同步端点走 AnyIO 默认线程池，默认上限 40；演练有 24 个地磅并发，
    # 再留足控制端点余量，提到 256，避免卡单时控制请求排队。
    try:
        anyio.to_thread.current_default_thread_limiter().total_tokens = 256
    except Exception:  # noqa: BLE001
        pass

    async def _loop() -> None:
        while True:
            await asyncio.sleep(0.2)
            await asyncio.to_thread(session.tick)

    asyncio.create_task(_loop(), name="drill-monitor")
