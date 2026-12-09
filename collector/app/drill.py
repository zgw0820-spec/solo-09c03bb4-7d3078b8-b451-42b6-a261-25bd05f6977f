"""演练会话：记录卡单/停用/补齐/重报/恢复各时间点，生成页面对照数据。

时间线（与网页按钮、scripts/run_drill.py 调用的是同一组 API）：
  reset -> 地磅持续报送 -> pause_reader(捕获 before 基线)
  -> 管道写满、回执卡住 -> strace 实测 -> output/disable(T0)
  -> 同一 PID 的工作线程拿到 EPIPE，补齐 backlog 回执 -> phase=recovered
  -> 重报原单（归档条数不变）-> output/enable（新管道，调试恢复）
"""
from __future__ import annotations

import json
import threading
import time
import urllib.request
from typing import Any

from . import config
from .debug_pipe import DebugPipeManager
from .storage import Storage, iso_ms, now_ms


class DrillSession:
    def __init__(self, storage: Storage, pipe: DebugPipeManager):
        self.storage = storage
        self.pipe = pipe
        self._lock = threading.RLock()
        self.phase = "idle"  # idle | incident | recovered | reenabled
        self.baseline: dict[str, Any] | None = None
        self.incident: dict[str, Any] | None = None
        self.disabled_at_ms: int | None = None
        self.recovery: dict[str, Any] | None = None
        self.replay: dict[str, Any] | None = None
        self.reenable: dict[str, Any] | None = None
        self._event_ring: list[dict[str, Any]] = []

    # ---------------- 事件 ----------------
    def _push_event(self, kind: str, detail: str = "") -> dict[str, Any]:
        ev = {"ts_ms": now_ms(), "iso": iso_ms(), "kind": kind, "detail": detail}
        with self._lock:
            self._event_ring.append(ev)
            self._event_ring = self._event_ring[-80:]
        try:
            self.storage.log_event(kind, detail)
        except Exception:
            pass
        return ev

    def events(self) -> list[dict[str, Any]]:
        with self._lock:
            return list(self._event_ring)

    # ---------------- 快照 ----------------
    def _snapshot(self) -> dict[str, Any]:
        p = self.pipe.snapshot()
        return {
            "captured_at_ms": now_ms(),
            "captured_at_iso": iso_ms(),
            "pid": __import__("os").getpid(),
            "archive_count": self.storage.count_tickets(),
            "receipt_count": self.storage.count_receipts(),
            "pending_count": self.storage.count_tickets() - self.storage.count_receipts(),
            "recent_receipts": self.storage.recent_receipts(10),
            "debug": {
                "enabled": p["enabled"],
                "reader_paused": p["reader_paused"],
                "generation": p["generation"],
                "pipe_inode": p["pipe_inode"],
                "write_fd": p["write_fd"],
                "read_fd": p["read_fd"],
            },
        }

    # ---------------- 状态迁移 ----------------
    def on_reader_paused(self) -> None:
        with self._lock:
            # 每次进入卡单阶段都以当前状态作为“切换前”基线
            self.baseline = self._snapshot()
            p = self.pipe.snapshot()
            self.incident = {
                "reader_paused_at_ms": now_ms(),
                "reader_paused_at_iso": iso_ms(),
                "pipe_inode": p["pipe_inode"],
                "generation": p["generation"],
                "capacity": p["capacity"],
                "write_fd": p["write_fd"],
                "backlog": [],
                "backlog_count": 0,
                "disable": None,
            }
            self.disabled_at_ms = None
            self.recovery = None
            self.replay = None
            self.reenable = None
            self.phase = "incident"
        self._push_event("reader_paused", f"debug reader paused, pipe inode={self.incident['pipe_inode']}")

    def on_reader_resumed(self) -> None:
        self._push_event("reader_resumed", "debug reader resumed (normal drain)")

    def on_output_disabled(self) -> dict[str, Any]:
        """网页停用调试输出：在踢醒阻塞写者之前冻结积压清单与 T0。"""
        pending = self.storage.pending_tickets()
        t0 = now_ms()
        with self._lock:
            self.disabled_at_ms = t0
            if self.incident is None:
                # 允许不经过 pause 直接停用（手动操作），仍建立 incident 记录
                self.baseline = self._snapshot()
                p = self.pipe.snapshot()
                self.incident = {
                    "reader_paused_at_ms": None,
                    "pipe_inode": p["pipe_inode"],
                    "generation": p["generation"],
                    "capacity": p["capacity"],
                    "write_fd": p["write_fd"],
                    "backlog": [],
                    "backlog_count": 0,
                    "disable": None,
                }
                self.phase = "incident"
            self.incident["backlog"] = [
                {
                    "ticket_no": t["ticket_no"],
                    "weight_kg": t["weight_kg"],
                    "archived_ms": t["archived_ms"],
                    "archived_at_iso": iso_ms(t["archived_ms"]),
                }
                for t in pending
            ]
            self.incident["backlog_count"] = len(pending)
            self.incident["disable"] = {"at_ms": t0, "at_iso": iso_ms(t0), "source": "web-toggle"}
        self._push_event(
            "debug_output_disabled",
            f"T0={t0} backlog={len(pending)} pipe_inode={self.incident['pipe_inode']}",
        )
        return {"disabled_at_ms": t0, "backlog_count": len(pending)}

    def on_output_enabled(self) -> dict[str, Any]:
        p = self.pipe.snapshot()
        t = now_ms()
        with self._lock:
            self.reenable = {
                "at_ms": t,
                "at_iso": iso_ms(t),
                "generation": p["generation"],
                "pipe_inode": p["pipe_inode"],
                "write_fd": p["write_fd"],
            }
            if self.phase == "recovered":
                self.phase = "reenabled"
        self._push_event("debug_output_enabled", f"new generation={p['generation']} inode={p['pipe_inode']}")
        return self.reenable

    def reset(self) -> None:
        with self._lock:
            self.phase = "idle"
            self.baseline = None
            self.incident = None
            self.disabled_at_ms = None
            self.recovery = None
            self.replay = None
            self.reenable = None
            self._event_ring = []
        self._push_event("drill_reset", "session reset")

    # ---------------- 后台监控：补齐判定 ----------------
    def tick(self) -> None:
        """由 FastAPI 后台任务每 ~200ms 调用。"""
        try:
            with self._lock:
                if self.phase != "incident" or self.disabled_at_ms is None or self.incident is None:
                    return
                backlog_nos = [b["ticket_no"] for b in self.incident["backlog"]]
                if not backlog_nos:
                    return
                receipts = self.storage.receipts_for_tickets(backlog_nos)
                if len(receipts) < len(backlog_nos):
                    return
                if self.pipe.blocked_count() != 0:
                    return
                # 同时要求全库没有“已归档未回执”的尾单（覆盖 T0 快照后极短窗口内进入的请求）
                if self.storage.count_tickets() - self.storage.count_receipts() != 0:
                    return
                t_drain = now_ms()
                catchup_ms = max(int(r["receipt_ms"]) for r in receipts) - self.disabled_at_ms
                archive_after = self.storage.count_tickets()
                receipt_after = self.storage.count_receipts()
                flushed = []
                for r in receipts:
                    flushed.append(
                        {
                            "receipt_no": r["receipt_no"],
                            "ticket_no": r["ticket_no"],
                            "weight_kg": r["weight_kg"],
                            "pid": r["pid"],
                            "accepted_ms": r["accepted_ms"],
                            "receipt_ms": r["receipt_ms"],
                            "receipt_at_iso": iso_ms(r["receipt_ms"]),
                            "wait_ms": r["wait_ms"],
                            "duplicate": bool(r["duplicate"]),
                        }
                    )
                flushed.sort(key=lambda x: x["receipt_ms"])
                self.recovery = {
                    "recovered_at_ms": t_drain,
                    "recovered_at_iso": iso_ms(t_drain),
                    "catchup_server_ms": max(0, catchup_ms),
                    "flushed_count": len(flushed),
                    "flushed": flushed,
                    "archive_count_after": archive_after,
                    "receipt_count_after": receipt_after,
                    "new_after_recovery_count": self.storage.count_tickets_since(t_drain),
                    "pid": __import__("os").getpid(),
                }
                self.phase = "recovered"
            self._push_event(
                "backlog_drained",
                f"flushed={len(flushed)} catchup_server_ms={max(0, catchup_ms)} pid={self.recovery['pid']}",
            )
        except Exception as exc:  # 监控不能炸掉进程
            self._push_event("monitor_error", repr(exc))

    # ---------------- 重报原单（经由模拟地磅控制口发出真实 HTTP 重报） ----------------
    def request_scale_replay(self, ticket_no: str | None) -> dict[str, Any]:
        target = ticket_no
        if not target and self.incident and self.incident["backlog"]:
            target = self.incident["backlog"][0]["ticket_no"]
        if not target:
            raise ValueError("没有可重报的原单（卡单积压为空）")
        ticket_row = self.storage.get_ticket(target)
        weight = ticket_row["weight_kg"] if ticket_row else 0.0
        # 去重判据按“被重报的那个单号”的归档行数；全库总行数在重报窗口内
        # 会因地磅持续报送新单号而自然增长，不能作为去重判据。
        target_rows_before = self.storage.count_ticket_rows(target)
        archive_rows_before = self.storage.count_tickets()
        report_count_before = ticket_row["report_count"] if ticket_row else 0

        url = f"{config.SCALE_CONTROL_URL}/control/replay"
        body = json.dumps({"ticket_no": target, "weight_kg": weight}).encode()
        req = urllib.request.Request(
            url, data=body, headers={"Content-Type": "application/json"}, method="POST"
        )
        scale_ack: dict[str, Any] = {}
        try:
            with urllib.request.urlopen(req, timeout=5) as resp:
                scale_ack = json.loads(resp.read().decode() or "{}")
        except Exception as exc:
            scale_ack = {"error": f"scale control unreachable: {exc}"}

        # 等待地磅的重报 HTTP 到达采集器并被幂等处理
        final_row = self._wait_report_count(target, report_count_before + 1, timeout=15.0)
        target_rows_after = self.storage.count_ticket_rows(target)
        archive_rows_after = self.storage.count_tickets()
        receipt = self.storage.get_receipt(target)
        target_ok = (
            target_rows_before == 1
            and target_rows_after == 1
            and target_rows_after - target_rows_before == 0
            and final_row is not None
            and final_row["report_count"] >= report_count_before + 1
            and receipt is not None
        )
        result = {
            "ticket_no": target,
            "weight_kg": weight,
            "scale_ack": scale_ack,
            "target_ticket_rows_before": target_rows_before,
            "target_ticket_rows_after": target_rows_after,
            "target_rows_delta": target_rows_after - target_rows_before,
            "archive_rows_before": archive_rows_before,
            "archive_rows_after": archive_rows_after,
            "archive_rows_global_delta": archive_rows_after - archive_rows_before,
            "report_count_before": report_count_before,
            "report_count_after": final_row["report_count"] if final_row else None,
            "receipt_no": receipt["receipt_no"] if receipt else None,
            "duplicate": final_row is not None and final_row["report_count"] >= 2,
            "ok": target_ok,
            "at_ms": now_ms(),
        }
        with self._lock:
            self.replay = result
        self._push_event(
            "replay_original",
            f"ticket={target} target_rows_delta={result['target_rows_delta']} "
            f"global_delta={result['archive_rows_global_delta']} "
            f"report_count={result['report_count_after']} receipt={result['receipt_no']}",
        )
        return result

    def _wait_report_count(self, ticket_no: str, expected: int, timeout: float) -> dict[str, Any] | None:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            row = self.storage.get_ticket(ticket_no)
            if row is not None and row["report_count"] >= expected:
                return row
            time.sleep(0.15)
        return self.storage.get_ticket(ticket_no)

    # ---------------- 给页面/脚本的对照数据 ----------------
    def state_dict(self) -> dict[str, Any]:
        with self._lock:
            return {
                "phase": self.phase,
                "pid": __import__("os").getpid(),
                "server_ms": now_ms(),
                "baseline": self.baseline,
                "incident": self.incident,
                "disabled_at_ms": self.disabled_at_ms,
                "recovery": self.recovery,
                "replay": self.replay,
                "reenable": self.reenable,
                "events": self.events(),
            }

    def comparison(self) -> dict[str, Any]:
        s = self.state_dict()
        base_pid = (self.baseline or {}).get("pid")
        after_pid = (self.recovery or {}).get("pid") or s["pid"]
        verdict = {
            "same_pid": base_pid is not None and base_pid == after_pid,
            "backlog_flushed": bool(self.recovery and self.recovery["flushed_count"] > 0),
            "replay_single_archive": bool(
                self.replay and self.replay.get("target_rows_delta") == 0 and self.replay["ok"]
            ),
            "debug_reenabled": bool(self.reenable),
        }
        verdict["all_pass"] = all(verdict.values())
        return {"state": s, "verdict": verdict}
