#!/usr/bin/env python3
"""卡单 -> strace -> 网页停用调试输出 -> 补齐回执 -> 重跑去重 -> 恢复调试 的端到端演练驱动器。

只依赖 Python 标准库，既能在 `docker compose --profile drill run --rm drill` 里跑
（通过 collector 的 /api/drill/strace 用容器内 strace 取证），也能在本机直跑
（配合 scripts/native_run.sh，采集器由外部 strace 包装，--external-trace 指向其日志）。

产出：
  <report-dir>/drill-report-<ts>.md      人读报告（含实测数字与 strace 证据）
  <report-dir>/drill-result-<ts>.json    全量结构化结果
  <report-dir>/artifacts/                strace 原始日志、fd 映射、关键快照
"""
from __future__ import annotations

import argparse
import json
import shutil
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timezone
from pathlib import Path


# ---------------- HTTP 工具 ----------------
def http(method: str, url: str, payload=None, timeout: float = 30.0):
    data = None
    headers = {}
    if payload is not None:
        data = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            raw = r.read().decode("utf-8", "replace")
            try:
                return r.status, json.loads(raw) if raw else {}
            except json.JSONDecodeError:
                return r.status, {"raw": raw}
    except urllib.error.HTTPError as e:
        raw = e.read().decode("utf-8", "replace")
        try:
            body = json.loads(raw)
        except json.JSONDecodeError:
            body = {"raw": raw}
        return e.code, body


def wait_health(base: str, timeout: float = 90.0) -> dict:
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        try:
            st, body = http("GET", base + "/api/health", timeout=5)
            if st == 200 and body.get("ok"):
                return body
        except Exception as exc:  # noqa: BLE001
            last = exc
        time.sleep(0.5)
    raise RuntimeError(f"collector health not ready: {last}")


def poll_until(predicate, timeout: float, interval: float = 0.2, label: str = "condition"):
    deadline = time.monotonic() + timeout
    last_val = None
    while time.monotonic() < deadline:
        last_val = predicate()
        if last_val:
            return last_val
        time.sleep(interval)
    raise TimeoutError(f"等待超时: {label} (last={last_val!r})")


def iso_now() -> str:
    return datetime.now(tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


class Drill:
    def __init__(self, args):
        self.args = args
        self.base = args.base_url.rstrip("/")
        self.scale_ctrl = args.scale_control_url.rstrip("/")
        self.data_dir = Path(args.data_dir)
        self.report_dir = Path(args.report_dir)
        self.art = self.report_dir / "artifacts"
        self.art.mkdir(parents=True, exist_ok=True)
        ts = time.strftime("%Y%m%d-%H%M%S")
        self.ts = ts
        self.checks: list[dict] = []
        self.timeline: list[dict] = []
        self.result: dict = {"started_at": iso_now(), "base_url": self.base, "checks": self.checks, "timeline": self.timeline}
        self.cap_thread_result: dict = {}

    def log_step(self, name: str, **extra):
        rec = {"t": round(time.monotonic() - self.t0_mono, 3) if hasattr(self, "t0_mono") else 0,
               "wall": iso_now(), "step": name, **extra}
        self.timeline.append(rec)
        print(f"[drill +{rec['t']:7.3f}s] {name} {extra if extra else ''}", flush=True)

    def check(self, name: str, ok: bool, detail: str = ""):
        self.checks.append({"name": name, "ok": bool(ok), "detail": detail})
        print(f"[check] {'PASS' if ok else 'FAIL'} - {name} :: {detail}", flush=True)

    def api(self, method, path, payload=None, timeout=30.0):
        st, body = http(method, self.base + path, payload, timeout=timeout)
        if st >= 400:
            raise RuntimeError(f"{method} {path} -> HTTP {st}: {json.dumps(body, ensure_ascii=False)[:500]}")
        return body

    # ---------------- 主流程 ----------------
    def run(self) -> int:
        self.t0_mono = time.monotonic()
        print(f"=== 过磅采集卡单/恢复演练 {self.ts} ===", flush=True)

        health = wait_health(self.base)
        self.log_step("health_ok", pid=health.get("pid"))
        self.result["collector_pid_at_start"] = health.get("pid")

        # 1) 重置，保证对照干净
        self.api("POST", "/api/drill/reset", {})
        self.log_step("reset")
        time.sleep(2.5)  # 让地磅持续报送若干新单

        st0 = self.api("GET", "/api/status")
        self.check("地磅已持续报送（归档条数>5）", st0["counts"]["tickets_archived"] > 5,
                   f"tickets={st0['counts']['tickets_archived']}")
        pid_before = st0["pid"]

        # 地磅控制口计数（地磅视角）
        try:
            _, scale_state = http("GET", self.scale_ctrl + "/control/state", timeout=5)
            self.result["scale_state_before"] = scale_state
            self.log_step("scale_state", stats=scale_state.get("stats"))
        except Exception as exc:  # noqa: BLE001
            self.result["scale_state_before_error"] = repr(exc)
            self.log_step("scale_state_unreachable", err=repr(exc))

        # 2) 暂停调试读端
        self.api("POST", "/api/debug/reader/pause", {})
        t_pause = time.monotonic()
        self.log_step("reader_paused")

        # 3) 等待管道写满、出现阻塞写与积压
        stuck = poll_until(
            lambda: (lambda s: s if s["debug_pipe"]["blocked_count"] >= 4
                     and s["counts"]["pending_receipts"] >= 4 else None)(self.api("GET", "/api/status")),
            timeout=40, interval=0.25, label="管道写满/阻塞写>=4/积压>=4",
        )
        t_full = time.monotonic()
        self.result["stuck_status"] = stuck
        self.log_step("pipe_full_and_stuck",
                      blocked=stuck["debug_pipe"]["blocked_count"],
                      pending=stuck["counts"]["pending_receipts"],
                      inode=stuck["debug_pipe"]["pipe_inode"],
                      queued=stuck["debug_pipe"]["queued_bytes"],
                      fill_seconds=round(t_full - t_pause, 2))
        self.check("调试管道确实写满并出现阻塞 write",
                   stuck["debug_pipe"]["blocked_count"] >= 4 and stuck["debug_pipe"]["queued_bytes"] is not None
                   and stuck["debug_pipe"]["queued_bytes"] >= stuck["debug_pipe"]["capacity"] * 0.9,
                   f"blocked={stuck['debug_pipe']['blocked_count']} queued={stuck['debug_pipe']['queued_bytes']}/{stuck['debug_pipe']['capacity']}")

        # 保存卡单快照
        (self.art / "stuck-status.json").write_text(json.dumps(stuck, ensure_ascii=False, indent=2), encoding="utf-8")

        # 4) 启动 strace 采集（后台线程调用页面同一个 API；compose 内用容器 strace -p1）
        trace_seconds = int(self.args.strace_seconds)
        cap_thread = threading.Thread(target=self._capture_strace, args=(trace_seconds,), name="strace-capture")
        cap_thread.start()
        self.log_step("strace_capture_started", seconds=trace_seconds)

        # 给 strace 一段“纯卡单”窗口（外部 strace 从进程启动就在记录，这里仅用于时序）
        time.sleep(max(4.0, trace_seconds - 10))
        stuck_samples = []
        for _ in range(4):
            s = self.api("GET", "/api/status")
            stuck_samples.append({"mono_offset": round(time.monotonic() - self.t0_mono, 3),
                                 "blocked": s["debug_pipe"]["blocked_count"],
                                 "pending": s["counts"]["pending_receipts"],
                                 "oldest_block_ms": s["debug_pipe"]["oldest_block_ms"],
                                 "archive": s["counts"]["tickets_archived"],
                                 "receipts": s["counts"]["receipts_issued"]})
            time.sleep(0.5)
        (self.art / "stuck-samples.json").write_text(json.dumps(stuck_samples, ensure_ascii=False, indent=2), encoding="utf-8")
        self.result["stuck_samples"] = stuck_samples

        # 5) 网页停用调试输出（T0）——与点击页面按钮完全相同的 API
        t_disable_mono = time.monotonic()
        dis = self.api("POST", "/api/debug/output/disable", {})
        t0_server_ms = dis["mark"]["disabled_at_ms"]
        backlog_n = dis["mark"]["backlog_count"]
        self.result["disable"] = {"client_mono": t_disable_mono, "server": dis["mark"], "debug_pipe": dis["debug_pipe"]}
        self.log_step("web_disable_debug_output", T0_server_ms=t0_server_ms, backlog=backlog_n,
                      read_end_closed=dis["debug_pipe"].get("read_end_closed"))
        self.check("停用瞬间冻结到积压清单", backlog_n >= 4, f"backlog={backlog_n}")

        # 6) 等待原进程补齐积压（会话监控自动判定）
        def recovered():
            st = self.api("GET", "/api/drill/state")
            if st.get("phase") == "recovered" and st.get("recovery"):
                return st
            return None
        rec_state = poll_until(recovered, timeout=30, interval=0.15, label="phase=recovered")
        t_drain_mono = time.monotonic()
        rec = rec_state["recovery"]
        observed_ms = round((t_drain_mono - t_disable_mono) * 1000, 1)
        self.result["recovery_observed_client_ms"] = observed_ms
        self.result["recovery"] = rec
        self.log_step("backlog_drained", flushed=rec["flushed_count"],
                      catchup_server_ms=rec["catchup_server_ms"], observed_client_ms=observed_ms,
                      same_pid=rec["pid"] == pid_before)
        self.check("积压回执全部补回", rec["flushed_count"] == backlog_n and rec["flushed_count"] > 0,
                   f"frozen={backlog_n} flushed={rec['flushed_count']}")
        self.check("补齐耗时为亚秒~秒级（<10s）", 0 <= rec["catchup_server_ms"] < 10000,
                   f"server={rec['catchup_server_ms']}ms client_observed={observed_ms}ms")
        self.check("补齐由同一 PID 原进程完成（未重启）", rec["pid"] == pid_before,
                   f"before_pid={pid_before} after_pid={rec['pid']}")

        # 等待地磅侧把回执事件落 JSONL
        time.sleep(2.5)

        # 7) 重报卡单原单（经模拟地磅控制口 -> 真实 HTTP 重报）
        target = rec["flushed"][0]["ticket_no"]
        target_weight = rec["flushed"][0]["weight_kg"]
        rep = self.api("POST", "/api/drill/replay-original", {"ticket_no": target}, timeout=30)["replay"]
        self.result["replay_via_scale"] = rep
        self.log_step("replay_original_via_scale", ticket=target,
                       target_rows_delta=rep["target_rows_delta"],
                       global_delta=rep["archive_rows_global_delta"],
                       report_count=rep["report_count_after"], receipt=rep["receipt_no"])
        self.check("重报原单后该单号归档仍只有一条（主键幂等）",
                   rep["target_ticket_rows_before"] == 1 and rep["target_ticket_rows_after"] == 1
                   and rep["target_rows_delta"] == 0 and rep["ok"],
                   f"target_rows {rep['target_ticket_rows_before']}->{rep['target_ticket_rows_after']} "
                   f"(Δ={rep['target_rows_delta']})；全库行数 {rep['archive_rows_before']}->"
                   f"{rep['archive_rows_after']}（窗口内地磅新报单号，全局 Δ={rep['archive_rows_global_delta']}）；"
                   f"report_count={rep['report_count_before']}->{rep['report_count_after']}")
        orig_receipt = next((r["receipt_no"] for r in rec["flushed"] if r["ticket_no"] == target), None)
        self.check("重报幂等返回原回执单号", rep["receipt_no"] == orig_receipt,
                   f"orig={orig_receipt} replay={rep['receipt_no']}")

        # 7b) 演练驱动器自身再直接重报一次同一原单（独立 HTTP 交叉验证）
        st_direct, direct = http("POST", self.base + "/api/tickets",
                                 {"ticket_no": target, "weight_kg": target_weight}, timeout=15)
        self.result["replay_direct_crosscheck"] = {"status": st_direct, **direct}
        self.check("直接重报同样幂等（duplicate=true 且回执不变）",
                   st_direct == 200 and direct.get("duplicate") is True and direct.get("receipt_no") == orig_receipt,
                   f"status={st_direct} receipt={direct.get('receipt_no')} dup={direct.get('duplicate')}")

        # 8) 恢复后重新启用调试输出
        c_before = self.api("GET", "/api/status")["counts"]["tickets_archived"]
        en = self.api("POST", "/api/debug/output/enable", {})
        self.result["reenable"] = en
        self.log_step("debug_output_reenabled", generation=en["debug_pipe"]["generation"],
                      inode=en["debug_pipe"]["pipe_inode"])
        en_status = poll_until(
            lambda: (lambda s: s if s["debug_pipe"]["enabled"] and s["debug_pipe"]["bytes_read"] > 0
                     and not s["debug_pipe"]["reader_paused"] else None)(self.api("GET", "/api/status")),
            timeout=15, interval=0.3, label="新调试管道读线程恢复消费",
        )
        time.sleep(3.0)
        c_after = self.api("GET", "/api/status")["counts"]["tickets_archived"]
        self.result["post_reenable_status"] = en_status
        self.check("重新启用后新调试管道有数据流（bytes_read>0）", en_status["debug_pipe"]["bytes_read"] > 0,
                   f"gen={en_status['debug_pipe']['generation']} read={en_status['debug_pipe']['bytes_read']}B")
        self.check("恢复后继续受理新单（归档条数增长）", c_after > c_before,
                   f"archive {c_before} -> {c_after}")

        # 9) 等 strace 采集线程收尾
        cap_thread.join(timeout=trace_seconds + 25)
        self.result["strace_capture"] = self.cap_thread_result

        # 10) 证据收集：优先用 API 解析最新 trace；本机外部 trace 也在 data/traces
        evidence = self._collect_evidence()
        self.result["evidence"] = evidence

        # 11) 地磅视角交叉核对
        scale_cross = self._scale_crosscheck(rec, t0_server_ms)
        self.result["scale_crosscheck"] = scale_cross

        # 11b) 全部切换完成后再取对照快照（含重报、重新启用），供报告/页面一致展示
        cmp = self.api("GET", "/api/drill/comparison")
        self.result["comparison"] = cmp

        # 12) 生成报告
        report_md = self._write_report(cmp, evidence, scale_cross, observed_ms)
        result_json = self.report_dir / f"drill-result-{self.ts}.json"
        result_json.write_text(json.dumps(self.result, ensure_ascii=False, indent=2, default=str), encoding="utf-8")
        print(f"\n=== 报告: {report_md} ===", flush=True)
        print(f"=== 结构化结果: {result_json} ===", flush=True)

        failed = [c for c in self.checks if not c["ok"]]
        print(f"\n检查 {len(self.checks) - len(failed)}/{len(self.checks)} 通过", flush=True)
        if failed:
            for c in failed:
                print(f"  FAIL: {c['name']} :: {c['detail']}", flush=True)
            return 1
        print("演练全部通过 ✅", flush=True)
        return 0

    # ---------------- strace ----------------
    def _capture_strace(self, seconds: int) -> None:
        try:
            st, body = http("POST", self.base + "/api/drill/strace", {"seconds": seconds},
                            timeout=seconds + 40)
            self.cap_thread_result = {"http_status": st, "body": body}
        except Exception as exc:  # noqa: BLE001
            self.cap_thread_result = {"error": repr(exc)}

    def _incident_inode(self) -> int | None:
        try:
            st = self.api("GET", "/api/drill/state", timeout=10)
            return (st.get("incident") or {}).get("pipe_inode")
        except Exception:  # noqa: BLE001
            return None

    def _parse_trace_local(self, trace_path: Path, inode: int | None) -> dict | None:
        """在演练驱动器进程内解析 trace（独立于被 strace 跟踪的采集器，
        不会产生“解析自己的 strace 日志”的反馈膨胀）。"""
        try:
            collector_dir = Path(__file__).resolve().parents[1] / "collector"
            if str(collector_dir) not in sys.path:
                sys.path.insert(0, str(collector_dir))
            from app.trace import parse_trace  # type: ignore

            return parse_trace(trace_path, debug_pipe_inode=inode)
        except Exception as exc:  # noqa: BLE001
            return {"error": f"local parse failed: {exc!r}"}

    def _collect_evidence(self) -> dict:
        ev: dict = {}
        inode = self._incident_inode()
        ev["incident_pipe_inode"] = inode

        cap_body = self.cap_thread_result.get("body") or {}
        trace_name = cap_body.get("trace_file") if cap_body.get("available") else None
        ev["in_app_strace_available"] = bool(cap_body.get("available"))

        # 选择本次证据日志：compose 下用采集器内限时 strace 生成的 bounded 记录；
        # 本机直跑用 native_run.sh 的外部 strace 全量记录（data/traces 下最新 .log）。
        trace_path: Path | None = None
        if trace_name and (self.data_dir / "traces" / trace_name).exists():
            trace_path = self.data_dir / "traces" / trace_name
        else:
            logs = sorted((self.data_dir / "traces").glob("*.log"),
                          key=lambda p: p.stat().st_mtime, reverse=True)
            if logs:
                trace_path = logs[0]
                trace_name = trace_path.name
        ev["selected_trace"] = trace_name

        if trace_path is not None:
            # compose 的 in-app 采集响应里已带服务端解析结果（bounded 文件）
            if cap_body.get("available") and cap_body.get("analysis"):
                ev["analysis"] = cap_body["analysis"]
                ev["analysis_source"] = "collector-capture-response"
            else:
                analysis = self._parse_trace_local(trace_path, inode)
                if analysis is not None:
                    ev["analysis"] = analysis
                    ev["analysis_source"] = "drill-local-parser"
            # 归档原始日志与 fd 映射到报告 artifacts
            try:
                dst = self.art / trace_path.name
                if dst != trace_path:
                    shutil.copy2(trace_path, dst)
                ev["trace_artifact"] = str(dst.relative_to(self.report_dir))
            except OSError as exc:
                ev["copy_error"] = repr(exc)
            for fm in sorted((self.data_dir / "traces").glob("fd-map-*.txt"),
                             key=lambda p: p.stat().st_mtime, reverse=True)[:1]:
                shutil.copy2(fm, self.art / fm.name)
                ev["fd_map_file"] = fm.name
        return ev

    def _scale_crosscheck(self, rec: dict, t0_server_ms: int) -> dict:
        path = self.data_dir / "scale-events.jsonl"
        if not path.exists():
            return {"available": False, "reason": f"{path} 不存在（drill 容器需挂载 ./data）"}
        events = []
        for line in path.read_text(encoding="utf-8", errors="replace").splitlines():
            try:
                events.append(json.loads(line))
            except json.JSONDecodeError:
                pass
        backlog_nos = {r["ticket_no"] for r in rec["flushed"]}
        # 补齐洪峰：地磅为这批积压单收到的原始回执（kind=receipt）；
        # 重报产生的 replay_receipt 发生在更晚的核验阶段，不计入补齐耗时。
        burst_events = [e for e in events if e.get("kind") == "receipt"
                        and e.get("ticket_no") in backlog_nos]
        replay_events = [e for e in events if e.get("kind") == "replay_receipt"]
        arrival = []
        for e in burst_events:
            arrival.append({"ticket_no": e["ticket_no"], "receipt_no": e.get("receipt_no"),
                            "ts_ms": e.get("ts_ms"), "latency_ms": e.get("latency_ms"),
                            "duplicate": e.get("duplicate", False)})
        t_arrive_last = max((a["ts_ms"] for a in arrival if a.get("ts_ms")), default=None)
        t_arrive_first = min((a["ts_ms"] for a in arrival if a.get("ts_ms")), default=None)
        return {
            "available": True,
            "burst_receipt_events": len(arrival),
            "distinct_tickets": len({a["ticket_no"] for a in arrival}),
            "replay_receipt_events": len(replay_events),
            "first_burst_arrival_minus_t0_ms": (t_arrive_first - t0_server_ms) if t_arrive_first else None,
            "last_burst_arrival_minus_t0_ms": (t_arrive_last - t0_server_ms) if t_arrive_last else None,
            "last_arrival_minus_t0_ms": (t_arrive_last - t0_server_ms) if t_arrive_last else None,
            "arrival_sample": arrival[:8] + arrival[-4:],
            "total_events_tail": len(events),
        }

    # ---------------- 报告 ----------------
    def _write_report(self, cmp: dict, evidence: dict, scale_cross: dict, observed_ms: float) -> Path:
        s = cmp["state"]
        b = s.get("baseline") or {}
        inc = s.get("incident") or {}
        rec = s.get("recovery") or {}
        rep = s.get("replay") or {}
        en = s.get("reenable") or {}
        an = evidence.get("analysis") or {}
        verdict = an.get("verdict") or {}

        L = []
        L.append(f"# 过磅采集管道卡单与恢复演练报告（{self.ts}）\n")
        L.append(f"- 生成时间：{iso_now()}")
        L.append(f"- 目标：`{self.base}`")
        L.append(f"- 演练驱动器：`scripts/run_drill.py`（与网页按钮同一组 API）")
        L.append(f"- 结论：**{'全部检查通过 ✅' if all(c['ok'] for c in self.checks) else '存在失败项 ❌'}**\n")

        L.append("## 1. 时间线（实测）\n")
        L.append("| 相对(s) | 事件 | 关键数据 |")
        L.append("|---:|---|---|")
        for e in self.timeline:
            extra = {k: v for k, v in e.items() if k not in ("t", "wall", "step")}
            L.append(f"| {e['t']} | {e['step']} | `{json.dumps(extra, ensure_ascii=False, default=str)[:220]}` |")
        L.append("")

        L.append("## 2. 切换前后对照（PID / 回执单号 / 归档条数）\n")
        L.append("| 维度 | 切换前（暂停读端基线） | 切换后（停用调试输出补齐） |")
        L.append("|---|---|---|")
        L.append(f"| 采集器 PID | `{b.get('pid')}` | `{rec.get('pid') or s.get('pid')}` "
                 f"{'（同一进程）' if b.get('pid') == (rec.get('pid') or s.get('pid')) else '（PID 不同！）'} |")
        L.append(f"| 调试输出 | enabled={ (b.get('debug') or {}).get('enabled') }, reader_paused={(b.get('debug') or {}).get('reader_paused')}, "
                 f"gen{(b.get('debug') or {}).get('generation')}, inode=`{(b.get('debug') or {}).get('pipe_inode')}` | "
                 f"停用后补齐 → 重新启用 gen{en.get('generation')} inode=`{en.get('pipe_inode')}` |")
        L.append(f"| 实际归档条数 | **{b.get('archive_count')}** | **{rec.get('archive_count_after')}** |")
        L.append(f"| 回执条数 | {b.get('receipt_count')} | {rec.get('receipt_count_after')} |")
        L.append(f"| 积压回执 | — | 冻结 {inc.get('backlog_count')} 张，补回 **{rec.get('flushed_count')}** 张 |")
        L.append(f"| 补齐耗时 | — | 服务端时间差 **{rec.get('catchup_server_ms')} ms**；驱动器轮询观测 **{observed_ms} ms** |")
        L.append(f"| 恢复后新归档 | — | {rec.get('new_after_recovery_count')} 张 |\n")

        L.append("### 2.1 切换前最近回执单号（基线）\n")
        for r in (b.get("recent_receipts") or [])[-10:]:
            L.append(f"- `{r['receipt_no']}` ← 过磅单 `{r['ticket_no']}`，重量 {r['weight_kg']} kg，wait {r['wait_ms']} ms")
        L.append("")
        L.append("### 2.2 停用后补回的积压回执单号\n")
        for r in rec.get("flushed", []):
            L.append(f"- `{r['receipt_no']}` ← 过磅单 `{r['ticket_no']}`，重量 {r['weight_kg']} kg，"
                      f"该回执等待 **{r['wait_ms']} ms**（卡单时长），PID {r['pid']}")
        L.append("")

        L.append("## 3. 重报原单去重核验\n")
        if rep:
            L.append(f"- 原单：`{rep.get('ticket_no')}`（取自积压清单第一张）")
            L.append(f"- 重报链路：模拟地磅控制口 `{self.scale_ctrl}/control/replay` → 地磅工作线程 → `POST {self.base}/api/tickets`")
            L.append(f"- **该单号在归档表中的行数：重报前 {rep.get('target_ticket_rows_before')} → 重报后 "
                     f"{rep.get('target_ticket_rows_after')}（Δ={rep.get('target_rows_delta')}，主键 `ticket_no` 保证只留一条）**")
            L.append(f"- 该单号报送次数 report_count：{rep.get('report_count_before')} → {rep.get('report_count_after')}")
            L.append(f"- 全库归档总行数（对照，含地磅在重报窗口内新报的其他单）："
                     f"{rep.get('archive_rows_before')} → {rep.get('archive_rows_after')}，"
                     f"全局 Δ={rep.get('archive_rows_global_delta')}（均为新单号，不影响原单去重结论）")
            L.append(f"- 返回回执：`{rep.get('receipt_no')}`（与首次回执一致，幂等）")
            dc = self.result.get("replay_direct_crosscheck", {})
            L.append(f"- 驱动器直接重报交叉验证：HTTP {dc.get('status')}，duplicate={dc.get('duplicate')}，"
                     f"receipt={dc.get('receipt_no')}\n")
        else:
            L.append("（未执行重报）\n")

        L.append("## 4. strace 实测：拖住回执的管道\n")
        if verdict:
            L.append(f"- 结论：**{verdict.get('conclusion')}**")
            L.append(f"- 元凶管道 inode：`pipe:[{verdict.get('culprit_pipe_inode')}]`，"
                     f"与调试管道比对一致：{verdict.get('matches_debug_pipe')}")
            L.append(f"- 统计：write 调用 {verdict.get('write_calls')}，长阻塞/慢写 {verdict.get('blocked_or_slow_calls')}，"
                     f"EPIPE {verdict.get('epipe_calls')}，最大单次耗时 {verdict.get('max_block_duration_s')} s")
        else:
            L.append(f"- 未能从 `{evidence.get('selected_trace')}` 解析出管道阻塞证据：`{an.get('error') or '无匹配样本'}`")
        L.append(f"- 原始记录：`reports/artifacts/{evidence.get('selected_trace')}`（若有）")
        L.append("\n关键实测行（strace -f -tt -T -yy -s 512）：\n")
        L.append("```")
        for smp in (an.get("key_samples") or [])[:12]:
            L.append(f"{smp.get('clock')} {smp.get('tid')} {smp.get('call')} fd={smp.get('fd')} -> {smp.get('target')} "
                     f"=> {smp.get('ret')} <{smp.get('duration_s')}s>")
            if smp.get("data_head"):
                L.append(f"    data: {smp['data_head']}")
        L.append("```\n")
        fd_api = ""
        fd_maps = sorted((self.data_dir / "traces").glob("fd-map-*.txt"),
                         key=lambda p: p.stat().st_mtime, reverse=True)
        if fd_maps:
            fd_api = fd_maps[0].read_text(encoding="utf-8", errors="replace")
        if fd_api:
            L.append("### 4.1 /proc/self/fd 映射（采集器）\n```")
            L.append(fd_api[:4000])
            L.append("```\n")

        L.append("## 5. 地磅视角交叉核对\n")
        if scale_cross.get("available"):
            L.append(f"- scale-events.jsonl 中补齐洪峰（kind=receipt）覆盖积压单号："
                     f"{scale_cross['burst_receipt_events']} 条回执、{scale_cross['distinct_tickets']} 张单")
            L.append(f"- 地磅收到首批/末批积压回执相对采集器 T0："
                     f"+{scale_cross.get('first_burst_arrival_minus_t0_ms')} ms / "
                     f"+{scale_cross.get('last_burst_arrival_minus_t0_ms')} ms（与采集器服务端补齐耗时同量级）")
            L.append(f"- 重报阶段地磅另收到 replay_receipt 事件 {scale_cross.get('replay_receipt_events')} 条")
        else:
            L.append(f"- {scale_cross.get('reason')}")
        ss = self.result.get("scale_state_before") or {}
        if ss:
            L.append(f"- 地磅控制口计数（演练前）：`{json.dumps(ss.get('stats'), ensure_ascii=False)}`，队列 {ss.get('queue_size')}\n")

        L.append("## 6. 检查项\n")
        L.append("| 检查 | 结果 | 实测细节 |")
        L.append("|---|---|---|")
        for c in self.checks:
            L.append(f"| {c['name']} | {'✅ PASS' if c['ok'] else '❌ FAIL'} | {c['detail']} |")
        L.append("")
        L.append("## 7. 复现方式\n")
        L.append("```bash")
        L.append("# 方式 A：Docker Compose（推荐交付形态）")
        L.append("docker compose up -d --build")
        L.append("# 浏览器打开 http://localhost:8000 手动点按钮，或：")
        L.append("docker compose --profile drill run --rm drill")
        L.append("")
        L.append("# 方式 B：本机无 Docker 时（同一套代码 + 外部 strace 包装）")
        L.append("bash scripts/native_run.sh")
        L.append("```")
        md = self.report_dir / f"drill-report-{self.ts}.md"
        md.write_text("\n".join(L), encoding="utf-8")
        return md


def main() -> int:
    ap = argparse.ArgumentParser(description="过磅采集卡单/恢复端到端演练")
    ap.add_argument("--base-url", default="http://127.0.0.1:8000")
    ap.add_argument("--scale-control-url", default="http://127.0.0.1:8081")
    ap.add_argument("--data-dir", default="/workspace/data")
    ap.add_argument("--report-dir", default="/workspace/reports")
    ap.add_argument("--strace-seconds", type=int, default=16)
    args = ap.parse_args()
    return Drill(args).run()


if __name__ == "__main__":
    sys.exit(main())
