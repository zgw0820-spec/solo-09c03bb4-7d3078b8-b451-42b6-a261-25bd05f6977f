"""strace 实测记录采集与解析。

采集（容器内由排障页/演练脚本触发）：
  timeout <sec> strace -f -tt -T -yy -s 512 -p <collector_pid> -o <trace.log>
  - -f 跟踪所有工作线程；-yy 把 fd 解码成 pipe:[inode] / TCP:[...]；
  - -tt 绝对时间戳；-T 每次系统调用耗时（卡单的 write 会带上秒级耗时或 EPIPE）。

本机直跑验证时，采集器本身由 strace 作为父进程启动，全量记录直接落到
DATA_DIR/traces/native-strace.log，解析器同样适用。

注意：长时间阻塞的系统调用在 strace 日志里可能是两行：
  <tid> <clock> write(7<pipe:[ino]>, "DBG ...", 113 <unfinished ...>
  <tid> <clock> <... write resumed>) = -1 EPIPE (Broken pipe) <6.256>
解析器会按 TID 把“未完成入口”与“续行返回”合并成一条证据。
"""
from __future__ import annotations

import asyncio
import os
import re
import shutil
import time
from pathlib import Path
from typing import Any

from . import config

# 完整单行：  TID CLOCK call(args) = ret [ <dur> ]
_LINE_RE = re.compile(
    r"^(?P<tid>\d+)\s+(?P<clock>\d\d:\d\d:\d\d\.\d+)\s+"
    r"(?P<call>write|read|sendto|recvfrom|close|openat|fcntl)\("
    r"(?P<args>.*)\)\s*=\s*(?P<ret>.+?)"
    r"(?:\s+<(?P<dur>[\d.]+)>)?\s*$"
)
# 未完成入口：TID CLOCK call(args <unfinished ...>  （strace 在此处省略闭合括号）
_UNFINISHED_RE = re.compile(
    r"^(?P<tid>\d+)\s+(?P<clock>\d\d:\d\d:\d\d\.\d+)\s+"
    r"(?P<call>write|read|sendto|recvfrom|close|openat|fcntl)\("
    r"(?P<args>.*?)\s*<unfinished \.\.\.>\s*$"
)
# 续行返回：TID CLOCK <... call resumed>) = ret [ <dur> ]
_RESUMED_RE = re.compile(
    r"^(?P<tid>\d+)\s+(?P<clock>\d\d:\d\d:\d\d\.\d+)\s+"
    r"<\.\.\. (?P<call>write|read|sendto|recvfrom|close|openat|fcntl) resumed>\)\s*=\s*"
    r"(?P<ret>.+?)(?:\s+<(?P<dur>[\d.]+)>)?\s*$"
)
_PIPE_FD_RE = re.compile(r"(?P<fd>\d+)<pipe:\[(?P<inode>\d+)\]>")
_SOCK_FD_RE = re.compile(r"(?P<fd>\d+)<(?:socket|TCP|UNIX-STREAM):")
_WRITE_DATA_RE = re.compile(r"^(?P<fd>\d+)(?:<(?P<info>[^>]+)>)?,\s*\"(?P<data>(?:\\.|[^\"\\])*)\"")
_WRITE_LEN_RE = re.compile(r",\s*(?P<len>\d+)\s*$")


def strace_available() -> bool:
    return shutil.which("strace") is not None


def trace_path_for(ts: str) -> Path:
    return Path(config.TRACE_DIR) / f"stuck-{ts}.log"


def fd_map_path_for(ts: str) -> Path:
    return Path(config.TRACE_DIR) / f"fd-map-{ts}.txt"


def snapshot_fd_map(ts: str) -> str:
    """保存采集器 /proc/self/fd 映射，用于把 fd 号与 pipe inode 对应起来。"""
    lines = [f"# /proc/self/fd snapshot at {time.time():.3f} pid={os.getpid()}"]
    fd_dir = Path(f"/proc/{os.getpid()}/fd")
    try:
        for entry in sorted(fd_dir.iterdir(), key=lambda p: int(p.name) if p.name.isdigit() else 9999):
            try:
                target = os.readlink(entry)
            except OSError as exc:
                target = f"<readlink error: {exc}>"
            lines.append(f"{entry.name:>4} -> {target}")
    except OSError as exc:
        lines.append(f"# cannot read fd dir: {exc}")
    text = "\n".join(lines) + "\n"
    p = fd_map_path_for(ts)
    p.write_text(text, encoding="utf-8")
    return text


async def capture_strace(seconds: int | None = None, pid: int | None = None) -> dict[str, Any]:
    """对采集器进程做一次限时 strace 采集。返回文件路径与可用性。"""
    seconds = seconds or config.STRACE_SECONDS
    ts = time.strftime("%Y%m%d-%H%M%S")
    out = trace_path_for(ts)
    fd_map = snapshot_fd_map(ts)
    if not strace_available():
        return {
            "available": False,
            "trace_file": out.name,
            "fd_map": fd_map_path_for(ts).name,
            "reason": "strace 不在 PATH 中（Docker 镜像内已安装；本机直跑请用 scripts/native_run.sh 外部 strace 包装）",
            "fd_map_text": fd_map,
        }
    target_pid = pid or os.getpid()
    cmd = [
        "timeout", str(seconds), "strace", "-f", "-tt", "-T", "-yy", "-s", "512",
        "-e", "trace=write,read,sendto,recvfrom,close",
        "-p", str(target_pid), "-o", str(out),
    ]
    proc = await asyncio.create_subprocess_exec(*cmd, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE)
    try:
        _, err = await asyncio.wait_for(proc.communicate(), timeout=seconds + 20)
    except asyncio.TimeoutError:
        proc.kill()
        _, err = await proc.communicate()
    rc = proc.returncode
    analysis = parse_trace(out) if out.exists() else {"lines": 0, "error": "trace file missing"}
    return {
        "available": True,
        "returncode": rc,  # timeout 到时通常为 124
        "seconds": seconds,
        "pid": target_pid,
        "trace_file": out.name,
        "trace_path": str(out),
        "fd_map": fd_map_path_for(ts).name,
        "stderr_tail": err.decode("utf-8", "replace")[-500:],
        "analysis": analysis,
    }


def list_traces() -> list[dict[str, Any]]:
    d = Path(config.TRACE_DIR)
    if not d.exists():
        return []
    items = []
    for p in sorted(d.glob("*.log"), key=lambda x: x.stat().st_mtime, reverse=True):
        st = p.stat()
        items.append(
            {
                "name": p.name,
                "size": st.st_size,
                "mtime_ms": int(st.st_mtime * 1000),
                "mtime_iso": time.strftime("%Y-%m-%dT%H:%M:%S", time.localtime(st.st_mtime)),
            }
        )
    return items[:30]


def _safe_trace_path(name: str) -> Path:
    if "/" in name or ".." in name or os.path.basename(name) != name:
        raise ValueError("非法的 trace 文件名")
    p = Path(config.TRACE_DIR) / name
    if not p.exists() or p.suffix != ".log":
        raise FileNotFoundError(name)
    return p


def parse_trace_file(name: str, debug_pipe_inode: int | None = None) -> dict[str, Any]:
    return parse_trace(_safe_trace_path(name), debug_pipe_inode=debug_pipe_inode)


def _entry_info(call: str, args: str) -> dict[str, Any]:
    """从系统调用入口参数里提取 fd / pipe inode / 数据头 / 长度。"""
    info: dict[str, Any] = {"fd": None, "pipe_inode": None, "target": None, "data_head": "", "length": 0}
    pm = _PIPE_FD_RE.search(args)
    if pm:
        info["fd"] = int(pm.group("fd"))
        info["pipe_inode"] = int(pm.group("inode"))
        info["target"] = f"pipe:[{pm.group('inode')}]"
    elif _SOCK_FD_RE.search(args):
        sm = _SOCK_FD_RE.search(args)
        info["fd"] = int(sm.group("fd"))
        info["target"] = "socket"
    wm = _WRITE_DATA_RE.match(args) if call == "write" else None
    if wm:
        info["fd"] = int(wm.group("fd")) if info["fd"] is None else info["fd"]
        info["data_head"] = wm.group("data")[:160]
    lm = _WRITE_LEN_RE.search(args)
    if lm:
        info["length"] = int(lm.group("len"))
    return info


def parse_trace(path: str | Path, debug_pipe_inode: int | None = None) -> dict[str, Any]:
    """从 strace 日志中找出“拖住回执的管道”。

    返回每个 pipe inode 的 write 统计、阻塞/EPIPE 样本，以及结论。
    """
    path = Path(path)
    if not path.exists():
        return {"lines": 0, "error": f"trace not found: {path}"}

    pipe_stats: dict[str, dict[str, Any]] = {}
    socket_write = 0
    socket_read = 0
    total_lines = 0
    samples: list[dict[str, Any]] = []
    unfinished: dict[str, dict[str, Any]] = {}

    def pipe_stat(inode: str) -> dict[str, Any]:
        return pipe_stats.setdefault(
            inode,
            {"pipe_inode": int(inode), "write_calls": 0, "write_bytes": 0,
             "blocked_or_slow": 0, "epipe": 0, "max_duration_s": 0.0, "samples": []},
        )

    def record_write(tid: str, clock: str, entry: dict[str, Any], ret: str, dur: float) -> None:
        nonlocal socket_write
        inode = entry.get("pipe_inode")
        is_epipe = "EPIPE" in ret
        slow = dur >= 0.5 or is_epipe
        if inode is not None:
            st = pipe_stat(str(inode))
            st["write_calls"] += 1
            st["write_bytes"] += int(entry.get("length") or 0)
            if is_epipe:
                st["epipe"] += 1
            if slow:
                st["blocked_or_slow"] += 1
                st["max_duration_s"] = max(st["max_duration_s"], dur)
                sample = {
                    "tid": int(tid), "clock": clock, "call": "write", "fd": entry.get("fd"),
                    "target": f"pipe:[{inode}]", "ret": ret.strip(), "duration_s": dur,
                    "data_head": entry.get("data_head", ""),
                }
                if len(st["samples"]) < 12:
                    st["samples"].append(sample)
                if len(samples) < 60:
                    samples.append(sample)
        elif entry.get("target") == "socket":
            socket_write += 1

    with path.open("r", encoding="utf-8", errors="replace") as fh:
        for raw in fh:
            line = raw.rstrip("\n")
            if not line or line.startswith("--- ") or line.startswith("+++ "):
                continue
            total_lines += 1

            mu = _UNFINISHED_RE.match(line)
            if mu:
                info = _entry_info(mu.group("call"), mu.group("args"))
                unfinished[mu.group("tid")] = {
                    "clock": mu.group("clock"), "call": mu.group("call"), "info": info,
                }
                continue

            mr = _RESUMED_RE.match(line)
            if mr:
                tid = mr.group("tid")
                dur = float(mr.group("dur")) if mr.group("dur") else 0.0
                cached = unfinished.pop(tid, None)
                call = mr.group("call")
                if cached and cached["call"] == call:
                    if call == "write":
                        record_write(tid, mr.group("clock"), cached["info"], mr.group("ret"), dur)
                    elif call == "read" and cached["info"].get("target") == "socket":
                        socket_read += 1
                continue

            m = _LINE_RE.match(line)
            if not m:
                continue
            call = m.group("call")
            ret = m.group("ret").strip()
            dur = float(m.group("dur")) if m.group("dur") else 0.0
            entry = _entry_info(call, m.group("args"))
            if call == "write":
                record_write(m.group("tid"), m.group("clock"), entry, ret, dur)
            elif call == "read" and entry.get("target") == "socket":
                socket_read += 1

    # 判定元凶：优先匹配故障调试管道 inode（由调用方传入卡单代次的 inode）；
    # 否则取阻塞/EPIPE 最多的 pipe。
    culprit = None
    if debug_pipe_inode is not None and str(debug_pipe_inode) in pipe_stats:
        culprit = str(debug_pipe_inode)
    elif pipe_stats:
        culprit = sorted(
            pipe_stats, key=lambda i: (pipe_stats[i]["blocked_or_slow"], pipe_stats[i]["epipe"],
                                       pipe_stats[i]["write_calls"]), reverse=True
        )[0]

    verdict = None
    if culprit is not None:
        st = pipe_stats[culprit]
        matches = debug_pipe_inode is not None and int(culprit) == int(debug_pipe_inode)
        verdict = {
            "culprit_pipe_inode": int(culprit),
            "matches_debug_pipe": matches,
            "write_calls": st["write_calls"],
            "blocked_or_slow_calls": st["blocked_or_slow"],
            "epipe_calls": st["epipe"],
            "max_block_duration_s": round(st["max_duration_s"], 3),
            "conclusion": (
                f"strace 实测：采集器工作线程在 write(fd={st['samples'][0]['fd'] if st['samples'] else '?'}, "
                f"调试行) 上长时间阻塞，目标为管道 pipe:[{culprit}]"
                + ("，与卡单时调试管道 inode 完全一致 —— 拖住回执的就是这条调试管道。"
                   if matches else "，该管道存在长时间阻塞/EPIPE，是拖住回执的管道。")
            ),
        }

    return {
        "trace_file": path.name,
        "total_syscall_lines": total_lines,
        "pipe_count": len(pipe_stats),
        "pipe_stats": list(pipe_stats.values()),
        "socket_write_calls": socket_write,
        "socket_read_calls": socket_read,
        "key_samples": samples,
        "verdict": verdict,
    }
