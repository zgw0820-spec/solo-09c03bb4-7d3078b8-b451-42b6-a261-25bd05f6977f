"""本地调试管道（故障主角）。

拓扑：采集器进程内通过 os.pipe() 建立一条真实的 Unix 管道：
  请求处理线程 --write--> [内核管道缓冲区] --read--> 调试读端线程 --> data/debug-pipe.log

演练中“暂停调试读端”只让读线程停止 read（读端 fd 保持打开），
持续到来的过磅单调试行很快把管道（容量被压到 4096 字节）写满，
之后请求线程里的 os.write() 同步阻塞 —— 而这一步位于“归档之后、回执之前”，
于是：归档条数继续涨，回执全部卡住。strace 能看到这些线程停在
write(<fd<pipe:[inode]>>, ...) 上。

网页“停用调试输出”做两件事：
  1) enabled=False，之后的请求不再写管道；
  2) 关闭当前管道的读端 fd（此时读线程处于暂停 sleep，没有在 read），
     内核会立即唤醒所有阻塞在 write 上的线程并令其得到 EPIPE，
     采集器把调试写失败吞掉（调试永远不能拖死回执），原进程随即补齐积压回执。
     —— 整个过程不恢复读端、不重启进程，PID 不变。

重新启用时换一条全新管道和新读线程，旧管道退役。
"""
from __future__ import annotations

import fcntl
import os
import select
import threading
import time
from dataclasses import dataclass
from typing import Any

from .storage import now_ms

try:
    import termios  # Linux 标准库
except ImportError:  # pragma: no cover
    termios = None

FIONREAD = 0x541B  # Linux ioctl: 查询管道/套接字可读字节数


@dataclass
class BlockedWriter:
    tid: int
    thread_name: str
    ticket_no: str
    started_ms: int
    started_mono: float
    fd: int
    pipe_inode: int

    def age_ms(self) -> int:
        return int((time.monotonic() - self.started_mono) * 1000)


class DebugPipeManager:
    def __init__(self, size: int = 4096, log_path: str | None = None):
        self.size = size
        self.log_path = log_path
        self._state_lock = threading.RLock()
        self._stop = threading.Event()

        # 当前代次管道
        self.generation = 0
        self.r_fd: int | None = None
        self.w_fd: int | None = None
        self.pipe_inode: int | None = None
        self.capacity = size

        # 开关与读端暂停状态
        self.enabled = True
        self.reader_paused = False

        # 计数（当前代次）
        self.bytes_written = 0
        self.bytes_read = 0
        self.write_calls = 0
        self.read_calls = 0
        self.epipe_count = 0
        self.last_error: str | None = None
        self.last_write_at_ms: int | None = None

        self.blocked: dict[int, BlockedWriter] = {}
        self._blocked_lock = threading.Lock()

        self._reader_thread: threading.Thread | None = None
        self._log_fh = None

        self._open_generation()
        self._spawn_reader()

    # ---------------- 管道代次管理 ----------------
    def _open_generation(self) -> None:
        r, w = os.pipe()
        for fd in (r, w):
            try:
                fcntl.fcntl(fd, fcntl.F_SETPIPE_SZ, self.size)
            except OSError as exc:  # 某些受限内核/容器可能拒绝，退回默认容量
                self.last_error = f"F_SETPIPE_SZ failed: {exc}"
        self.r_fd, self.w_fd = r, w
        self.pipe_inode = os.fstat(w).st_ino
        try:
            self.capacity = fcntl.fcntl(w, fcntl.F_GETPIPE_SZ)
        except OSError:
            self.capacity = self.size
        self.bytes_written = 0
        self.bytes_read = 0
        self.write_calls = 0
        self.read_calls = 0
        self.epipe_count = 0
        self.last_write_at_ms = None
        if self.log_path:
            self._log_fh = open(self.log_path, "a", encoding="utf-8")
            self._log_fh.write(
                f"\n===== debug pipe generation {self.generation} "
                f"inode={self.pipe_inode} capacity={self.capacity} at {now_ms()} =====\n"
            )
            self._log_fh.flush()

    def _close_fds(self) -> None:
        for fd in (self.w_fd, self.r_fd):
            if fd is not None:
                try:
                    os.close(fd)
                except OSError:
                    pass
        self.w_fd = None
        self.r_fd = None

    def _spawn_reader(self) -> None:
        gen = self.generation
        rfd = self.r_fd
        log_fh = self._log_fh
        t = threading.Thread(
            target=self._reader_loop,
            args=(gen, rfd, log_fh),
            name=f"debug-pipe-reader-gen{gen}",
            daemon=True,
        )
        self._reader_thread = t
        t.start()

    def _reader_loop(self, gen: int, rfd: int | None, log_fh) -> None:
        assert rfd is not None
        while not self._stop.is_set() and gen == self.generation:
            if self.reader_paused:
                # 读端暂停：不调用 read，fd 保持打开，管道内核缓冲区只进不出。
                time.sleep(0.15)
                continue
            try:
                ready, _, _ = select.select([rfd], [], [], 0.2)
            except OSError:
                return  # 旧代次 fd 在退役切换中被关闭，正常退出
            if not ready:
                continue
            try:
                data = os.read(rfd, 65536)
            except OSError as exc:
                # 代次已切换（reset/enable 退役旧管道）时的 EBADF 属于正常竞争
                if gen != self.generation:
                    return
                self.last_error = f"reader read: {exc}"
                return
            if not data:  # 所有写端关闭 -> EOF
                return
            self.bytes_read += len(data)
            self.read_calls += 1
            if log_fh is not None:
                try:
                    log_fh.write(data.decode("utf-8", "replace"))
                    log_fh.flush()
                except Exception:
                    pass

    # ---------------- 对外控制 ----------------
    def pause_reader(self) -> dict[str, Any]:
        with self._state_lock:
            self.reader_paused = True
        return self.snapshot()

    def resume_reader(self) -> dict[str, Any]:
        with self._state_lock:
            self.reader_paused = False
        return self.snapshot()

    def disable_output(self) -> dict[str, Any]:
        """在线停用调试输出；同时关闭读端以唤醒被管道阻塞的写线程。"""
        with self._state_lock:
            was_enabled = self.enabled
            self.enabled = False
            rfd = self.r_fd
            # 逻辑上先摘掉读端；真正 close 会让内核唤醒阻塞写者（EPIPE）
            self.r_fd = None
        if rfd is not None:
            try:
                os.close(rfd)
            except OSError as exc:
                self.last_error = f"close read fd: {exc}"
        return self.snapshot() | {"was_enabled": was_enabled, "read_end_closed": rfd is not None}

    def enable_output(self) -> dict[str, Any]:
        """恢复调试输出：退役旧管道，建立全新管道与读线程（读端不再暂停）。"""
        with self._state_lock:
            old_thread = self._reader_thread
            self.generation += 1
            self.reader_paused = False
            self.enabled = True
            # 关闭旧写端（旧读端在 disable 时已关闭；reset 路径下两者都还在）
            old_w = self.w_fd
            if old_w is not None:
                try:
                    os.close(old_w)
                except OSError:
                    pass
                self.w_fd = None
            # 旧读端若仍在（例如未经过 disable 直接 reset/enable），交由下面统一关
            old_r = self.r_fd
            if old_r is not None:
                try:
                    os.close(old_r)
                except OSError:
                    pass
                self.r_fd = None
            if self._log_fh is not None:
                try:
                    self._log_fh.close()
                except OSError:
                    pass
                self._log_fh = None
        # 等旧读线程退出（select 超时 0.2s），避免 fd 号复用竞争
        if old_thread is not None and old_thread.is_alive():
            old_thread.join(timeout=1.0)
        with self._state_lock:
            self._open_generation()
            self._spawn_reader()
        return self.snapshot()

    def reset(self) -> dict[str, Any]:
        """演练重置：等同于“停用 + 立即重新启用”，得到一条干净的新管道。"""
        with self._state_lock:
            self.enabled = False
        self.disable_output()
        return self.enable_output()

    def shutdown(self) -> None:
        self._stop.set()
        with self._state_lock:
            self._close_fds()
            if self._log_fh is not None:
                try:
                    self._log_fh.close()
                except OSError:
                    pass

    # ---------------- 调试写（请求路径上的同步阻塞点） ----------------
    def emit_debug(self, ticket_no: str, weight_kg: float, extra: str = "") -> dict[str, Any]:
        """在回执之前写一行调试记录。管道满且读端暂停时，这里会阻塞。"""
        with self._state_lock:
            if not self.enabled:
                return {"written": False, "reason": "debug_output_disabled"}
            wfd = self.w_fd
            inode = self.pipe_inode
            gen = self.generation
        if wfd is None:
            return {"written": False, "reason": "no_pipe"}

        ts = time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime())
        line = (
            f"DBG {ts}.{now_ms() % 1000:03d}Z pid={os.getpid()} "
            f"tid={threading.get_native_id()} gen={gen} "
            f"ticket={ticket_no} weight={weight_kg:.1f}kg {extra}\n"
        )
        data = line.encode("utf-8")
        tid = threading.get_native_id()
        bw = BlockedWriter(
            tid=tid,
            thread_name=threading.current_thread().name,
            ticket_no=ticket_no,
            started_ms=now_ms(),
            started_mono=time.monotonic(),
            fd=wfd,
            pipe_inode=inode or -1,
        )
        with self._blocked_lock:
            self.blocked[tid] = bw
        try:
            n = os.write(wfd, data)  # noqa: S606 - 演练刻意使用阻塞管道写
            self.bytes_written += n
            self.write_calls += 1
            self.last_write_at_ms = now_ms()
            return {"written": True, "bytes": n, "fd": wfd, "pipe_inode": inode}
        except OSError as exc:
            self.epipe_count += 1
            self.last_error = f"write fd={wfd} pipe=[{inode}]: {exc}"
            raise
        finally:
            with self._blocked_lock:
                self.blocked.pop(tid, None)

    # ---------------- 观测 ----------------
    def _queued_bytes(self) -> int | None:
        rfd = self.r_fd
        if rfd is None or termios is None:
            return None
        try:
            buf = fcntl.ioctl(rfd, FIONREAD, b"\x00\x00\x00\x00")
            return int.from_bytes(buf[:4], "little", signed=False)
        except OSError:
            return None

    def blocked_writers(self) -> list[dict[str, Any]]:
        with self._blocked_lock:
            return [
                {
                    "tid": bw.tid,
                    "thread": bw.thread_name,
                    "ticket_no": bw.ticket_no,
                    "fd": bw.fd,
                    "pipe_inode": bw.pipe_inode,
                    "blocked_ms": bw.age_ms(),
                    "started_at": bw.started_ms,
                }
                for bw in sorted(self.blocked.values(), key=lambda b: b.started_mono)
            ]

    def blocked_count(self) -> int:
        with self._blocked_lock:
            return len(self.blocked)

    def snapshot(self) -> dict[str, Any]:
        writers = self.blocked_writers()
        return {
            "enabled": self.enabled,
            "reader_paused": self.reader_paused,
            "generation": self.generation,
            "read_fd": self.r_fd,
            "write_fd": self.w_fd,
            "pipe_inode": self.pipe_inode,
            "capacity": self.capacity,
            "bytes_written": self.bytes_written,
            "bytes_read": self.bytes_read,
            "queued_bytes": self._queued_bytes(),
            "write_calls": self.write_calls,
            "read_calls": self.read_calls,
            "epipe_count": self.epipe_count,
            "last_error": self.last_error,
            "last_write_at_ms": self.last_write_at_ms,
            "blocked_count": len(writers),
            "oldest_block_ms": writers[0]["blocked_ms"] if writers else 0,
            "blocked_writers": writers,
        }
