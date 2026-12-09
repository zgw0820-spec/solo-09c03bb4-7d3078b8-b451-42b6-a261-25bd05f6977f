#!/usr/bin/env python3
"""模拟地磅：持续向采集器报送含单号(ticket_no)和重量(weight_kg)的过磅单。

- 生成线程按 SCALE_RATE 单/秒产生单号；SCALE_WORKERS 个工作线程并发 POST，
  卡单时这些请求会堆积在采集器的调试管道阻塞写之后（真实 HTTP 在途）。
- 每个事件（send/receipt/error/replay）追加写 DATA_DIR/scale-events.jsonl，
  供排障页与演练报告做地磅视角的回执对照。
- 内置一个 stdlib HTTP 控制口（默认 8081）：
    POST /control/replay  {"ticket_no": "...", "weight_kg": 123.4}
        -> 由工作线程用与正常报送完全相同的链路重报原单（演练“重报原单”）
    GET  /control/state   -> 发送/回执/失败计数与最近回执
    GET  /control/health
"""
from __future__ import annotations

import json
import os
import queue
import random
import threading
import time
import urllib.error
import urllib.request
from collections import deque
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

COLLECTOR_URL = os.environ.get("COLLECTOR_URL", "http://127.0.0.1:8000").rstrip("/")
CONTROL_PORT = int(os.environ.get("CONTROL_PORT", "8081"))
DATA_DIR = os.environ.get("DATA_DIR", str(Path(__file__).resolve().parents[1] / "data"))
EVENTS_PATH = os.path.join(DATA_DIR, "scale-events.jsonl")
SCALE_ID = os.environ.get("SCALE_ID", "WB01")
RATE = float(os.environ.get("SCALE_RATE", "6"))
WORKERS = int(os.environ.get("SCALE_WORKERS", "24"))
WEIGHT_MIN = float(os.environ.get("WEIGHT_MIN", "12000"))
WEIGHT_MAX = float(os.environ.get("WEIGHT_MAX", "48000"))
HTTP_TIMEOUT = float(os.environ.get("SCALE_HTTP_TIMEOUT", "120"))

VEHICLES = ["鲁A·D8231", "鲁B·K5520", "冀J·T1187", "豫E·M7742", "苏C·H3096", "皖K·Q6618"]

Path(DATA_DIR).mkdir(parents=True, exist_ok=True)

_event_lock = threading.Lock()
_stats_lock = threading.Lock()
_stats = {"generated": 0, "sent": 0, "receipts": 0, "errors": 0, "replays": 0}
_recent_receipts: deque[dict] = deque(maxlen=30)
_recent_errors: deque[dict] = deque(maxlen=20)
work_q: queue.Queue[dict] = queue.Queue(maxsize=4096)


def now_ms() -> int:
    return int(time.time() * 1000)


def iso_now() -> str:
    return datetime.now(tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.") + f"{now_ms() % 1000:03d}Z"


def write_event(ev: dict) -> None:
    ev.setdefault("ts_ms", now_ms())
    ev.setdefault("ts_iso", iso_now())
    line = json.dumps(ev, ensure_ascii=False)
    with _event_lock:
        with open(EVENTS_PATH, "a", encoding="utf-8") as fh:
            fh.write(line + "\n")
            fh.flush()
    print(f"[scale] {ev.get('kind')} {ev.get('ticket_no','')} {ev.get('receipt_no','')} "
          f"{ev.get('latency_ms','')}", flush=True)


def generate_ticket(seq: int) -> dict:
    day = datetime.now().strftime("%Y%m%d")  # 本地日期，单号可读
    return {
        "ticket_no": f"WB{day}-{SCALE_ID}-{seq:06d}",
        "weight_kg": round(random.uniform(WEIGHT_MIN, WEIGHT_MAX), 1),
        "vehicle": random.choice(VEHICLES),
        "kind": "report",
    }


def generator_loop() -> None:
    seq = 0
    interval = 1.0 / max(RATE, 0.01)
    while True:
        seq += 1
        item = generate_ticket(seq)
        with _stats_lock:
            _stats["generated"] += 1
        try:
            work_q.put(item, timeout=30)
        except queue.Full:
            write_event({"kind": "queue_overflow", "ticket_no": item["ticket_no"]})
        time.sleep(interval)


def post_ticket(item: dict) -> tuple[bool, dict, float]:
    payload = {
        "ticket_no": item["ticket_no"],
        "weight_kg": item["weight_kg"],
        "vehicle": item.get("vehicle"),
    }
    data = json.dumps(payload, ensure_ascii=False).encode("utf-8")
    req = urllib.request.Request(
        COLLECTOR_URL + "/api/tickets",
        data=data,
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    t0 = time.monotonic()
    with urllib.request.urlopen(req, timeout=HTTP_TIMEOUT) as resp:
        body = json.loads(resp.read().decode("utf-8"))
    return True, body, (time.monotonic() - t0) * 1000.0


def worker_loop(idx: int) -> None:
    while True:
        item = work_q.get()
        if item is None:
            work_q.task_done()
            return
        is_replay = item.get("kind") == "replay"
        write_event({"kind": "replay_send" if is_replay else "send",
                     "ticket_no": item["ticket_no"], "weight_kg": item["weight_kg"],
                     "worker": idx})
        with _stats_lock:
            _stats["sent"] += 1
            if is_replay:
                _stats["replays"] += 1

        last_err = None
        for attempt in range(5):
            try:
                ok, body, latency = post_ticket(item)
                if ok:
                    ev = {
                        "kind": "receipt" if not is_replay else "replay_receipt",
                        "ticket_no": item["ticket_no"],
                        "receipt_no": body.get("receipt_no"),
                        "weight_kg": body.get("weight_kg", item["weight_kg"]),
                        "latency_ms": round(latency, 1),
                        "duplicate": bool(body.get("duplicate")),
                        "pid": body.get("pid"),
                        "attempt": attempt + 1,
                    }
                    write_event(ev)
                    with _stats_lock:
                        _stats["receipts"] += 1
                        _recent_receipts.append(ev)
                    break
            except (urllib.error.URLError, urllib.error.HTTPError, OSError, TimeoutError) as exc:
                last_err = repr(exc)
                write_event({"kind": "send_error", "ticket_no": item["ticket_no"],
                             "attempt": attempt + 1, "error": last_err})
                time.sleep(min(0.5 * (attempt + 1), 3.0))
        else:
            with _stats_lock:
                _stats["errors"] += 1
                _recent_errors.append({"ticket_no": item["ticket_no"], "error": last_err, "ts_ms": now_ms()})
        work_q.task_done()


class ControlHandler(BaseHTTPRequestHandler):
    server_version = "WbScaleControl/1.0"

    def _send_json(self, code: int, obj: dict) -> None:
        body = json.dumps(obj, ensure_ascii=False).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):  # noqa: N802
        if self.path.startswith("/control/health"):
            self._send_json(200, {"ok": True, "service": "sim-scale", "pid": os.getpid()})
        elif self.path.startswith("/control/state"):
            with _stats_lock:
                self._send_json(200, {"stats": dict(_stats), "queue_size": work_q.qsize(),
                                      "recent_receipts": list(_recent_receipts),
                                      "recent_errors": list(_recent_errors)})
        else:
            self._send_json(404, {"error": "not found"})

    def do_POST(self):  # noqa: N802
        if self.path.startswith("/control/replay"):
            try:
                length = int(self.headers.get("Content-Length", "0"))
                req = json.loads(self.rfile.read(length).decode("utf-8") or "{}")
                ticket_no = str(req["ticket_no"]).strip()
                weight = float(req.get("weight_kg") or random.uniform(WEIGHT_MIN, WEIGHT_MAX))
            except Exception as exc:
                self._send_json(400, {"error": f"bad request: {exc}"})
                return
            item = {"ticket_no": ticket_no, "weight_kg": weight,
                    "vehicle": req.get("vehicle") if isinstance(req, dict) else None,
                    "kind": "replay"}
            try:
                work_q.put(item, timeout=10)
            except queue.Full:
                self._send_json(503, {"error": "work queue full"})
                return
            write_event({"kind": "replay_queued", "ticket_no": ticket_no, "weight_kg": weight})
            self._send_json(202, {"queued": True, "ticket_no": ticket_no})
        else:
            self._send_json(404, {"error": "not found"})

    def log_message(self, fmt, *args):  # 安静一点，事件走 JSONL/stdout 自己的格式
        return


def main() -> None:
    print(f"[scale] sim weighbridge starting id={SCALE_ID} collector={COLLECTOR_URL} "
          f"rate={RATE}/s workers={WORKERS} control=:{CONTROL_PORT} events={EVENTS_PATH}", flush=True)
    write_event({"kind": "scale_start", "scale_id": SCALE_ID, "collector_url": COLLECTOR_URL,
                 "rate": RATE, "workers": WORKERS, "pid": os.getpid()})

    server = ThreadingHTTPServer(("0.0.0.0", CONTROL_PORT), ControlHandler)
    threading.Thread(target=server.serve_forever, name="scale-control", daemon=True).start()

    for i in range(WORKERS):
        threading.Thread(target=worker_loop, args=(i,), name=f"scale-worker-{i}", daemon=True).start()
    threading.Thread(target=generator_loop, name="scale-generator", daemon=True).start()

    try:
        while True:
            time.sleep(3600)
    except KeyboardInterrupt:
        print("[scale] stopping", flush=True)


if __name__ == "__main__":
    main()
