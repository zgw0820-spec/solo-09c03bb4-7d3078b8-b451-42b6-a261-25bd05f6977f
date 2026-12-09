"""SQLite 归档与回执存储。

关键不变量：
- tickets.ticket_no 为主键 -> 同一单号无论重报多少次，归档表只有一条记录，
  report_count 记录被报送次数（用于证明“重报原单只留一条归档”）。
- receipts.ticket_no 唯一 -> 每张单只有一条回执；重报已完成的原单时返回原回执。
- 处理顺序由 main.ingest_ticket 保证：先归档、再写调试管道、最后落回执。
  因此调试管道卡死时会出现“归档条数已增长、回执条数停滞”的典型现象。
"""
from __future__ import annotations

import sqlite3
import threading
import time
from datetime import datetime, timezone
from typing import Any


def now_ms() -> int:
    return int(time.time() * 1000)


def iso_ms(ms: int | None = None) -> str:
    ms = now_ms() if ms is None else ms
    return datetime.fromtimestamp(ms / 1000.0, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.") + f"{ms % 1000:03d}Z"


def receipt_no_for(seq: int, ms: int | None = None) -> str:
    ms = now_ms() if ms is None else ms
    day = datetime.fromtimestamp(ms / 1000.0, tz=timezone.utc).strftime("%Y%m%d")
    return f"R{day}-{seq:06d}"


class Storage:
    def __init__(self, db_path: str):
        self.db_path = db_path
        self._lock = threading.RLock()
        self.conn = sqlite3.connect(db_path, check_same_thread=False)
        self.conn.row_factory = sqlite3.Row
        self.conn.execute("PRAGMA journal_mode=WAL")
        self.conn.execute("PRAGMA synchronous=NORMAL")
        self.conn.execute("PRAGMA busy_timeout=5000")
        self._init_schema()
        with self._lock:
            self._receipt_seq = self.conn.execute("SELECT COUNT(*) FROM receipts").fetchone()[0]

    def _init_schema(self) -> None:
        with self._lock:
            self.conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS tickets (
                    ticket_no      TEXT PRIMARY KEY,
                    weight_kg      REAL NOT NULL,
                    vehicle        TEXT,
                    first_seen_ms  INTEGER NOT NULL,
                    archived_ms    INTEGER NOT NULL,
                    report_count   INTEGER NOT NULL DEFAULT 1
                );
                CREATE TABLE IF NOT EXISTS receipts (
                    receipt_no   TEXT PRIMARY KEY,
                    ticket_no    TEXT NOT NULL UNIQUE,
                    weight_kg    REAL NOT NULL,
                    pid          INTEGER NOT NULL,
                    accepted_ms  INTEGER NOT NULL,
                    receipt_ms   INTEGER NOT NULL,
                    wait_ms      INTEGER NOT NULL,
                    duplicate    INTEGER NOT NULL DEFAULT 0
                );
                CREATE TABLE IF NOT EXISTS drill_events (
                    id      INTEGER PRIMARY KEY AUTOINCREMENT,
                    ts_ms   INTEGER NOT NULL,
                    kind    TEXT NOT NULL,
                    detail  TEXT
                );
                """
            )
            self.conn.commit()

    # ---------- 归档 ----------
    def archive_ticket(self, ticket_no: str, weight_kg: float, vehicle: str | None) -> dict[str, Any]:
        """归档一张过磅单。返回 created(是否首次归档) 与累计报送次数。"""
        ms = now_ms()
        with self._lock:
            row = self.conn.execute(
                "SELECT ticket_no, report_count FROM tickets WHERE ticket_no=?", (ticket_no,)
            ).fetchone()
            if row is None:
                self.conn.execute(
                    "INSERT INTO tickets(ticket_no, weight_kg, vehicle, first_seen_ms, archived_ms, report_count)"
                    " VALUES (?,?,?,?,?,1)",
                    (ticket_no, float(weight_kg), vehicle, ms, ms),
                )
                self.conn.commit()
                return {"created": True, "report_count": 1, "archived_ms": ms}
            self.conn.execute(
                "UPDATE tickets SET report_count=report_count+1, archived_ms=? WHERE ticket_no=?",
                (ms, ticket_no),
            )
            self.conn.commit()
            return {"created": False, "report_count": int(row["report_count"]) + 1, "archived_ms": ms}

    def get_ticket(self, ticket_no: str) -> dict[str, Any] | None:
        with self._lock:
            row = self.conn.execute("SELECT * FROM tickets WHERE ticket_no=?", (ticket_no,)).fetchone()
            return dict(row) if row else None

    def count_tickets(self) -> int:
        with self._lock:
            return int(self.conn.execute("SELECT COUNT(*) FROM tickets").fetchone()[0])

    def count_ticket_rows(self, ticket_no: str) -> int:
        """某个单号在归档表中的行数（主键约束下恒为 0 或 1）。"""
        with self._lock:
            return int(
                self.conn.execute("SELECT COUNT(*) FROM tickets WHERE ticket_no=?", (ticket_no,)).fetchone()[0]
            )

    def count_receipts(self) -> int:
        with self._lock:
            return int(self.conn.execute("SELECT COUNT(*) FROM receipts").fetchone()[0])

    def pending_tickets(self) -> list[dict[str, Any]]:
        """已归档但还没有回执的单（即被调试管道拖住的积压）。"""
        with self._lock:
            rows = self.conn.execute(
                """
                SELECT t.ticket_no, t.weight_kg, t.vehicle, t.archived_ms, t.report_count
                FROM tickets t
                LEFT JOIN receipts r ON r.ticket_no = t.ticket_no
                WHERE r.ticket_no IS NULL
                ORDER BY t.archived_ms ASC, t.rowid ASC
                """
            ).fetchall()
            return [dict(r) for r in rows]

    # ---------- 回执 ----------
    def next_receipt_no(self) -> str:
        with self._lock:
            self._receipt_seq += 1
            return receipt_no_for(self._receipt_seq)

    def insert_receipt(
        self,
        receipt_no: str,
        ticket_no: str,
        weight_kg: float,
        pid: int,
        accepted_ms: int,
        receipt_ms: int,
        duplicate: bool = False,
    ) -> dict[str, Any]:
        wait_ms = max(0, receipt_ms - accepted_ms)
        with self._lock:
            self.conn.execute(
                "INSERT OR IGNORE INTO receipts(receipt_no, ticket_no, weight_kg, pid, accepted_ms,"
                " receipt_ms, wait_ms, duplicate) VALUES (?,?,?,?,?,?,?,?)",
                (
                    receipt_no,
                    ticket_no,
                    float(weight_kg),
                    pid,
                    accepted_ms,
                    receipt_ms,
                    wait_ms,
                    1 if duplicate else 0,
                ),
            )
            self.conn.commit()
        return self.get_receipt(ticket_no)  # type: ignore[return-value]

    def get_receipt(self, ticket_no: str) -> dict[str, Any] | None:
        with self._lock:
            row = self.conn.execute("SELECT * FROM receipts WHERE ticket_no=?", (ticket_no,)).fetchone()
            return dict(row) if row else None

    def receipts_for_tickets(self, ticket_nos: list[str]) -> list[dict[str, Any]]:
        if not ticket_nos:
            return []
        placeholders = ",".join("?" * len(ticket_nos))
        with self._lock:
            rows = self.conn.execute(
                f"SELECT * FROM receipts WHERE ticket_no IN ({placeholders}) ORDER BY receipt_ms ASC",
                ticket_nos,
            ).fetchall()
            return [dict(r) for r in rows]

    def recent_receipts(self, limit: int = 12) -> list[dict[str, Any]]:
        with self._lock:
            rows = self.conn.execute(
                "SELECT * FROM receipts ORDER BY receipt_ms DESC, rowid DESC LIMIT ?", (limit,)
            ).fetchall()
            return [dict(r) for r in reversed([dict(r) for r in rows])]

    def recent_tickets(self, limit: int = 12) -> list[dict[str, Any]]:
        with self._lock:
            rows = self.conn.execute(
                "SELECT * FROM tickets ORDER BY archived_ms DESC, rowid DESC LIMIT ?", (limit,)
            ).fetchall()
            return [dict(r) for r in rows]

    def count_tickets_since(self, ms: int) -> int:
        with self._lock:
            return int(
                self.conn.execute("SELECT COUNT(*) FROM tickets WHERE archived_ms > ?", (ms,)).fetchone()[0]
            )

    # ---------- 演练事件 ----------
    def log_event(self, kind: str, detail: str = "") -> None:
        with self._lock:
            self.conn.execute("INSERT INTO drill_events(ts_ms, kind, detail) VALUES (?,?,?)", (now_ms(), kind, detail))
            self.conn.commit()

    def recent_events(self, limit: int = 60) -> list[dict[str, Any]]:
        with self._lock:
            rows = self.conn.execute(
                "SELECT * FROM drill_events ORDER BY id DESC LIMIT ?", (limit,)
            ).fetchall()
            return [dict(r) for r in reversed([dict(r) for r in rows])]

    def reset(self) -> None:
        """清空业务数据与演练事件（调试管道由调用方负责重建）。"""
        with self._lock:
            self.conn.execute("DELETE FROM receipts")
            self.conn.execute("DELETE FROM tickets")
            self.conn.execute("DELETE FROM drill_events")
            self.conn.commit()
            self._receipt_seq = 0
