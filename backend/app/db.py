"""SQLite 持久化层。

断点数据原先只活在进程内存里，服务一重启操作台就可能从头领取。本模块把三类
必须跨重启存活的数据落到本地 SQLite 文件：

- ``module_rows``：各业务模块的完整行数据（含抽取作业、同步游标的实际断点）；
- ``recovery_receipts``：抽取窗口的恢复回执，业务编号唯一，完成确认最多登记一次；
- ``cursor_checkpoints``：按已确认回执核定的下次领用游标；
- ``recovery_meta``：入口模式（原作业入口/持久化入口）等切换状态。

只依赖标准库 ``sqlite3``，连接加进程内互斥锁，WAL 模式保证读写不互斥。
"""
from __future__ import annotations

import json
import os
import sqlite3
import threading
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

DEFAULT_DB_PATH = Path(__file__).resolve().parent.parent / "data" / "governor.db"

# 回执状态：等待接管（窗口已领用、完成回执尚未确认）/ 已确认
STATUS_WAITING = "等待接管"
STATUS_CONFIRMED = "已确认"

# 受理入口：原作业入口（切换前/回滚后）与持久化入口（切换后）
MODE_LEGACY = "legacy"
MODE_PERSISTED = "persisted"
MODE_LABELS = {MODE_LEGACY: "原作业入口", MODE_PERSISTED: "持久化入口"}

# 断点来源：运行期写入 / 存量迁移 / 完成确认写入
ORIGIN_RUNTIME = "runtime"
ORIGIN_MIGRATED = "migrated"
ORIGIN_COMPLETED = "completed_write"

_SCHEMA = """
CREATE TABLE IF NOT EXISTS module_rows (
    module     TEXT NOT NULL,
    entry_id   INTEGER NOT NULL,
    payload    TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    PRIMARY KEY (module, entry_id)
);

CREATE TABLE IF NOT EXISTS recovery_receipts (
    business_no   TEXT PRIMARY KEY,
    entry_mode    TEXT NOT NULL,
    accepted_by   TEXT NOT NULL,
    confirmed_by  TEXT,
    source_system TEXT NOT NULL,
    entity_code   TEXT NOT NULL,
    job_no        TEXT,
    batch_no      TEXT NOT NULL,
    window_from   INTEGER NOT NULL,
    window_to     INTEGER NOT NULL,
    record_count  INTEGER NOT NULL,
    cursor_before INTEGER NOT NULL,
    cursor_after  INTEGER NOT NULL,
    status        TEXT NOT NULL,
    origin        TEXT NOT NULL,
    confirmed_at  TEXT,
    created_at    TEXT NOT NULL,
    updated_at    TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS cursor_checkpoints (
    source_system        TEXT NOT NULL,
    entity_code          TEXT NOT NULL,
    next_cursor          INTEGER NOT NULL,
    confirmed_business_no TEXT,
    origin               TEXT NOT NULL,
    updated_at           TEXT NOT NULL,
    PRIMARY KEY (source_system, entity_code)
);

CREATE TABLE IF NOT EXISTS recovery_meta (
    key   TEXT PRIMARY KEY,
    value TEXT NOT NULL
);
"""

RECEIPT_COLUMNS = [
    "business_no", "entry_mode", "accepted_by", "confirmed_by",
    "source_system", "entity_code", "job_no", "batch_no", "window_from",
    "window_to", "record_count", "cursor_before", "cursor_after", "status",
    "origin", "confirmed_at", "created_at", "updated_at",
]


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def make_business_no(source_system: str, entity_code: str, window_from: int) -> str:
    """业务编号按来源+实体+窗口起点确定性生成，重投必须命中同一条回执。"""
    return f"RCV-{source_system}-{entity_code}-{window_from}"


def make_batch_no(source_system: str, entity_code: str,
                  window_from: int, window_to: int) -> str:
    """原始批次身份：一旦首次登记就不再变化。"""
    return f"BATCH-{source_system}-{entity_code}-{window_from}-{window_to}"


class Database:
    """SQLite 访问句柄：进程内单连接 + 互斥锁，覆盖四张持久表。"""

    def __init__(self, db_path: str | os.PathLike[str] | None = None) -> None:
        path = Path(db_path or os.environ.get("GOVERNOR_DB_PATH") or DEFAULT_DB_PATH)
        path.parent.mkdir(parents=True, exist_ok=True)
        self.db_path = path
        self._lock = threading.RLock()
        self._conn = sqlite3.connect(
            str(path), check_same_thread=False, isolation_level=None
        )
        self._conn.row_factory = sqlite3.Row
        self._conn.execute("PRAGMA journal_mode=WAL")
        self._conn.execute("PRAGMA foreign_keys=ON")
        self._conn.execute("PRAGMA busy_timeout=5000")
        with self._lock:
            self._conn.executescript(_SCHEMA)
            self._migrate_columns()

    def _migrate_columns(self) -> None:
        """老版本库的列补齐：增量加列，不动存量数据。"""
        existing = {
            row["name"] for row in self._conn.execute(
                "PRAGMA table_info(recovery_receipts)").fetchall()
        }
        if "confirmed_by" not in existing:
            self._conn.execute(
                "ALTER TABLE recovery_receipts ADD COLUMN confirmed_by TEXT")

    def close(self) -> None:
        with self._lock:
            self._conn.close()

    # ---- 通用模块行 ----

    def load_module_rows(self) -> dict[str, list[dict[str, Any]]]:
        tables: dict[str, list[dict[str, Any]]] = {}
        with self._lock:
            rows = self._conn.execute(
                "SELECT module, payload FROM module_rows ORDER BY module, entry_id"
            ).fetchall()
        for row in rows:
            tables.setdefault(row["module"], []).append(json.loads(row["payload"]))
        return tables

    def upsert_module_row(self, module: str, entry_id: int, payload: dict[str, Any]) -> None:
        with self._lock:
            self._conn.execute(
                "INSERT INTO module_rows(module, entry_id, payload, updated_at) "
                "VALUES (?, ?, ?, ?) "
                "ON CONFLICT(module, entry_id) DO UPDATE SET "
                "payload=excluded.payload, updated_at=excluded.updated_at",
                (module, entry_id, json.dumps(payload, ensure_ascii=False), utc_now()),
            )

    def count_module_rows(self) -> int:
        with self._lock:
            return int(self._conn.execute("SELECT COUNT(*) FROM module_rows").fetchone()[0])

    # ---- 恢复回执 ----

    def get_receipt(self, business_no: str) -> dict[str, Any] | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM recovery_receipts WHERE business_no=?", (business_no,)
            ).fetchone()
        return dict(row) if row else None

    def insert_receipt_ignore(self, receipt: dict[str, Any]) -> bool:
        """首次登记；业务编号冲突时忽略，保证完成确认最多登记一次。"""
        values = [receipt[col] for col in RECEIPT_COLUMNS]
        with self._lock:
            cursor = self._conn.execute(
                f"INSERT OR IGNORE INTO recovery_receipts "
                f"({', '.join(RECEIPT_COLUMNS)}) VALUES ({', '.join('?' * len(RECEIPT_COLUMNS))})",
                values,
            )
            return cursor.rowcount > 0

    def update_receipt(self, business_no: str, **fields: Any) -> None:
        if not fields:
            return
        fields["updated_at"] = utc_now()
        assignments = ", ".join(f"{key}=?" for key in fields)
        with self._lock:
            self._conn.execute(
                f"UPDATE recovery_receipts SET {assignments} WHERE business_no=?",
                (*fields.values(), business_no),
            )

    def list_receipts(
        self,
        *,
        source_system: str | None = None,
        entity_code: str | None = None,
        job_no: str | None = None,
        status: str | None = None,
        business_no: str | None = None,
    ) -> list[dict[str, Any]]:
        clauses: list[str] = []
        params: list[Any] = []
        for column, value in (
            ("source_system", source_system),
            ("entity_code", entity_code),
            ("job_no", job_no),
            ("status", status),
            ("business_no", business_no),
        ):
            if value:
                clauses.append(f"{column}=?")
                params.append(value)
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        with self._lock:
            rows = self._conn.execute(
                f"SELECT * FROM recovery_receipts {where} "
                f"ORDER BY window_from ASC, created_at ASC",
                params,
            ).fetchall()
        return [dict(row) for row in rows]

    def count_receipts(self, **filters: Any) -> int:
        return len(self.list_receipts(**filters))

    # ---- 游标核定表 ----

    def get_checkpoint(self, source_system: str,
                       entity_code: str) -> dict[str, Any] | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM cursor_checkpoints WHERE source_system=? AND entity_code=?",
                (source_system, entity_code),
            ).fetchone()
        return dict(row) if row else None

    def upsert_checkpoint(
        self,
        source_system: str,
        entity_code: str,
        next_cursor: int,
        confirmed_business_no: str | None,
        origin: str,
    ) -> None:
        with self._lock:
            self._conn.execute(
                "INSERT INTO cursor_checkpoints(source_system, entity_code, next_cursor, "
                "confirmed_business_no, origin, updated_at) VALUES (?, ?, ?, ?, ?, ?) "
                "ON CONFLICT(source_system, entity_code) DO UPDATE SET "
                "next_cursor=excluded.next_cursor, "
                "confirmed_business_no=excluded.confirmed_business_no, "
                "origin=excluded.origin, updated_at=excluded.updated_at",
                (source_system, entity_code, next_cursor,
                 confirmed_business_no, origin, utc_now()),
            )

    def list_checkpoints(self) -> list[dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM cursor_checkpoints ORDER BY source_system, entity_code"
            ).fetchall()
        return [dict(row) for row in rows]

    # ---- 元数据 ----

    def get_meta(self, key: str, default: str | None = None) -> str | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT value FROM recovery_meta WHERE key=?", (key,)
            ).fetchone()
        return row["value"] if row else default

    def set_meta(self, key: str, value: str) -> None:
        with self._lock:
            self._conn.execute(
                "INSERT INTO recovery_meta(key, value) VALUES (?, ?) "
                "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                (key, value),
            )
