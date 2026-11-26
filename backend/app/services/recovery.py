"""断点续采恢复服务。

把抽取窗口的"领用—完成确认—游标核定"链路落到 SQLite 持久表，解决三个老问题：

1. 进度只在进程内存里，重启后操作台从头领取；
2. 完成回执迟到/重投时被重复登记，或游标独自推进到没有可回读批次的位置；
3. 切换持久化入口、回滚原作业入口后，作业号与批次身份对不上。

核心不变量：

- 业务编号 = 来源+实体+窗口起点的确定性编号，重投永远命中同一条回执；
- 完成确认最多登记一次，重复补交原样返回首条回执（``deduplicated=True``）；
- 游标核定表只按"已确认且连续"的回执推进，窗口断链直接拒绝；
- 迁移只补缺、不覆盖，绝不用部署示例数据冲掉存量断点。
"""
from __future__ import annotations

import zlib
from datetime import datetime, timezone
from typing import Any

from app.db import (
    MODE_LEGACY,
    MODE_LABELS,
    ORIGIN_COMPLETED,
    ORIGIN_MIGRATED,
    ORIGIN_RUNTIME,
    STATUS_CONFIRMED,
    STATUS_WAITING,
    Database,
    make_batch_no,
    make_business_no,
    utc_now,
)
from app.services.base import BaseModuleService
from app.store import store

ORIGIN_TEXT = {
    ORIGIN_RUNTIME: "运行期登记",
    ORIGIN_MIGRATED: "存量迁移",
    ORIGIN_COMPLETED: "完成确认写入",
}

DEFAULT_WINDOW_SIZE = 4


def _to_int(value: Any, default: int = 0) -> int:
    """存量行的游标可能是示例文本，安全解析失败时回落到默认值。"""
    try:
        return int(str(value).strip())
    except (TypeError, ValueError):
        return default


class RecoveryService(BaseModuleService):
    """恢复回执同时作为只读业务模块挂到通用资源路由（key=recovery_receipt）。"""

    MODULE = "recovery_receipt"
    ENTITY = "恢复回执"
    OPERATION_TERM = "登记"
    LIST_FIELDS = [
        "业务编号", "源系统", "实体编码", "原作业号", "批次编号", "抽取窗口",
        "记录数", "受理入口", "确认入口", "回执状态", "断点来源", "确认时间",
    ]
    REQUIRED_FIELDS = ["业务编号", "源系统", "实体编码"]
    STATUS_ORDER = [STATUS_WAITING, STATUS_CONFIRMED]
    ACTION_RULES: dict[str, str] = {}
    READ_ONLY = True

    def __init__(self, database: Database | None = None) -> None:
        self.db = database or store.db

    # ---- 入口切换：原作业入口 / 持久化入口，回滚仍保留原作业号 ----

    def entry_mode(self) -> dict[str, Any]:
        mode = self.db.get_meta("entry_mode", MODE_LEGACY)
        return {
            "mode": mode,
            "label": MODE_LABELS.get(mode, mode),
            "switched_at": self.db.get_meta("entry_mode_switched_at"),
            "reason": self.db.get_meta("entry_mode_reason"),
        }

    def set_entry_mode(self, mode: str, reason: str = "") -> dict[str, Any]:
        if mode not in MODE_LABELS:
            return {"ok": False, "message": f"未知入口：{mode}"}
        self.db.set_meta("entry_mode", mode)
        self.db.set_meta("entry_mode_switched_at", utc_now())
        self.db.set_meta("entry_mode_reason", reason)
        return {"ok": True, "mode": mode, "label": MODE_LABELS[mode], "reason": reason}

    # ---- 存量迁移：只补缺、不覆盖 ----

    def migrate_breakpoints(self) -> dict[str, Any]:
        """把内存里当前实际确认的来源/实体断点迁移到持久表。

        - 已存在的核定游标、回执一律跳过（INSERT OR IGNORE / 跳过 checkpoint）；
        - 同步游标与已完成作业里无法解析为整数的示例文本直接跳过，不报错；
        - 迁移产生的已确认回执作为回查依据，业务编号带 MIGR 前缀与运行期编号区分。
        """
        migrated_checkpoints: list[str] = []
        migrated_receipts: list[str] = []
        seen_pairs: set[tuple[str, str]] = set()

        def baseline_cursor(src: str, ent: str) -> int | None:
            for cur in store.rows("sync_cursor"):
                if cur.get("源系统") == src and cur.get("实体编码") == ent:
                    text = str(cur.get("游标值", "")).strip()
                    if text.lstrip("-").isdigit():
                        return int(text)
            for job in store.rows("record_extract"):
                if job.get("源系统") == src and job.get("实体编码") == ent \
                        and job.get("status") == "已完成":
                    text = str(job.get("游标位置", "")).strip()
                    if text.lstrip("-").isdigit():
                        return int(text)
            return None

        def persist_pair(src: str, ent: str, job_no: str | None) -> None:
            pair = (src, ent)
            if pair in seen_pairs:
                return
            seen_pairs.add(pair)
            cursor = baseline_cursor(src, ent)
            if cursor is None:
                return
            if self.db.get_checkpoint(src, ent) is None:
                business_no = f"RCV-MIG-{src}-{ent}-{cursor}"
                batch_no = f"BATCH-MIG-{src}-{ent}-{cursor}"
                now = utc_now()
                self.db.insert_receipt_ignore({
                    "business_no": business_no,
                    "entry_mode": MODE_LEGACY,
                    "accepted_by": MODE_LABELS[MODE_LEGACY],
                    "confirmed_by": MODE_LABELS[MODE_LEGACY],
                    "source_system": src,
                    "entity_code": ent,
                    "job_no": job_no,
                    "batch_no": batch_no,
                    "window_from": 0,
                    "window_to": cursor,
                    "record_count": cursor,
                    "cursor_before": 0,
                    "cursor_after": cursor,
                    "status": STATUS_CONFIRMED,
                    "origin": ORIGIN_MIGRATED,
                    "confirmed_at": now,
                    "created_at": now,
                    "updated_at": now,
                })
                self.db.upsert_checkpoint(
                    src, ent, cursor, business_no, ORIGIN_MIGRATED)
                migrated_checkpoints.append(business_no)
                migrated_receipts.append(business_no)

        for cur in store.rows("sync_cursor"):
            persist_pair(str(cur.get("源系统", "")), str(cur.get("实体编码", "")), None)
        for job in store.rows("record_extract"):
            persist_pair(
                str(job.get("源系统", "")),
                str(job.get("实体编码", "")),
                str(job.get("作业名称", "")) or None,
            )

        return {
            "ok": True,
            "migrated_checkpoints": migrated_checkpoints,
            "migrated_receipts": migrated_receipts,
            "waiting_receipts_preserved": self.db.count_receipts(status=STATUS_WAITING),
            "message": f"迁移完成：新增 {len(migrated_checkpoints)} 个核定断点，"
                       f"存量回执与已确认游标保持不变",
        }

    # ---- 领用窗口 ----

    def _current_mode(self, entry_mode: str | None) -> str:
        return entry_mode if entry_mode in MODE_LABELS else self.entry_mode()["mode"]

    def _baseline_cursor(self, src: str, ent: str) -> tuple[int, str | None]:
        """下次领用游标：优先读持久核定表，其次读同步游标内存行。"""
        checkpoint = self.db.get_checkpoint(src, ent)
        if checkpoint is not None:
            return int(checkpoint["next_cursor"]), checkpoint["confirmed_business_no"]
        for cur in store.rows("sync_cursor"):
            if cur.get("源系统") == src and cur.get("实体编码") == ent:
                text = str(cur.get("游标值", "")).strip()
                if text.lstrip("-").isdigit():
                    return int(text), None
        return 0, None

    def claim_window(
        self,
        source_system: str,
        entity_code: str,
        *,
        job_no: str | None = None,
        size: int = DEFAULT_WINDOW_SIZE,
        entry_mode: str | None = None,
    ) -> dict[str, Any]:
        if not source_system or not entity_code:
            return {"ok": False, "message": "源系统与实体编码不能为空"}
        size = max(1, int(size or DEFAULT_WINDOW_SIZE))
        mode = self._current_mode(entry_mode)
        cursor, basis_no = self._baseline_cursor(source_system, entity_code)
        business_no = make_business_no(source_system, entity_code, cursor)
        existing = self.db.get_receipt(business_no)
        if existing is not None:
            # 重启后重复领用同一窗口：返回原回执，不新建批次。
            return {
                "ok": True,
                "reused": True,
                "receipt": self._receipt_view(existing),
                "next_cursor": cursor,
                "basis_business_no": basis_no,
                "message": "该窗口已领用且等待接管，已返回原始回执，未重复登记",
            }
        now = utc_now()
        receipt = {
            "business_no": business_no,
            "entry_mode": mode,
            "accepted_by": MODE_LABELS[mode],
            "confirmed_by": None,
            "source_system": source_system,
            "entity_code": entity_code,
            "job_no": job_no,
            "batch_no": make_batch_no(source_system, entity_code, cursor, cursor + size),
            "window_from": cursor,
            "window_to": cursor + size,
            "record_count": size,
            "cursor_before": cursor,
            "cursor_after": cursor + size,
            "status": STATUS_WAITING,
            "origin": ORIGIN_RUNTIME,
            "confirmed_at": None,
            "created_at": now,
            "updated_at": now,
        }
        self.db.insert_receipt_ignore(receipt)
        return {
            "ok": True,
            "reused": False,
            "receipt": self._receipt_view(self.db.get_receipt(business_no) or receipt),
            "next_cursor": cursor,
            "basis_business_no": basis_no,
            "message": f"已领用窗口 [{cursor}, {cursor + size})，等待完成回执接管确认",
        }

    # ---- 完成确认：幂等 + 连续校验 + 游标核定 ----

    def confirm_receipt(
        self,
        business_no: str,
        *,
        record_count: int | None = None,
        entry_mode: str | None = None,
        job_no: str | None = None,
    ) -> dict[str, Any]:
        receipt = self.db.get_receipt(business_no)
        if receipt is None:
            return {"ok": False, "message": f"回执 {business_no} 不存在，拒绝确认未知批次"}
        if receipt["status"] == STATUS_CONFIRMED:
            # 迟到/重投：完成确认最多登记一次，原样返回首条回执。
            return {
                "ok": True,
                "deduplicated": True,
                "receipt": self._receipt_view(receipt),
                "checkpoint": self._checkpoint_view(
                    self.db.get_checkpoint(receipt["source_system"], receipt["entity_code"])),
                "message": "该批次已确认，重复补交已忽略，返回原始回执",
            }

        mode = self._current_mode(entry_mode)
        expected_cursor, _ = self._baseline_cursor(
            receipt["source_system"], receipt["entity_code"])
        if receipt["window_from"] != expected_cursor:
            return {
                "ok": False,
                "deduplicated": False,
                "receipt": self._receipt_view(receipt),
                "expected_cursor": expected_cursor,
                "message": (
                    f"窗口起点 {receipt['window_from']} 与已确认游标 {expected_cursor} "
                    "不连续，拒绝独自推进；请先补交前序批次回执"
                ),
            }

        count = receipt["record_count"] if record_count is None else max(0, int(record_count))
        count = min(count, receipt["window_to"] - receipt["window_from"])
        cursor_after = receipt["window_from"] + count
        now = utc_now()
        # accepted_by/entry_mode 保留首次受理入口，confirmed_by 记录本次确认入口，
        # 这样切换期间迟到的回执可以核对"谁受理、谁确认"。
        self.db.update_receipt(
            business_no,
            status=STATUS_CONFIRMED,
            record_count=count,
            cursor_after=cursor_after,
            confirmed_by=MODE_LABELS[mode],
            job_no=job_no or receipt["job_no"],
            origin=ORIGIN_COMPLETED,
            confirmed_at=now,
        )
        self.db.upsert_checkpoint(
            receipt["source_system"], receipt["entity_code"],
            cursor_after, business_no, ORIGIN_COMPLETED,
        )
        self._propagate(receipt, cursor_after, job_no)
        refreshed = self.db.get_receipt(business_no)
        return {
            "ok": True,
            "deduplicated": False,
            "receipt": self._receipt_view(refreshed),
            "checkpoint": self._checkpoint_view(
                self.db.get_checkpoint(receipt["source_system"], receipt["entity_code"])),
            "message": f"完成确认已登记，下次领用游标核定为 {cursor_after}",
        }

    def _propagate(self, receipt: dict[str, Any], cursor_after: int,
                   job_no: str | None) -> None:
        """把同一次完成回写到抽取作业与同步游标内存/持久行，保持三处一致。"""
        target_job = job_no or receipt["job_no"]
        for job in store.rows("record_extract"):
            same_job = target_job and job.get("作业名称") == target_job
            same_pair = job.get("源系统") == receipt["source_system"] \
                and job.get("实体编码") == receipt["entity_code"]
            if same_job or (not target_job and same_pair):
                job["status"] = "已完成"
                job["pending"] = False
                job["游标位置"] = str(cursor_after)
                store.persist_row("record_extract", job)
        for cur in store.rows("sync_cursor"):
            if cur.get("源系统") == receipt["source_system"] \
                    and cur.get("实体编码") == receipt["entity_code"]:
                cur["游标值"] = str(cursor_after)
                cur["推进时间"] = datetime.now(timezone.utc).isoformat()
                cur["回退标记"] = cur.get("回退标记") or "否"
                cur["status"] = "正常"
                store.persist_row("sync_cursor", cur)

    # ---- 回查视图 ----

    def _receipt_id(self, business_no: str) -> int:
        """跨进程稳定的数字 id：重启后同一条回执仍是同一行。"""
        return zlib.crc32(business_no.encode("utf-8"))

    def _receipt_view(self, row: dict[str, Any]) -> dict[str, Any]:
        return {
            "id": self._receipt_id(row["business_no"]),
            "业务编号": row["business_no"],
            "源系统": row["source_system"],
            "实体编码": row["entity_code"],
            "原作业号": row["job_no"] or "",
            "批次编号": row["batch_no"],
            "抽取窗口": f"[{row['window_from']}, {row['window_to']})",
            "记录数": row["record_count"],
            "受理入口": row["accepted_by"],
            "确认入口": row.get("confirmed_by") or "",
            "回执状态": row["status"],
            "断点来源": ORIGIN_TEXT.get(row["origin"], row["origin"]),
            "确认时间": (row.get("confirmed_at") or "")[:19],
            "status": row["status"],
            "pending": row["status"] == STATUS_WAITING,
            "abnormal": False,
            "_window_from": row["window_from"],
            "_window_to": row["window_to"],
            "_cursor_before": row["cursor_before"],
            "_cursor_after": row["cursor_after"],
            "_entry_mode": row["entry_mode"],
            "_origin": row["origin"],
            "_batch_no": row["batch_no"],
        }

    def _checkpoint_view(self, row: dict[str, Any] | None) -> dict[str, Any] | None:
        if row is None:
            return None
        receipt = self.db.get_receipt(row["confirmed_business_no"]) \
            if row.get("confirmed_business_no") else None
        return {
            "源系统": row["source_system"],
            "实体编码": row["entity_code"],
            "下次领用游标": row["next_cursor"],
            "核定业务编号": row["confirmed_business_no"] or "",
            "核定来源": ORIGIN_TEXT.get(row["origin"], row["origin"]),
            "更新时间": (row.get("updated_at") or "")[:19],
            "回执状态": receipt["status"] if receipt else "",
            "批次编号": receipt["batch_no"] if receipt else "",
        }

    def list_receipts_page(
        self,
        *,
        source_system: str | None = None,
        entity_code: str | None = None,
        job_no: str | None = None,
        status: str | None = None,
        business_no: str | None = None,
        page: int = 1,
        size: int = 20,
    ) -> tuple[list[dict[str, Any]], int]:
        rows = self.db.list_receipts(
            source_system=source_system, entity_code=entity_code,
            job_no=job_no, status=status, business_no=business_no,
        )
        total = len(rows)
        start = (max(1, page) - 1) * size
        return [self._receipt_view(row) for row in rows[start:start + size]], total

    # ---- 通用资源路由适配：恢复回执页只读、数据来自持久表 ----

    def list_entries(
        self,
        *,
        filters: dict[str, str] | None = None,
        keyword: str | None = None,
        status: str | None = None,
        page: int = 1,
        size: int = 20,
    ) -> tuple[list[dict[str, Any]], int]:
        raw = self.db.list_receipts(status=status)
        views = [self._receipt_view(row) for row in raw]
        for field, expected in (filters or {}).items():
            if field in self.LIST_FIELDS:
                views = [
                    row for row in views
                    if expected.casefold() in str(row.get(field, "")).casefold()
                ]
        if keyword and self.LIST_FIELDS:
            field = self.LIST_FIELDS[0]
            views = [
                row for row in views
                if keyword.casefold() in str(row.get(field, "")).casefold()
            ]
        total = len(views)
        start = (max(1, page) - 1) * size
        return views[start:start + size], total

    def get_entry(self, entry_id: int) -> dict[str, Any] | None:
        for row in self.db.list_receipts():
            if self._receipt_id(row["business_no"]) == entry_id:
                return self._receipt_view(row)
        return None

    def job_recovery_view(self, job_no: str) -> dict[str, Any]:
        """原作业号视角：区分等待接管与已确认推进，并列出同号全部回执。"""
        from app.services.record_extract import RecordExtractService

        enriched, _ = RecordExtractService().list_entries(
            filters={"作业名称": job_no})
        job = enriched[0] if enriched else next(
            (j for j in store.rows("record_extract")
             if j.get("作业名称") == job_no), None)
        receipts = self.db.list_receipts(job_no=job_no)
        return {
            "ok": True,
            "job_no": job_no,
            "job": job,
            "waiting": [self._receipt_view(r) for r in receipts
                        if r["status"] == STATUS_WAITING],
            "confirmed": [self._receipt_view(r) for r in receipts
                          if r["status"] == STATUS_CONFIRMED],
        }

    def checkpoint_list(self) -> list[dict[str, Any]]:
        return [view for view in (
            self._checkpoint_view(row) for row in self.db.list_checkpoints()
        ) if view is not None]

    def state(self) -> dict[str, Any]:
        return {
            "entry_mode": self.entry_mode(),
            "receipt_total": self.db.count_receipts(),
            "waiting": self.db.count_receipts(status=STATUS_WAITING),
            "confirmed": self.db.count_receipts(status=STATUS_CONFIRMED),
            "checkpoints": self.checkpoint_list(),
            "db_path": str(self.db.db_path),
        }

    # ---- 只读模块兜底：禁止通过通用登记/动作接口改写回执 ----

    def create_entry(self, values: dict[str, Any]) -> tuple[dict[str, Any] | None, list[str]]:
        return None, ["恢复回执由领用/确认接口生成，不允许手工登记"]

    def run_action(self, entry_id: int, action: str) -> tuple[dict[str, Any] | None, str]:
        return None, "恢复回执为只读数据，请使用断点续采接口"
