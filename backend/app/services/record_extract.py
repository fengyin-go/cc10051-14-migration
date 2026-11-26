"""记录抽取作业领域服务：管理按游标从源系统抽取主数据记录的作业调度与断点。

数据链路位置：主数据采集层，负责消费源系统登记与同步游标状态，
把抽取产物派发给标准化清洗模块。

持久化：所有状态流转立刻写回 SQLite；完成确认时与恢复回执、游标核定表
共用同一业务编号，保证重启后能按历史断点续采。
"""
from __future__ import annotations

from datetime import datetime, timezone
from typing import Any

from app.db import (
    MODE_LABELS,
    ORIGIN_COMPLETED,
    STATUS_CONFIRMED,
    make_business_no,
)
from app.services.base import BaseModuleService
from app.services.recovery import _to_int
from app.store import store


def _cursor_int(value: Any) -> int:
    return _to_int(value, 0)


class RecordExtractService(BaseModuleService):
    MODULE = "record_extract"
    ENTITY = "抽取作业"
    OPERATION_TERM = "抓取"
    LIST_FIELDS = ["作业名称", "源系统", "实体编码", "抽取范围", "游标位置"]
    REQUIRED_FIELDS = ["作业名称", "源系统", "实体编码"]
    STATUS_ORDER = ["待执行", "执行中", "已完成", "抽取失败"]
    ACTION_RULES = {"启动作业": "执行中", "重试抽取": "抽取失败"}
    NEGATIVE_ACTIONS = []

    # ---- 列表增强：把持久回执的接管状态带回抽取作业页 ----

    def list_entries(self, **kwargs: Any) -> tuple[list[dict[str, Any]], int]:
        items, total = super().list_entries(**kwargs)
        receipts = store.db.list_receipts()
        by_pair: dict[tuple[str, str], list[dict[str, Any]]] = {}
        for receipt in receipts:
            by_pair.setdefault(
                (receipt["source_system"], receipt["entity_code"]), []
            ).append(receipt)
        for row in items:
            related = by_pair.get((row.get("源系统", ""), row.get("实体编码", "")), [])
            waiting = [r for r in related if r["status"] != STATUS_CONFIRMED]
            confirmed = [r for r in related if r["status"] == STATUS_CONFIRMED]
            latest = max(related, key=lambda r: r["window_to"], default=None)
            row["接管状态"] = "等待接管" if waiting else (
                "已确认推进" if confirmed else "未接管")
            row["关联业务编号"] = latest["business_no"] if latest else ""
            row["关联回执批次"] = latest["batch_no"] if latest else ""
            row["已确认批次数"] = len(confirmed)
            row["等待接管批次数"] = len(waiting)
        return items, total

    # ---- 业务扩展：记录抽取与清洗入链 ----

    def start_with_cursor(self, entry_id: int) -> dict[str, Any]:
        """启动抽取作业，按 sync_cursor 的游标值定位起始位置。"""
        entry = store.find(self.MODULE, entry_id)
        if entry is None:
            return {"ok": False, "message": "抽取作业不存在"}
        sys_code = entry.get("源系统", "")
        cursor_row = next((c for c in store.rows("sync_cursor")
                           if c.get("源系统") == sys_code and c.get("status") == "正常"), None)
        cursor_value = str(cursor_row.get("游标值", "0")) if cursor_row else "0"
        entry["游标位置"] = cursor_value
        entry["status"] = "执行中"
        entry["pending"] = True
        store.persist_row(self.MODULE, entry)
        return {"ok": True, "cursor": cursor_value}

    def complete_and_advance(self, entry_id: int, record_count: int) -> dict[str, Any]:
        """完成抽取并推进游标，同时把同一次完成写入持久回执与核定表。"""
        entry = store.find(self.MODULE, entry_id)
        if entry is None or entry.get("status") != "执行中":
            return {"ok": False, "message": "作业不在执行中状态"}
        entry["status"] = "已完成"
        entry["pending"] = False
        cursor_before = _cursor_int(entry.get("游标位置", "0"))
        new_cursor = cursor_before + max(0, int(record_count))
        entry["游标位置"] = str(new_cursor)
        store.persist_row(self.MODULE, entry)

        # 同一次完成：恢复回执（幂等登记）+ 游标核定表 + 同步游标行。
        business_no = make_business_no(
            str(entry.get("源系统", "")), str(entry.get("实体编码", "")), cursor_before)
        now = datetime.now(timezone.utc).isoformat()
        entry_mode = store.db.get_meta("entry_mode", "legacy")
        store.db.insert_receipt_ignore({
            "business_no": business_no,
            "entry_mode": entry_mode,
            "accepted_by": MODE_LABELS.get(entry_mode, entry_mode),
            "confirmed_by": MODE_LABELS.get(entry_mode, entry_mode),
            "source_system": entry.get("源系统", ""),
            "entity_code": entry.get("实体编码", ""),
            "job_no": entry.get("作业名称", ""),
            "batch_no": f"BATCH-{entry.get('源系统', '')}-{entry.get('实体编码', '')}"
                        f"-{cursor_before}-{new_cursor}",
            "window_from": cursor_before,
            "window_to": new_cursor,
            "record_count": max(0, int(record_count)),
            "cursor_before": cursor_before,
            "cursor_after": new_cursor,
            "status": STATUS_CONFIRMED,
            "origin": ORIGIN_COMPLETED,
            "confirmed_at": now,
            "created_at": now,
            "updated_at": now,
        })
        store.db.upsert_checkpoint(
            str(entry.get("源系统", "")), str(entry.get("实体编码", "")),
            new_cursor, business_no, ORIGIN_COMPLETED)
        for cur in store.rows("sync_cursor"):
            if cur.get("源系统") == entry.get("源系统"):
                cur["游标值"] = str(new_cursor)
                cur["推进时间"] = now
                store.persist_row("sync_cursor", cur)
        return {"ok": True, "records": record_count, "cursor": str(new_cursor),
                "business_no": business_no}

    def fail_with_retry(self, entry_id: int, reason: str) -> dict[str, Any]:
        """标记抽取失败并写回游标回退标记。"""
        entry = store.find(self.MODULE, entry_id)
        if entry is None:
            return {"ok": False, "message": "抽取作业不存在"}
        entry["status"] = "抽取失败"
        entry["abnormal"] = True
        store.persist_row(self.MODULE, entry)
        for cur in store.rows("sync_cursor"):
            if cur.get("源系统") == entry.get("源系统"):
                cur["回退标记"] = "是"
                cur["status"] = "已回退"
                store.persist_row("sync_cursor", cur)
        return {"ok": False, "message": f"抽取失败: {reason}", "retry_hint": "可执行重试抽取"}

    def dispatch_cleanse(self, entry_id: int) -> int:
        """把抽取结果派发给标准化清洗模块。"""
        entry = store.find(self.MODULE, entry_id)
        if entry is None or entry.get("status") != "已完成":
            return 0
        rules = store.rows("std_cleanse")
        enabled = [r for r in rules if r.get("status") == "已启用"
                   and r.get("实体编码") == entry.get("实体编码")]
        dispatched = 0
        for rule in enabled:
            rule.setdefault("待清洗批次", []).append(entry.get("作业名称", ""))
            dispatched += 1
        return dispatched

    def consume_source_config(self, entry_id: int) -> dict[str, Any] | None:
        """读取源系统登记信息，确认抽取目标可用。"""
        entry = store.find(self.MODULE, entry_id)
        if entry is None:
            return None
        sys_code = entry.get("源系统", "")
        return next((s for s in store.rows("source_system")
                     if s.get("系统标识") == sys_code and s.get("status") == "已接入"), None)

    def batch_extract(self, sys_code: str, entity_code: str, ranges: list[str]) -> list[int]:
        """批量创建抽取作业，一次提交整组作业。"""
        jobs = store.rows(self.MODULE)
        created: list[int] = []
        for rng in ranges:
            job_id = store.next_id(self.MODULE)
            job = {
                "id": job_id,
                "作业名称": f"batch-{entity_code}-{job_id}",
                "源系统": sys_code,
                "实体编码": entity_code,
                "抽取范围": rng,
                "游标位置": "0",
                "status": "待执行",
                "pending": True,
                "abnormal": False,
            }
            jobs.append(job)
            store.persist_row(self.MODULE, job)
            created.append(job_id)
        return created
