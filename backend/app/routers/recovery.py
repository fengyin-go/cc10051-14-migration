"""断点续采恢复路由。

围绕持久化回执与游标核定表提供：存量迁移、窗口领用、完成确认（幂等补交）、
入口切换/回滚、按业务编号与原作业号回查。路径独立于通用资源路由，避免被
``/api/{module}`` 的动态段抢占。
"""
from __future__ import annotations

from typing import Any

from fastapi import APIRouter
from pydantic import BaseModel

from app.db import MODE_LABELS
from app.services.recovery import DEFAULT_WINDOW_SIZE, RecoveryService

router = APIRouter(prefix="/api/recovery", tags=["断点续采"])

recovery_service = RecoveryService()


class ClaimPayload(BaseModel):
    source_system: str
    entity_code: str
    job_no: str | None = None
    size: int = DEFAULT_WINDOW_SIZE
    entry_mode: str | None = None


class ConfirmPayload(BaseModel):
    business_no: str
    record_count: int | None = None
    entry_mode: str | None = None
    job_no: str | None = None


class ModePayload(BaseModel):
    mode: str
    reason: str = ""


class ResubmitPayload(BaseModel):
    """旧入口已受理作业的迟到回执重投：携带原批次身份。"""
    business_no: str
    entry_mode: str | None = None
    job_no: str | None = None


@router.post("/migrate")
def migrate_breakpoints() -> dict[str, Any]:
    """把存量内存断点迁移到 SQLite，只补缺、不覆盖。"""
    return recovery_service.migrate_breakpoints()


@router.post("/claim")
def claim_window(payload: ClaimPayload) -> dict[str, Any]:
    return recovery_service.claim_window(
        payload.source_system,
        payload.entity_code,
        job_no=payload.job_no,
        size=payload.size,
        entry_mode=payload.entry_mode,
    )


@router.post("/receipts/confirm")
def confirm_receipt(payload: ConfirmPayload) -> dict[str, Any]:
    return recovery_service.confirm_receipt(
        payload.business_no,
        record_count=payload.record_count,
        entry_mode=payload.entry_mode,
        job_no=payload.job_no,
    )


@router.post("/receipts/resubmit")
def resubmit_receipt(payload: ResubmitPayload) -> dict[str, Any]:
    """切换期间旧入口作业重投：同一业务编号只登记一次，返回原回执。"""
    return recovery_service.confirm_receipt(
        payload.business_no,
        entry_mode=payload.entry_mode,
        job_no=payload.job_no,
    )


@router.get("/receipts")
def list_receipts(
    source_system: str | None = None,
    entity_code: str | None = None,
    job_no: str | None = None,
    status: str | None = None,
    business_no: str | None = None,
    page: int = 1,
    size: int = 20,
) -> dict[str, Any]:
    items, total = recovery_service.list_receipts_page(
        source_system=source_system,
        entity_code=entity_code,
        job_no=job_no,
        status=status,
        business_no=business_no,
        page=page,
        size=size,
    )
    return {"items": items, "total": total, "page": page, "size": size}


@router.get("/receipts/{business_no}")
def get_receipt(business_no: str) -> dict[str, Any]:
    receipt = recovery_service.db.get_receipt(business_no)
    if receipt is None:
        return {"ok": False, "message": f"回执 {business_no} 不存在"}
    return {"ok": True, "receipt": recovery_service._receipt_view(receipt)}


@router.get("/jobs/{job_no}")
def job_recovery_view(job_no: str) -> dict[str, Any]:
    return recovery_service.job_recovery_view(job_no)


@router.get("/checkpoints")
def checkpoint_list() -> dict[str, Any]:
    """游标页回查：下次领用游标与已确认批次一一对应。"""
    return {"items": recovery_service.checkpoint_list(),
            "total": len(recovery_service.checkpoint_list())}


@router.get("/entry-mode")
def get_entry_mode() -> dict[str, Any]:
    return recovery_service.entry_mode()


@router.post("/entry-mode")
def set_entry_mode(payload: ModePayload) -> dict[str, Any]:
    if payload.mode not in MODE_LABELS:
        return {"ok": False, "message": f"未知入口：{payload.mode}"}
    return recovery_service.set_entry_mode(payload.mode, payload.reason)


@router.get("/state")
def recovery_state() -> dict[str, Any]:
    return recovery_service.state()
