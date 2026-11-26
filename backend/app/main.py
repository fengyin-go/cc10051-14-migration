"""主数据治理与参考数据管理平台 后端服务入口。

启动：uvicorn app.main:app --host 127.0.0.1 --port 8021
健康检查：GET /api/health
"""
from __future__ import annotations

from fastapi import FastAPI, Request
from fastapi.middleware.cors import CORSMiddleware

from app.config import settings
from app.routers import ROUTERS
from app.store import store

app = FastAPI(title="主数据治理与参考数据管理平台", version="1.1.0")

app.add_middleware(
    CORSMiddleware,
    allow_origins=settings.allowed_origins,
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.middleware("http")
async def persist_after_write(request: Request, call_next):
    """写请求结束后把内存工作副本刷回 SQLite，保证重启后断点不丢。

    恢复回执与游标核定表在领域服务内已直接落库；这里兜底的是通用模块行
    （抽取作业、同步游标等）的状态流转。
    """
    response = await call_next(request)
    if (
        request.method.upper() in {"POST", "PUT", "PATCH", "DELETE"}
        and request.url.path.startswith("/api/")
        and response.status_code < 400
    ):
        store.flush()
    return response


@app.get("/api/health")
def health() -> dict[str, object]:
    """健康检查：确认服务已经监听、持久库与模块数据已经就绪。"""
    return {
        "ok": True,
        "app": settings.app_name,
        "modules": len(store.module_names()),
        "db_path": str(store.db.db_path),
    }


@app.get("/api/overview")
def overview() -> dict[str, object]:
    """运营概览：把各业务模块的待处理量汇总成看板卡片。"""
    return store.overview()


# 资源路由含 /api/{module}，必须放在 health / overview 之后注册，
# 否则固定路径会被动态路径抢先匹配。
for module in ROUTERS:
    app.include_router(module.router)
