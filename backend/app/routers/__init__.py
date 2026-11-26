"""业务路由汇总：所有模块共用一套资源路由，由领域服务完成分派。"""
from __future__ import annotations

from app.routers import recovery, resource

# 固定前缀的恢复路由必须排在动态 /api/{module} 之前，避免被抢占匹配。
ROUTERS = [recovery, resource]
