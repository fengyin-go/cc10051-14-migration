"""数据仓库：SQLite 持久化 + 内存工作副本。

历史实现把全部行放在进程内存里，重启即丢，操作台会从头领取。现在启动时先从
SQLite 装载真实断点；数据库为空（首次部署）才写入 ``seed.py`` 的示例数据并立刻
落盘。内存副本继续承担原有列表/检索语义，所有变更通过 :meth:`Store.persist_row`
与 :meth:`Store.flush` 写回，保证服务重启后按历史断点续采，而不是被示例数据覆盖。
"""
from __future__ import annotations

from typing import Any

from app.db import Database
from app.seed import SEED_ROWS


class Store:
    def __init__(self, database: Database | None = None) -> None:
        self.db = database or Database()
        self._tables: dict[str, list[dict[str, Any]]] = self.db.load_module_rows()
        self._seed_if_empty()

    def _seed_if_empty(self) -> None:
        """仅在数据库与内存都为空时写入示例数据；绝不覆盖存量断点。"""
        if self._tables or self.db.count_module_rows() > 0:
            return
        for name, rows in SEED_ROWS.items():
            seeded = [dict(row) for row in rows]
            self._tables[name] = seeded
            for row in seeded:
                self.db.upsert_module_row(name, int(row.get("id", 0)), row)

    def module_names(self) -> list[str]:
        return sorted(self._tables)

    def rows(self, module: str) -> list[dict[str, Any]]:
        return self._tables.setdefault(module, [])

    def find(self, module: str, entry_id: int) -> dict[str, Any] | None:
        for row in self.rows(module):
            if int(row.get("id", 0)) == entry_id:
                return row
        return None

    def next_id(self, module: str) -> int:
        return max((int(row.get("id", 0)) for row in self.rows(module)), default=0) + 1

    def persist_row(self, module: str, row: dict[str, Any]) -> None:
        """单行落盘：领域服务每次状态流转后调用。"""
        self.db.upsert_module_row(module, int(row.get("id", 0)), row)

    def flush(self) -> None:
        """把内存工作副本全量刷回持久表，配合写请求中间件兜底。"""
        for module, rows in self._tables.items():
            for row in rows:
                self.db.upsert_module_row(module, int(row.get("id", 0)), row)

    def overview(self) -> dict[str, object]:
        modules: list[dict[str, object]] = []
        for name in self.module_names():
            rows = self.rows(name)
            modules.append({
                "name": name,
                "created": len(rows),
                "pending": sum(1 for row in rows if row.get("pending")),
                "abnormal": sum(1 for row in rows if row.get("abnormal")),
            })
        cards = [
            {"label": "业务模块", "value": len(modules)},
            {"label": "今日新增", "value": sum(int(item["created"]) for item in modules)},
            {"label": "待处理", "value": sum(int(item["pending"]) for item in modules)},
            {"label": "异常量", "value": sum(int(item["abnormal"]) for item in modules)},
        ]
        return {"cards": cards, "modules": modules}


# 进程级单例：测试代码可通过 Store(database=...) 构造隔离实例。
store = Store()
