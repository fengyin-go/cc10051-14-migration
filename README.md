# 主数据治理与参考数据管理平台

覆盖主数据抽取、标准化清洗、去重合并、金记录发布与下游订阅分发的治理平台

这是一个前后端分离的管理平台：前端 Vue 3 + Vite + TypeScript，后端 FastAPI（Python）。
两边各自独立启动，前端 dev server 已关掉自动打开页面，启动后按终端打印的地址手工打开。

## 目录结构

```text
.
├── frontend/                 Vue 3 + Vite + TypeScript 前端
│   ├── src/views/WorkbenchView.vue|tsx  全部模块共享工作台
│   ├── src/data/modules.ts              业务模块配置（含只读恢复回执）
│   ├── src/api/              统一请求封装
│   └── vite.config.ts        dev server 配置（open: false）
├── backend/                  FastAPI（Python） 后端
│   ├── app/routers/resource.py  通用查询/导出/登记/动作接口
│   ├── app/routers/recovery.py  断点续采：领用/补交/迁移/入口切换
│   ├── app/services/<key>.py    每个模块独立领域逻辑
│   ├── app/services/recovery.py 恢复回执与游标核定（幂等、断链保护）
│   ├── app/services/base.py     共享服务骨架
│   ├── app/db.py             SQLite 持久化（回执、核定游标、入口模式）
│   ├── app/store.py          SQLite + 内存工作副本，重启不丢断点
│   ├── app/seed.py           仅首次部署写入的示例数据
│   └── tests/e2e_recovery.py 真实重启进程的端到端验证脚本
├── .gitignore
└── docker-compose.yml
```

## 断点续采与持久化

抽取进度原先只在进程内存里，本地服务重启后操作台会从头领取。现在断点数据
落在 SQLite（默认 `backend/data/governor.db`，可用环境变量 `GOVERNOR_DB_PATH`
改路径），包含四张持久表：

- `module_rows`：各业务模块完整行，写请求结束后统一刷盘，重启按历史断点续采；
- `recovery_receipts`：抽取窗口恢复回执，业务编号（来源+实体+窗口起点）唯一；
- `cursor_checkpoints`：按**已确认**回执核定的下次领用游标，可回查同一业务编号；
- `recovery_meta`：受理入口模式（原作业入口 `legacy` / 持久化入口 `persisted`）。

关键约定：

- **迁移不覆盖存量**：`POST /api/recovery/migrate` 只补缺，无法解析为游标的
  示例文本直接跳过，绝不用部署示例数据冲掉实际确认的断点；
- **完成确认最多登记一次**：重复补交/重投按业务编号返回首条回执
  （`deduplicated=true`），原始批次编号不变；
- **游标不独自推进**：确认窗口起点必须与已核定游标连续，断链直接拒绝，
  避免推进到没有可回读批次的位置；
- **切换与回滚保留原作业号**：回执同时记录"受理入口"（首次领用）与
  "确认入口"（本次确认），切换期间迟到回执可核对由哪个入口受理。

恢复接口前缀 `/api/recovery`：`/migrate`、`/claim`、`/receipts/confirm`、
`/receipts/resubmit`、`/receipts`、`/receipts/{business_no}`、`/jobs/{job_no}`、
`/checkpoints`、`/entry-mode`、`/state`。恢复回执同时作为只读模块挂在
`/api/recovery_receipt`，前端"恢复回执"页可直接回查。

端到端验证（会在临时目录建库、起三次真实服务、杀进程重启两次）：

```bash
cd backend
.venv/bin/python tests/e2e_recovery.py
```

## 启动

### 后端

```bash
cd backend
python3 -m venv .venv && .venv/bin/pip install -r requirements.txt
./run.sh
```

健康检查：`curl http://127.0.0.1:8021/api/health`

### 前端

```bash
cd frontend
npm ci
npm run dev
```

前端默认监听 `http://127.0.0.1:5201/`，dev server 不会自动打开浏览器，
需要自己访问。`/api` 由 vite 代理到后端 `http://127.0.0.1:8021`。

## 业务模块

| 模块 | 目录 | 业务对象 | 主要字段 |
| --- | --- | --- | --- |
| 源系统登记 | `source_system` | 源系统 | 系统标识、系统名称、数据域 |
| 主数据实体 | `entity_model` | 实体定义 | 实体编码、实体名称、唯一键规则 |
| 记录抽取作业 | `record_extract` | 抽取作业 | 作业名称、源系统、实体编码 |
| 标准化清洗 | `std_cleanse` | 清洗规则 | 规则名称、实体编码、清洗阶段 |
| 重复检测器 | `dup_detect` | 检测结果 | 检测批次、实体编码、候选组数 |
| 金记录合并 | `golden_merge` | 合并任务 | 合并任务、实体编码、候选组 |
| 金记录发布 | `golden_publish` | 发布批次 | 发布批次、实体编码、金记录数 |
| 下游订阅方 | `subscriber_mgr` | 订阅方 | 订阅方标识、订阅实体、分发格式 |
| 分发任务 | `dist_task` | 分发批次 | 分发批次、订阅方、记录范围 |
| 血缘关系图 | `lineage_graph` | 血缘边 | 血缘边标识、上游节点、下游节点 |
| 质量规则库 | `quality_rule` | 质量规则 | 规则名称、实体编码、检查维度 |
| 质量报告 | `quality_result` | 质量结果 | 报告批次、实体编码、检查总数 |
| 合并复核队列 | `merge_review` | 复核记录 | 记录编号、候选组、复核结论 |
| 版本回滚器 | `version_rollback` | 回滚任务 | 回滚任务、目标版本、回滚原因 |
| 同步游标 | `sync_cursor` | 游标记录 | 源系统、实体编码、游标值 |
| 标识交叉映射 | `id_cross_map` | 交叉映射 | 映射批次、源系统标识、金记录标识 |
| 分发回执中心 | `dist_receipt` | 回执记录 | 回执编号、分发批次、订阅方 |
| 实体变更审批 | `model_change` | 变更单 | 变更单号、实体编码、变更内容 |
| 治理看板数据 | `stats_overview` | 统计快照 | 统计时间、实体编码、金记录数 |
| 参考数据管理 | `ref_data_mgr` | 参考数据集 | 数据集编码、数据集名称、码值条目 |

## 约定

- 全部模块共享`frontend/src/views/WorkbenchView.vue|tsx`和一套资源路由。
- 每个模块仍保留独立`backend/app/services/<模块>.py`；纯前端保留
  `frontend/src/domain/<模块>.ts`，用于承载真实业务差异并维持36题位容量。
- 列表接口统一返回 `{ items, total, page, size }`，动作接口统一返回 `{ ok, message }`。
- 状态流转只允许在 `app/services` 里改，路由层不做业务判断。

领域：数据工程
子方向：数仓与数据湖
