"""断点续采持久化端到端验证。

用真实 uvicorn 子进程跑两/三段服务，中间杀掉进程重启，验证：

1. 存量断点迁移到 SQLite，且不被部署示例数据覆盖；
2. 切换持久化入口后领用窗口（CRM 客户 100 断点、4 条记录）；
3. 服务重启后迟到回执补交、重复补交幂等、原始批次身份不变；
4. 同步游标按已确认批次核定下次领用（100 -> 104 -> 108），回查同一业务编号；
5. 回滚原作业入口后，回执保留"受理入口/确认入口"两段入口信息；
6. 再次重启后全部状态仍在，重复补交仍返回原回执。

仅依赖标准库，执行：python3 tests/e2e_recovery.py
"""
from __future__ import annotations

import json
import os
import shutil
import signal
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

BACKEND_DIR = Path(__file__).resolve().parent.parent
PORT = 8031
BASE = f"http://127.0.0.1:{PORT}"
PYTHON = str(BACKEND_DIR / ".venv" / "bin" / "python")

failures: list[str] = []


def check(label: str, condition: bool, detail: object = None) -> None:
    mark = "PASS" if condition else "FAIL"
    print(f"[{mark}] {label}" + (f" -> {detail}" if detail is not None else ""))
    if not condition:
        failures.append(label)


def http(method: str, path: str, payload: dict | None = None) -> dict:
    if "?" in path:
        prefix, query = path.split("?", 1)
        pairs = urllib.parse.parse_qsl(query, keep_blank_values=True)
        path = prefix + "?" + urllib.parse.urlencode(pairs)
    data = json.dumps(payload).encode("utf-8") if payload is not None else None
    req = urllib.request.Request(
        BASE + path, data=data, method=method,
        headers={"Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            return json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        body = exc.read().decode("utf-8")
        raise AssertionError(f"{method} {path} -> {exc.code}: {body}") from exc


def wait_healthy(timeout: float = 20.0) -> None:
    deadline = time.time() + timeout
    last = ""
    while time.time() < deadline:
        try:
            body = http("GET", "/api/health")
            if body.get("ok"):
                return
        except Exception as exc:  # noqa: BLE001 - 启动期连接拒绝是预期
            last = str(exc)
        time.sleep(0.4)
    raise RuntimeError(f"服务未在 {timeout}s 内就绪：{last}")


class Server:
    def __init__(self, db_path: str) -> None:
        self.db_path = db_path
        self.proc: subprocess.Popen | None = None
        self.log = open(tempfile.mkstemp(prefix="uvicorn-", suffix=".log")[1], "w")

    def start(self) -> None:
        env = {**os.environ, "GOVERNOR_DB_PATH": self.db_path}
        self.proc = subprocess.Popen(
            [PYTHON, "-m", "uvicorn", "app.main:app",
             "--host", "127.0.0.1", "--port", str(PORT)],
            cwd=BACKEND_DIR, env=env, stdout=self.log, stderr=subprocess.STDOUT,
        )
        wait_healthy()

    def stop(self) -> None:
        assert self.proc is not None
        self.proc.send_signal(signal.SIGTERM)
        try:
            self.proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            self.proc.kill()
        self.proc = None


def main() -> int:
    workdir = tempfile.mkdtemp(prefix="e2e-gov-")
    db_path = str(Path(workdir) / "governor.db")
    print(f"DB = {db_path}")
    server = Server(db_path)

    try:
        # ---------- 阶段一：旧服务（原作业入口）建存量、迁移、切换、领用 ----------
        server.start()
        print("\n== 阶段一：存量准备 -> 迁移 -> 切换持久化入口 -> 领用窗口 ==")
        health = http("GET", "/api/health")
        check("健康检查返回持久库路径", health["db_path"] == db_path, health)

        http("POST", "/api/source_system", {"values": {
            "系统标识": "CRM", "系统名称": "CRM客户源", "数据域": "客户",
            "同步频率": "每日", "责任人": "数据工程组"}})
        http("POST", "/api/sync_cursor", {"values": {
            "源系统": "CRM", "实体编码": "CUSTOMER", "游标值": "100",
            "推进时间": "2026-11-26T10:00:00", "回退标记": "否"}})
        http("POST", "/api/record_extract", {"values": {
            "作业名称": "JOB-CRM-CUST", "源系统": "CRM", "实体编码": "CUSTOMER",
            "抽取范围": "窗口100-104", "游标位置": "100"}})

        cursors = http("GET", "/api/sync_cursor?源系统=CRM&实体编码=CUSTOMER")
        check("迁移前 CRM 游标存量为 100",
              cursors["total"] == 1 and cursors["items"][0]["游标值"] == "100",
              cursors["items"])
        jobs_before = http("GET", "/api/record_extract")
        check("抽取作业含 3 条示例 + 1 条 CRM 存量", jobs_before["total"] == 4,
              jobs_before["total"])

        migration = http("POST", "/api/recovery/migrate")
        check("迁移新增 1 个核定断点",
              migration["ok"] and len(migration["migrated_checkpoints"]) == 1,
              migration)
        migration_again = http("POST", "/api/recovery/migrate")
        check("再次迁移不覆盖存量", migration_again["migrated_checkpoints"] == [],
              migration_again)

        checkpoints = http("GET", "/api/recovery/checkpoints")["items"]
        crm_cp = next(c for c in checkpoints
                      if c["源系统"] == "CRM" and c["实体编码"] == "CUSTOMER")
        check("核定游标保存实际断点 100，来源为存量迁移",
              crm_cp["下次领用游标"] == 100 and crm_cp["核定来源"] == "存量迁移",
              crm_cp)

        mode = http("POST", "/api/recovery/entry-mode",
                    {"mode": "persisted", "reason": "上线切换"})
        check("切换到持久化入口", mode["ok"] and mode["label"] == "持久化入口", mode)

        claim = http("POST", "/api/recovery/claim", {
            "source_system": "CRM", "entity_code": "CUSTOMER",
            "job_no": "JOB-CRM-CUST", "size": 4})
        bno = claim["receipt"]["业务编号"]
        check("领用窗口业务编号 RCV-CRM-CUSTOMER-100 且等待接管",
              claim["ok"] and bno == "RCV-CRM-CUSTOMER-100"
              and claim["receipt"]["回执状态"] == "等待接管"
              and claim["receipt"]["受理入口"] == "持久化入口",
              claim["receipt"])
        check("领用窗口为 [100, 104)", claim["receipt"]["抽取窗口"] == "[100, 104)")

        job_view = http("GET", "/api/recovery/jobs/JOB-CRM-CUST")
        check("原作业号视角能看到 1 个等待接管回执",
              len(job_view["waiting"]) == 1 and not job_view["waiting"][0]["确认时间"],
              job_view)

        jobs_page = http("GET", "/api/record_extract?源系统=CRM")
        crm_job = next(j for j in jobs_page["items"] if j["作业名称"] == "JOB-CRM-CUST")
        check("抽取作业页区分等待接管并带同一业务编号",
              crm_job["接管状态"] == "等待接管"
              and crm_job["关联业务编号"] == "RCV-CRM-CUSTOMER-100"
              and crm_job["等待接管批次数"] == 1, crm_job)

        server.stop()
        check("SQLite 文件已落盘", Path(db_path).exists())

        # ---------- 阶段二：重启服务，迟到 4 条回执补交、幂等、再领用 ----------
        print("\n== 阶段二：重启服务，迟到回执补交并再次领用 ==")
        server.start()
        health2 = http("GET", "/api/health")
        check("重启后健康且仍用同一持久库", health2["db_path"] == db_path)

        mode_after = http("GET", "/api/recovery/entry-mode")
        check("入口模式跨重启保持持久化", mode_after["mode"] == "persisted", mode_after)

        jobs_after = http("GET", "/api/record_extract")
        check("重启后示例数据未覆盖、CRM 作业仍在（仍 4 条）",
              jobs_after["total"] == 4, jobs_after["total"])
        cursors_after = http("GET", "/api/sync_cursor?源系统=CRM")
        check("重启后 CRM 游标存量仍为 100",
              cursors_after["items"][0]["游标值"] == "100")

        waiting = http("GET", "/api/recovery/receipts?status=等待接管")
        check("重启后等待接管回执仍可回读",
              waiting["total"] == 1
              and waiting["items"][0]["业务编号"] == "RCV-CRM-CUSTOMER-100",
              waiting["items"])

        # 迟到的 4 条完成回执在重启后补交
        confirm = http("POST", "/api/recovery/receipts/resubmit",
                       {"business_no": bno, "job_no": "JOB-CRM-CUST"})
        check("迟到回执补交成功且核定下次领用 104",
              confirm["ok"] and confirm["receipt"]["回执状态"] == "已确认"
              and confirm["checkpoint"]["下次领用游标"] == 104
              and confirm["receipt"]["确认入口"] == "持久化入口",
              confirm)
        batch_identity = confirm["receipt"]["批次编号"]

        # 重复补交：最多登记一次，返回原回执
        dup = http("POST", "/api/recovery/receipts/resubmit", {"business_no": bno})
        check("重复补交幂等，返回原回执",
              dup["ok"] and dup.get("deduplicated") is True
              and dup["receipt"]["业务编号"] == bno
              and dup["receipt"]["批次编号"] == batch_identity, dup)

        receipts_total = http("GET", "/api/recovery/receipts")["total"]
        check("回执总数未因重复补交增加（迁移1 + 窗口100 = 2）",
              receipts_total == 2, receipts_total)

        # 再次领用：按已确认批次核定，从 104 继续
        claim2 = http("POST", "/api/recovery/claim", {
            "source_system": "CRM", "entity_code": "CUSTOMER",
            "job_no": "JOB-CRM-CUST", "size": 4})
        check("下次领用从 104 继续",
              claim2["next_cursor"] == 104
              and claim2["receipt"]["业务编号"] == "RCV-CRM-CUSTOMER-104",
              claim2["receipt"])
        reuse = http("POST", "/api/recovery/claim", {
            "source_system": "CRM", "entity_code": "CUSTOMER",
            "job_no": "JOB-CRM-CUST", "size": 4})
        check("重复领用同一窗口返回原回执而非新建",
              reuse.get("reused") is True
              and reuse["receipt"]["业务编号"] == "RCV-CRM-CUSTOMER-104", reuse)

        cursor_page = http("GET", "/api/sync_cursor?源系统=CRM")
        crm_cursor = cursor_page["items"][0]
        check("同步游标页按同一业务编号核定，且不把存量当新建",
              crm_cursor["持久核定游标"] == 104
              and crm_cursor["核定业务编号"] == "RCV-CRM-CUSTOMER-100"
              and crm_cursor["下次领用"] == 104, crm_cursor)

        lookup = http("GET", "/api/recovery/receipts?business_no=RCV-CRM-CUSTOMER-100")
        check("按业务编号回查到已确认批次与原始批次身份",
              lookup["total"] == 1
              and lookup["items"][0]["批次编号"] == batch_identity
              and lookup["items"][0]["回执状态"] == "已确认", lookup["items"])

        generic_page = http("GET", "/api/recovery_receipt?keyword=RCV-CRM-CUSTOMER-100")
        check("恢复回执模块页（通用资源路由）可查到同一条",
              generic_page["total"] == 1
              and generic_page["items"][0]["业务编号"] == "RCV-CRM-CUSTOMER-100",
              generic_page)

        # ---------- 阶段三：回滚原作业入口，受理/确认入口分段可核对 ----------
        print("\n== 阶段三：回滚原作业入口，104 回执由原入口确认 ==")
        rb = http("POST", "/api/recovery/entry-mode",
                  {"mode": "legacy", "reason": "切换回滚演练"})
        check("回滚到原作业入口", rb["ok"] and rb["label"] == "原作业入口", rb)

        confirm104 = http("POST", "/api/recovery/receipts/resubmit",
                          {"business_no": "RCV-CRM-CUSTOMER-104",
                           "job_no": "JOB-CRM-CUST"})
        check("104 批次确认后下次领用核定为 108",
              confirm104["ok"] and confirm104["checkpoint"]["下次领用游标"] == 108,
              confirm104["checkpoint"])
        check("受理入口保留持久化、确认入口为原作业入口（可核对谁受理）",
              confirm104["receipt"]["受理入口"] == "持久化入口"
              and confirm104["receipt"]["确认入口"] == "原作业入口",
              confirm104["receipt"])

        claim3 = http("POST", "/api/recovery/claim", {
            "source_system": "CRM", "entity_code": "CUSTOMER",
            "job_no": "JOB-CRM-CUST", "size": 4})
        check("回滚后仍按持久核定表从 108 领用",
              claim3["next_cursor"] == 108
              and claim3["receipt"]["业务编号"] == "RCV-CRM-CUSTOMER-108",
              claim3["receipt"])

        jobs_final = http("GET", "/api/record_extract?源系统=CRM")
        crm_job2 = next(j for j in jobs_final["items"] if j["作业名称"] == "JOB-CRM-CUST")
        check("抽取作业页同时区分已确认推进与等待接管（迁移/100/104 已确认，108 等待）",
              crm_job2["接管状态"] == "等待接管"
              and crm_job2["已确认批次数"] == 3
              and crm_job2["等待接管批次数"] == 1
              and crm_job2["关联业务编号"] == "RCV-CRM-CUSTOMER-108", crm_job2)

        server.stop()

        # ---------- 阶段四：再次重启，全部持久状态仍在且幂等不丢 ----------
        print("\n== 阶段四：第二次重启，核验持久状态与幂等 ==")
        server.start()
        state = http("GET", "/api/recovery/state")
        check("重启后入口模式仍为原作业入口",
              state["entry_mode"]["mode"] == "legacy", state["entry_mode"])
        check("重启后回执总数保持 4（迁移+100+104+108），已确认2、等待1",
              state["receipt_total"] == 4 and state["confirmed"] == 3
              and state["waiting"] == 1, state)

        cp_final = http("GET", "/api/recovery/checkpoints")["items"]
        crm_final = next(c for c in cp_final
                         if c["源系统"] == "CRM" and c["实体编码"] == "CUSTOMER")
        check("重启后核定游标 108 且回查业务编号为 104 回执",
              crm_final["下次领用游标"] == 108
              and crm_final["核定业务编号"] == "RCV-CRM-CUSTOMER-104"
              and crm_final["回执状态"] == "已确认", crm_final)

        dup_after_restart = http("POST", "/api/recovery/receipts/resubmit",
                                 {"business_no": "RCV-CRM-CUSTOMER-100"})
        check("重启后重复补交仍返回原回执，不重复登记",
              dup_after_restart.get("deduplicated") is True
              and dup_after_restart["receipt"]["批次编号"] == batch_identity,
              dup_after_restart)
        total_still = http("GET", "/api/recovery/receipts")["total"]
        check("回执总数仍为 4", total_still == 4, total_still)

        export_resp = urllib.request.urlopen(
            urllib.request.Request(BASE + "/api/recovery_receipt/export"),
            timeout=10,
        ).read().decode("utf-8")
        check("恢复回执支持 CSV 导出且含业务编号列",
              "业务编号" in export_resp and "RCV-CRM-CUSTOMER-100" in export_resp)

    finally:
        server.stop()
        shutil.rmtree(workdir, ignore_errors=True)

    print("\n" + ("=" * 48))
    if failures:
        print(f"E2E 失败 {len(failures)} 项：{failures}")
        return 1
    print("E2E 全部通过：断点持久化、重启续采、幂等回执、入口回滚均符合预期")
    return 0


if __name__ == "__main__":
    sys.exit(main())
