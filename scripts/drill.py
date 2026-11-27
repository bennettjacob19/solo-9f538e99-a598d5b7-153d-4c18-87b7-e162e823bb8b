#!/usr/bin/env python3
"""端到端本地演练（仅用标准库）。

覆盖两大块：

A. 单轮固件升级全流程（轮次 1）：
   初始化 -> 拒绝路径 -> 受理组合 -> 单步传写 -> 重启仍启旧区 ->
   SIGKILL 进程后续装 -> 末步 SHA-256 -> 试启动 -> 未确认回退 ->
   全 same 复装并 confirm -> 篡改分区验证失败门。

B. 多轮次与分批回收（核心新增）：
   - 再次初始化开新轮，旧轮封存；新轮只认本轮分区/会话/日志，旧轮会话 404；
   - 初始化失败不影响原安装；
   - 暂停回收期间照常传写、试启动、再次初始化；
   - 每批逐条访问合计 ≤128，可查看实访问条数与待回收状态；
   - 回收释放空间进入 SQLite freelist 供新安装复用；
   - 进程重启后接续最后一次成功初始化的轮次与回收进度；
   - 无 round_id 的旧 SQLite 卷（v0）自动迁移到轮次 1 并直接续装。

用法：python3 scripts/drill.py
"""

from __future__ import annotations

import json
import os
import sqlite3
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from app import firmware as fw  # noqa: E402

PORT = int(os.environ.get("DRILL_PORT", "8791"))
LEGACY_PORT = PORT + 1
BASE = f"http://127.0.0.1:{PORT}"
PAGE = fw.PAGE_SIZE
N_PAGES = 6

CHECKS: list[tuple[str, bool, str]] = []


def check(name: str, cond: bool, detail: str = "") -> None:
    CHECKS.append((name, bool(cond), detail))
    mark = "PASS" if cond else "FAIL"
    print(f"  [{mark}] {name}" + (f" — {detail}" if detail and not cond else ""))
    if not cond:
        raise AssertionError(f"{name}: {detail}")


def info(msg: str) -> None:
    print(f"\n=== {msg} ===")


def call(method: str, path: str, body=None, base: str = BASE):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(
        base + path,
        data=data,
        method=method,
        headers={"Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(req, timeout=20) as resp:
            return resp.status, json.loads(resp.read().decode())
    except urllib.error.HTTPError as exc:
        try:
            payload = json.loads(exc.read().decode())
        except Exception:  # noqa: BLE001
            payload = {}
        return exc.code, payload


def wait_health(port: int, timeout_s: float = 40.0) -> None:
    base = f"http://127.0.0.1:{port}"
    deadline = time.time() + timeout_s
    last = None
    while time.time() < deadline:
        try:
            code, payload = call("GET", "/api/health", base=base)
            if code == 200 and payload.get("ok"):
                return
        except Exception as exc:  # noqa: BLE001
            last = exc
        time.sleep(0.4)
    raise RuntimeError(f"server did not become healthy: {last}")


def start_server(db_path: str, log_path: Path, port: int):
    logf = open(log_path, "ab", buffering=0)
    env = {**os.environ, "DB_PATH": db_path, "RECLAIM_INTERVAL_S": "3600"}
    proc = subprocess.Popen(
        [
            sys.executable, "-m", "uvicorn", "app.main:app",
            "--host", "127.0.0.1", "--port", str(port),
        ],
        cwd=str(ROOT),
        env=env,
        stdout=logf,
        stderr=subprocess.STDOUT,
    )
    wait_health(port)
    return proc, logf


def kill_server(proc, logf) -> None:
    proc.kill()  # 硬杀，模拟进程/服务重启
    try:
        proc.wait(timeout=8)
    except subprocess.TimeoutExpired:
        proc.wait(timeout=5)
    logf.close()


def patterned_page(idx: int, tag: str) -> bytes:
    p = bytearray(PAGE)
    header = f"{tag}-p{idx:02d}".encode().ljust(24, b"=")
    p[:24] = header
    for j in range(24, PAGE):
        p[j] = (j * 31 + idx * 17) & 0xFF
    return bytes(p)


def build_images():
    image_a = b"".join(patterned_page(i, "A1") for i in range(N_PAGES))
    image_b = b"".join(patterned_page(i, "B0") for i in range(N_PAGES))

    target = bytearray(image_a)
    target[40] ^= 0x01
    target[41] ^= 0x80
    target[42] = (target[42] + 7) & 0xFF
    target[2 * PAGE : 3 * PAGE] = fw.page_of(image_b, 2)
    seed = 0x12345678
    for j in range(PAGE):
        seed = (1103515245 * seed + 12345) & 0xFFFFFFFF
        target[(N_PAGES - 1) * PAGE + j] = (seed >> 16) & 0xFF
    return image_a, image_b, bytes(target)


# --------------------------------------------------------------------------- #
# v0 旧卷构造（无 round_id 的历史 schema）
# --------------------------------------------------------------------------- #

V0_SCHEMA = """
CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
CREATE TABLE partitions (slot TEXT PRIMARY KEY, data BLOB NOT NULL, updated_at TEXT NOT NULL);
CREATE TABLE sessions (
    id TEXT PRIMARY KEY, target_slot TEXT NOT NULL, base_slot TEXT NOT NULL,
    page_size INTEGER NOT NULL, page_count INTEGER NOT NULL, target_sha256 TEXT NOT NULL,
    target_blob BLOB NOT NULL, max_transfer_bytes INTEGER NOT NULL,
    max_base_reads INTEGER NOT NULL, status TEXT NOT NULL,
    total_transfer_bytes INTEGER NOT NULL, total_base_reads INTEGER NOT NULL,
    transferred_bytes INTEGER NOT NULL DEFAULT 0, base_reads INTEGER NOT NULL DEFAULT 0,
    verify_ok INTEGER, verify_detail TEXT, created_at TEXT NOT NULL, updated_at TEXT NOT NULL
);
CREATE TABLE plan_pages (
    session_id TEXT NOT NULL REFERENCES sessions(id), idx INTEGER NOT NULL,
    method TEXT NOT NULL, payload BLOB, payload_len INTEGER NOT NULL DEFAULT 0,
    cost_bytes INTEGER NOT NULL, cost_reads INTEGER NOT NULL,
    raw_option_bytes INTEGER, xor_option_bytes INTEGER,
    status TEXT NOT NULL, restored_sha12 TEXT, updated_at TEXT,
    PRIMARY KEY (session_id, idx)
);
CREATE TABLE boot_events (
    id INTEGER PRIMARY KEY AUTOINCREMENT, at TEXT NOT NULL, event_type TEXT NOT NULL,
    selected_slot TEXT, boot_role TEXT, reason TEXT, summary_json TEXT NOT NULL
);
"""


def make_v0_db(path: str, image_a: bytes, image_b: bytes) -> str:
    conn = sqlite3.connect(path)
    try:
        conn.executescript(V0_SCHEMA)
        conn.execute("INSERT INTO partitions(slot,data,updated_at) VALUES(?,?,?)",
                     ("A", image_a, "t0"))
        conn.execute("INSERT INTO partitions(slot,data,updated_at) VALUES(?,?,?)",
                     ("B", image_b, "t0"))
        # 一个进行中的安装：第 0 页已写，第 1 页待传
        conn.execute(
            "INSERT INTO sessions(id,target_slot,base_slot,page_size,page_count,"
            "target_sha256,target_blob,max_transfer_bytes,max_base_reads,status,"
            "total_transfer_bytes,total_base_reads,transferred_bytes,base_reads,"
            "created_at,updated_at) VALUES('inst_legacy','B','A',256,?,'sha',?,"
            "4096,16,'installing',512,1,256,0,'t0','t0')",
            (N_PAGES, image_b),
        )
        conn.execute(
            "INSERT INTO plan_pages(session_id,idx,method,payload,payload_len,"
            "cost_bytes,cost_reads,status,updated_at)"
            " VALUES('inst_legacy',0,'raw',?,256,256,0,'written','t0')",
            (fw.page_of(image_b, 0),),
        )
        conn.execute(
            "INSERT INTO plan_pages(session_id,idx,method,payload,payload_len,"
            "cost_bytes,cost_reads,status,updated_at)"
            " VALUES('inst_legacy',1,'raw',?,256,256,0,'pending','t0')",
            (fw.page_of(image_b, 1),),
        )
        conn.execute(
            "INSERT INTO boot_events(at,event_type,selected_slot,boot_role,reason,"
            "summary_json) VALUES('t0','init','A','confirmed','legacy init','{}')"
        )
        conn.executemany(
            "INSERT INTO meta(key,value) VALUES(?,?)",
            [
                ("initialized", "1"),
                ("confirmed_slot", "A"),
                ("boot_phase", "normal"),
                ("active_session_id", "inst_legacy"),
            ],
        )
        conn.commit()
    finally:
        conn.close()
    return path


def main() -> int:
    tmp = Path(tempfile.mkdtemp(prefix="gw-drill-"))
    db_path = str(tmp / "drill.db")
    log_path = tmp / "uvicorn.log"
    print(f"临时数据库: {db_path}")
    print(f"服务日志:   {log_path}")

    image_a, image_b, target = build_images()
    sha_a = fw.sha256_hex(image_a)
    sha_b = fw.sha256_hex(image_b)
    sha_t = fw.sha256_hex(target)

    proc, logf = start_server(db_path, log_path, PORT)
    try:
        # ================================================================== #
        # A. 单轮全流程（轮次 1）
        # ================================================================== #
        info("1. 初始化 A/B，默认从 A 启动（轮次 1）")
        code, resp = call("POST", "/api/admin/init", {
            "image_a_hex": image_a.hex(),
            "image_b_hex": image_b.hex(),
        })
        check("init 200", code == 200, f"code={code} {resp}")
        check("首轮 round_id=1", resp["round_id"] == 1)
        check("confirmed_slot=A", resp["boot_state"]["confirmed_slot"] == "A")
        check("A 摘要正确", resp["partitions"]["A"]["sha256"] == sha_a)
        check("B 摘要正确", resp["partitions"]["B"]["sha256"] == sha_b)

        code, st = call("GET", "/api/boot/state")
        check("boot state round1/normal/A",
              st["round_id"] == 1 and st["confirmed_slot"] == "A"
              and st["boot_phase"] == "normal")

        info("2. 非法镜像与不等长目标被拒绝")
        bad17 = b"\x5a" * (17 * PAGE)
        code, resp = call("POST", "/api/admin/init", {
            "image_a_hex": bad17.hex(), "image_b_hex": image_b.hex(),
        })
        check("17 页镜像 422", code == 422 and resp["detail"]["code"] == "INVALID_IMAGE")
        code, st = call("GET", "/api/boot/state")
        check("非法 init 后仍是轮次 1/A",
              st["round_id"] == 1 and st["confirmed_slot"] == "A")

        code, resp = call("POST", "/api/installs/plan", {
            "target_image_hex": (b"\x00" * PAGE).hex(),
            "max_transfer_bytes": 1000, "max_base_reads": 4,
        })
        check("不等长目标 422",
              code == 422 and resp["detail"]["code"] == "LENGTH_MISMATCH")

        info("3. 无可行组合 -> 422，且分区一字节不改")
        before = call("GET", "/api/partitions?include_hex=true")[1]
        code, resp = call("POST", "/api/installs/plan", {
            "target_image_hex": target.hex(),
            "max_transfer_bytes": 10,
            "max_base_reads": 0,
        })
        check("无解返回 NO_FEASIBLE_COMBINATION",
              code == 422 and resp["detail"]["code"] == "NO_FEASIBLE_COMBINATION",
              json.dumps(resp.get("detail", {}), ensure_ascii=False)[:300])
        after = call("GET", "/api/partitions?include_hex=true")[1]
        check("无解后分区未改动",
              before["partitions"] == after["partitions"])

        info("4. 用两项上限逼出最优组合并受理（read 上限=1）")
        opts = fw.compute_page_options(target, image_b, image_a)
        expect = fw.find_combination(opts, 10**9, 1)
        byte_cap = expect.total_bytes
        code, plan = call("POST", "/api/installs/plan", {
            "target_image_hex": target.hex(),
            "max_transfer_bytes": byte_cap,
            "max_base_reads": 1,
        })
        check("plan 201", code == 201, f"code={code} {str(plan)[:300]}")
        sess0 = plan["session"]
        sid = sess0["session_id"]
        check("会话归属轮次 1", sess0["round_id"] == 1)
        check("目标区为备用 B / 基页区 A",
              sess0["target_slot"] == "B" and sess0["base_slot"] == "A")
        check("规划累计字节=本地最优",
              sess0["planned_totals"]["transfer_bytes"] == expect.total_bytes)
        check("规划基页读取=1",
              sess0["planned_totals"]["base_reads"] == expect.total_reads == 1)
        methods = {p["index"]: p["method"] for p in sess0["pages"]}
        check("第 2 页判定 same 沿用", methods[2] == "same", str(methods))

        code, dup = call("POST", "/api/installs/plan", {
            "target_image_hex": target.hex(),
            "max_transfer_bytes": 4096, "max_base_reads": 16,
        })
        check("已有安装时再次规划 -> 409",
              code == 409 and dup["detail"]["code"] == "ACTIVE_INSTALL_EXISTS")

        info("5. 单步传写前两页")
        sent_indexes: list[int] = []
        cum_bytes = 0
        cum_reads = 0
        for _ in range(2):
            code, resp = call("POST", f"/api/installs/{sid}/step", {})
            check("step 200", code == 200, str(resp)[:300])
            stp = resp["step"]
            check("step 带 round_id=1", stp["round_id"] == 1)
            sent_indexes.append(stp["page_index"])
            cum_bytes += stp["transferred_bytes_this_step"]
            cum_reads += stp["base_reads_this_step"]
            prog = resp["session"]["progress"]
            check("累计传输字节一致", prog["transferred_bytes"] == cum_bytes)
            check("累计基页读取一致", prog["base_reads"] == cum_reads)
        check("前两页按序为 0,1", sent_indexes == [0, 1], str(sent_indexes))

        info("6. 安装中模拟重启：仍启动旧区 A")
        code, rb = call("POST", "/api/boot/reboot", {"note": "装了两页后设备重启"})
        check("reboot 200", code == 200)
        check("安装中重启选择 A", rb["selected_slot"] == "A" and rb["role"] == "confirmed")
        check("启动摘要=A 镜像", rb["summary"]["sha256"] == sha_a)
        check("启动事件归属轮次 1", rb["round_id"] == 1)

        info("7. 硬重启服务进程，验证 SQLite 断点续装")
        kill_server(proc, logf)
        proc, logf = start_server(db_path, log_path, PORT)

        code, cur = call("GET", f"/api/installs/{sid}")
        check("重启后会话仍在", code == 200 and cur["session"]["status"] == "installing")
        check("重启后仍在轮次 1", cur["session"]["round_id"] == 1)
        prog = cur["session"]["progress"]
        check("累计字节已持久化", prog["transferred_bytes"] == cum_bytes)
        check("基页读取已持久化", prog["base_reads"] == cum_reads)
        check("已写 2 页已持久化", prog["pages_written"] == 2)
        written = [p["index"] for p in cur["session"]["pages"] if p["status"] == "written"]
        check("已写页正是 0,1", written == [0, 1], str(written))

        resumed_indexes: list[int] = []
        verification = None
        while True:
            code, resp = call("POST", "/api/installs/current/step", {})
            if code == 409 and resp["detail"]["code"] == "NO_PENDING_PAGES":
                break
            check("续传 step 200", code == 200, str(resp)[:300])
            stp = resp["step"]
            check("旧页不重传", stp["page_index"] not in sent_indexes)
            resumed_indexes.append(stp["page_index"])
            cum_bytes += stp["transferred_bytes_this_step"]
            cum_reads += stp["base_reads_this_step"]
            if resp.get("verification"):
                verification = resp["verification"]
            if resp["session"]["progress"]["pages_pending"] == 0:
                break
        check("续传恰好覆盖剩余页 3,4,5",
              resumed_indexes == [3, 4, 5], str(resumed_indexes))
        check("末步自动 SHA-256 校验通过",
              verification and verification["ok"] is True,
              json.dumps(verification, ensure_ascii=False) if verification else "none")
        check("校验摘要=目标 SHA", verification["slot_sha256"] == sha_t)

        code, cur = call("GET", f"/api/installs/{sid}")
        check("最终累计字节=规划值",
              cur["session"]["progress"]["transferred_bytes"]
              == sess0["planned_totals"]["transfer_bytes"])
        check("会话状态 verified", cur["session"]["status"] == "verified")

        info("8. 校验通过后重启 -> 试启动 B（未确认）")
        code, rb = call("POST", "/api/boot/reboot", {"note": "试启动"})
        check("第一次重启进 trial B",
              rb["selected_slot"] == "B" and rb["role"] == "trial" and rb["trial"])
        check("试启动摘要=目标 SHA", rb["summary"]["sha256"] == sha_t)
        code, st = call("GET", "/api/boot/state")
        check("boot_phase=trial, trial_slot=B",
              st["boot_phase"] == "trial" and st["trial_slot"] == "B")
        check("试启动期间 confirmed_slot 仍是 A", st["confirmed_slot"] == "A")

        info("9. 未确认再次重启 -> 回退旧区 A")
        code, rb2 = call("POST", "/api/boot/reboot", {"note": "未确认，再次重启"})
        check("第二次重启 rollback",
              rb2["selected_slot"] == "A" and rb2["role"] == "rollback"
              and rb2["rolled_back"])
        check("回退后启动摘要=A", rb2["summary"]["sha256"] == sha_a)
        code, st = call("GET", "/api/boot/state")
        check("回退后 phase=normal 且 confirmed 仍为 A",
              st["boot_phase"] == "normal" and st["confirmed_slot"] == "A"
              and st["trial_slot"] is None and st["active_session_id"] is None)
        code, cur = call("GET", f"/api/installs/{sid}")
        check("原会话标记 rolled_back", cur["session"]["status"] == "rolled_back")
        code, cf = call("POST", "/api/boot/confirm")
        check("无试启动时 confirm -> 409",
              code == 409 and cf["detail"]["code"] == "NO_PENDING_TRIAL")

        info("10. 全 same / 0 传输复装并 confirm，默认区改 B")
        code, plan2 = call("POST", "/api/installs/plan", {
            "target_image_hex": target.hex(),
            "max_transfer_bytes": 0, "max_base_reads": 0,
        })
        check("全 same 计划在 0/0 上限下受理", code == 201, str(plan2)[:300])
        s2 = plan2["session"]
        check("6 页全部 reused",
              s2["progress"]["pages_reused_same"] == N_PAGES
              and s2["progress"]["pages_pending"] == 0)
        check("零页会话自动校验 verified", s2["status"] == "verified")
        code, rb3 = call("POST", "/api/boot/reboot", {})
        check("再次试启动 B", rb3["role"] == "trial"
              and rb3["summary"]["sha256"] == sha_t)
        code, cf = call("POST", "/api/boot/confirm")
        check("confirm 200 且 confirmed_slot=B",
              code == 200 and cf["confirmed_slot"] == "B"
              and cf["summary"]["sha256"] == sha_t)
        code, rb4 = call("POST", "/api/boot/reboot", {})
        check("确认后重启正常进 B",
              rb4["selected_slot"] == "B" and rb4["role"] == "confirmed")

        info("11. SHA-256 失败门：篡改目标区后禁止试启动")
        code, plan3 = call("POST", "/api/installs/plan", {
            "target_image_hex": target.hex(),
            "max_transfer_bytes": 4096, "max_base_reads": 16,
        })
        check("第三版计划受理", code == 201, str(plan3)[:300])
        sid3 = plan3["session"]["session_id"]
        if not (plan3.get("verification") or {}).get("ok"):
            while True:
                code, resp = call("POST", f"/api/installs/{sid3}/step", {})
                if code == 409 and resp["detail"]["code"] == "NO_PENDING_PAGES":
                    break
                check("第三版 step 200", code == 200, str(resp)[:300])
                if resp["session"]["progress"]["pages_pending"] == 0:
                    check("第三版末步校验通过",
                          resp["verification"] and resp["verification"]["ok"])
                    break

        db_conn = sqlite3.connect(db_path)
        try:
            row = db_conn.execute(
                "SELECT data FROM partitions WHERE round_id=1 AND slot='A'"
            ).fetchone()
            corrupted = bytearray(row[0])
            corrupted[100] ^= 0xFF
            db_conn.execute(
                "UPDATE partitions SET data=? WHERE round_id=1 AND slot='A'",
                (bytes(corrupted),))
            db_conn.commit()
        finally:
            db_conn.close()

        code, vf = call("POST", f"/api/installs/{sid3}/verify")
        check("篡改后 verify 报 ok=false/status=failed",
              code == 200 and vf["verification"]["ok"] is False
              and vf["session"]["status"] == "failed", str(vf)[:300])
        code, rb5 = call("POST", "/api/boot/reboot", {"note": "校验失败后重启"})
        check("校验失败仍启动旧确认区 B",
              rb5["selected_slot"] == "B" and rb5["role"] == "confirmed"
              and rb5["summary"]["sha256"] == sha_t
              and "校验失败" in rb5["reason"])

        # ================================================================== #
        # B. 多轮次与分批回收
        # ================================================================== #
        info("12. 暂停回收；再次初始化开轮次 2，旧轮封存且不被扫描清理")
        code, ps = call("POST", "/api/admin/reclaim/pause")
        check("回收暂停 200", code == 200 and ps["paused"] is True)

        # 先统计轮次 1 的遗留行数
        db_conn = sqlite3.connect(db_path)
        try:
            r1_pages = db_conn.execute(
                "SELECT COUNT(*) FROM plan_pages pp JOIN sessions s ON s.id=pp.session_id"
                " WHERE s.round_id=1").fetchone()[0]
            r1_sessions = db_conn.execute(
                "SELECT COUNT(*) FROM sessions WHERE round_id=1").fetchone()[0]
            r1_events = db_conn.execute(
                "SELECT COUNT(*) FROM boot_events WHERE round_id=1").fetchone()[0]
        finally:
            db_conn.close()
        r1_rows = r1_pages + r1_sessions + r1_events
        check("轮次 1 留有旧记录", r1_rows > 0, f"{r1_pages}/{r1_sessions}/{r1_events}")

        t0 = time.time()
        code, init2 = call("POST", "/api/admin/init", {"pages": N_PAGES, "seed": 11})
        init_ms = (time.time() - t0) * 1000
        check("轮次 2 初始化 200", code == 200)
        check("round_id=2 且 previous=1",
              init2["round_id"] == 2 and init2["previous_round_id"] == 1)
        check("初始化从新 A 区启动",
              init2["boot_state"]["confirmed_slot"] == "A"
              and init2["boot_state"]["round_id"] == 2)
        check("初始化响应不被回收阻塞（<2s）", init_ms < 2000, f"{init_ms:.0f}ms")
        check("初始化返回待回收状态",
              init2["reclaim"]["pending_rows_total"] >= r1_rows
              and init2["reclaim"]["paused"] is True)

        # 暂停期间旧轮一行未删
        time.sleep(1.2)
        code, rs0 = call("GET", "/api/admin/reclaim/status")
        check("暂停期间回收不推进",
              rs0["paused"] is True and rs0["pending_rows_total"] >= r1_rows
              and rs0["cumulative"]["batches"] == 0,
              json.dumps(rs0["cumulative"], ensure_ascii=False))

        info("13. 新轮只认本轮分区、安装状态与日志；旧轮会话 404")
        code, logs2 = call("GET", "/api/boot/logs")
        check("轮次 2 日志只含本轮 init 事件",
              code == 200 and len(logs2["events"]) == 1
              and logs2["round_id"] == 2
              and all(e["round_id"] == 2 for e in logs2["events"]))
        code, old = call("GET", f"/api/installs/{sid}")
        check("旧轮会话对新轮不可见 -> 404",
              code == 404 and old["detail"]["code"] == "SESSION_FROM_OTHER_ROUND",
              str(old)[:200])
        code, cur2 = call("GET", "/api/installs/current")
        check("新轮没有活动安装", cur2["active"] is None)
        code, parts2 = call("GET", "/api/partitions")
        check("分区查询只返回本轮 A/B",
              len(parts2["partitions"]) == 2
              and all(p["round_id"] == 2 for p in parts2["partitions"]))

        info("14. 初始化失败可继续原安装（轮次 2 的安装不受失败 init 影响）")
        code, plan_r2 = call("POST", "/api/installs/plan", {
            "target_image_hex": target.hex(),
            "max_transfer_bytes": 4096, "max_base_reads": 16,
        })
        check("轮次 2 计划受理", code == 201 and plan_r2["round_id"] == 2)
        sid_r2 = plan_r2["session"]["session_id"]
        code, bad_init = call("POST", "/api/admin/init", {
            "image_a_hex": (b"\x01" * 128).hex(),  # 不足一页
            "image_b_hex": image_b.hex(),
        })
        check("非法 init 422",
              code == 422 and bad_init["detail"]["code"] == "INVALID_IMAGE")
        code, st = call("GET", "/api/boot/state")
        check("失败后仍在轮次 2", st["round_id"] == 2)
        code, resp = call("POST", "/api/installs/current/step", {})
        check("原安装可继续传写", code == 200 and resp["step"]["round_id"] == 2)
        # 传完轮次 2 的安装
        while True:
            code, resp = call("POST", f"/api/installs/{sid_r2}/step", {})
            if code == 409 and resp["detail"]["code"] == "NO_PENDING_PAGES":
                break
            check("轮次 2 step 200", code == 200, str(resp)[:200])
            if resp["session"]["progress"]["pages_pending"] == 0:
                check("轮次 2 末步校验通过",
                      resp["verification"] and resp["verification"]["ok"])
                break
        code, rb = call("POST", "/api/boot/reboot", {})
        check("暂停回收期间可试启动", rb["role"] == "trial" and rb["round_id"] == 2)
        code, cf = call("POST", "/api/boot/confirm")
        check("暂停回收期间可确认", code == 200 and cf["confirmed_slot"] == "B")

        info("15. 手动分批回收：每批逐条访问合计 ≤128，可查实际访问与待回收")
        # 直接在当前封存前的轮次 2 注入额外旧记录，确保总量 > 64 行（>128 访问），
        # 强制回收跨多个批次
        db_conn = sqlite3.connect(db_path)
        try:
            rid2 = db_conn.execute(
                "SELECT round_id FROM rounds WHERE status='active'").fetchone()[0]
            for k in range(3):
                s_id = f"inst_extra_{k}"
                db_conn.execute(
                    "INSERT INTO sessions(id,round_id,target_slot,base_slot,page_size,"
                    "page_count,target_sha256,target_blob,max_transfer_bytes,"
                    "max_base_reads,status,total_transfer_bytes,total_base_reads,"
                    "created_at,updated_at) VALUES(?,?, 'B','A',256,16,'sha',?,"
                    "999,9,'cancelled',0,0,'t','t')",
                    (s_id, rid2, b"x" * 4096))
                for p in range(16):
                    db_conn.execute(
                        "INSERT INTO plan_pages(session_id,idx,method,payload_len,"
                        "cost_bytes,cost_reads,status,updated_at)"
                        " VALUES(?,?, 'raw',256,256,0,'written','t')",
                        (s_id, p))
            for _e in range(10):
                db_conn.execute(
                    "INSERT INTO boot_events(round_id,at,event_type,selected_slot,"
                    "boot_role,reason,summary_json)"
                    " VALUES(?,?,'boot','A','confirmed','extra','{}')",
                    (rid2, "t"))
            db_conn.commit()
        finally:
            db_conn.close()

        # 再封存一轮，制造更大的回收量（轮次 3 不做安装，仅 init 日志）
        code, init3 = call("POST", "/api/admin/init", {"pages": N_PAGES, "seed": 22})
        check("暂停期间可再次初始化（轮次 3）",
              code == 200 and init3["round_id"] == 3)
        code, rs = call("GET", "/api/admin/reclaim/status")
        total_pending = rs["pending_rows_total"]
        check("存在两个待回收封存轮",
              len(rs["pending_rounds"]) == 2
              and [r["round_id"] for r in rs["pending_rounds"]] == [1, 2])
        check("状态给出每批 128 上限与暂停态",
              rs["batch_access_limit"] == 128 and rs["paused"] is True)

        batches = 0
        seen_access_total = 0
        while True:
            code, batch = call("POST", "/api/admin/reclaim/run-batch")
            check("run-batch 200", code == 200)
            check("每批访问不超过 128",
                  batch["accesses_this_batch"] <= 128,
                  str(batch["accesses_this_batch"]))
            check("访问数=删除行数*2（逐条 SELECT+DELETE）",
                  batch["accesses_this_batch"]
                  == batch["rows_deleted_this_batch"] * 2)
            batches += 1
            seen_access_total += batch["accesses_this_batch"]
            code, rs = call("GET", "/api/admin/reclaim/status")
            if rs["pending_rows_total"] == 0:
                break
            check("回收分批推进（至少两批）", batches < 100)
        check("大回收量跨多个批次", batches >= 2, f"batches={batches}")
        check("累计实访问条数可查且自洽",
              rs["cumulative"]["accesses"] == seen_access_total
              and rs["cumulative"]["accesses"]
              == rs["cumulative"]["rows_deleted"] * 2)
        check("两个封存轮均已 reclaimed，待回收列表为空",
              rs["pending_rounds"] == [])
        check("分区块已回收（轮次 1/2 共 4 块）",
              rs["cumulative"]["partitions_reclaimed"] == 4)
        check("freelist 记录了可复用空间",
              rs["space"]["freelist_pages"] > 0
              and rs["space"]["freelist_bytes"]
              == rs["space"]["freelist_pages"] * rs["space"]["sqlite_page_size"])

        info("16. 回收后的空间供新安装使用")
        free_before = rs["space"]["freelist_pages"]
        code, plan_r3 = call("POST", "/api/installs/plan", {
            "target_image_hex": target.hex(),
            "max_transfer_bytes": 4096, "max_base_reads": 16,
        })
        check("轮次 3 新安装受理", code == 201 and plan_r3["round_id"] == 3)
        sid_r3 = plan_r3["session"]["session_id"]
        while True:
            code, resp = call("POST", f"/api/installs/{sid_r3}/step", {})
            if code == 409 and resp["detail"]["code"] == "NO_PENDING_PAGES":
                break
            check("新安装 step 200", code == 200)
            if resp["session"]["progress"]["pages_pending"] == 0:
                break
        code, rs2 = call("GET", "/api/admin/reclaim/status")
        check("新写入复用 freelist（空闲页不增长）",
              rs2["space"]["freelist_pages"] <= free_before,
              f"{free_before} -> {rs2['space']['freelist_pages']}")

        info("17. 继续回收；进程重启后接续轮次与回收进度")
        # 造一个大封存轮：轮次 4 初始化后直接写库塞入 3 会话*16 页+20 日志
        # （回收自第 12 节起一直处于暂停态，自动线程不会抢跑）
        code, init4 = call("POST", "/api/admin/init", {"pages": 16, "seed": 33})
        rid4 = init4["round_id"]
        db_conn = sqlite3.connect(db_path)
        try:
            for k in range(3):
                s_id = f"inst_big_{k}"
                db_conn.execute(
                    "INSERT INTO sessions(id,round_id,target_slot,base_slot,page_size,"
                    "page_count,target_sha256,target_blob,max_transfer_bytes,"
                    "max_base_reads,status,total_transfer_bytes,total_base_reads,"
                    "created_at,updated_at) VALUES(?,?, 'B','A',256,16,'sha',?,"
                    "999,9,'installing',0,0,'t','t')",
                    (s_id, rid4, b"x" * 4096))
                for p in range(16):
                    db_conn.execute(
                        "INSERT INTO plan_pages(session_id,idx,method,payload_len,"
                        "cost_bytes,cost_reads,status,updated_at)"
                        " VALUES(?,?, 'raw',256,256,0,'pending','t')",
                        (s_id, p))
            for _e in range(20):
                db_conn.execute(
                    "INSERT INTO boot_events(round_id,at,event_type,selected_slot,"
                    "boot_role,reason,summary_json)"
                    " VALUES(?,?,'boot','A','confirmed','big','{}')",
                    (rid4, "t"))
            db_conn.commit()
        finally:
            db_conn.close()
        code, init5 = call("POST", "/api/admin/init", {"pages": 16, "seed": 44})
        check("轮次 5 初始化，轮次 4 封存",
              code == 200 and init5["round_id"] == rid4 + 1)
        code, b1 = call("POST", "/api/admin/reclaim/run-batch")
        check("重启前首批跑满 128 访问",
              b1["accesses_this_batch"] == 128
              and b1["rows_deleted_this_batch"] == 64)
        code, rs_before = call("GET", "/api/admin/reclaim/status")
        cum_before = dict(rs_before["cumulative"])
        pending_before = rs_before["pending_rows_total"]
        check("首批后仍有待回收行", pending_before > 0)

        kill_server(proc, logf)
        proc, logf = start_server(db_path, log_path, PORT)

        code, st = call("GET", "/api/boot/state")
        check("重启后接续最后一次成功初始化的轮次",
              st["round_id"] == rid4 + 1 and st["confirmed_slot"] == "A")
        code, rs_after = call("GET", "/api/admin/reclaim/status")
        check("回收累计进度重启不丢",
              rs_after["cumulative"] == cum_before
              and rs_after["paused"] is True)
        code, b2 = call("POST", "/api/admin/reclaim/run-batch")
        check("重启后下一批接续删除（不重复计数）",
              b2["rows_deleted_this_batch"] > 0
              and b2["accesses_this_batch"] <= 128)
        while True:
            code, batch = call("POST", "/api/admin/reclaim/run-batch")
            code, rsx = call("GET", "/api/admin/reclaim/status")
            if rsx["pending_rows_total"] == 0:
                break
        check("重启后最终全部回收完成", rsx["pending_rounds"] == [])
        # 精确总量核对：终态删除量 = 重启前已删 + 重启前剩余待回收量（一行不重不漏）
        check("重启前后删除总量衔接、无重复计数",
              rsx["cumulative"]["rows_deleted"]
              == cum_before["rows_deleted"] + pending_before,
              f"{rsx['cumulative']['rows_deleted']} vs "
              f"{cum_before['rows_deleted']}+{pending_before}")
        check("访问量始终为删除行数的 2 倍",
              rsx["cumulative"]["accesses"]
              == rsx["cumulative"]["rows_deleted"] * 2)

        info("18. v0 旧 SQLite 卷：自动迁移到轮次 1 并直接续装")
        legacy_db = str(tmp / "legacy.db")
        legacy_log = tmp / "legacy-uvicorn.log"
        make_v0_db(legacy_db, image_a, image_b)
        lproc, llog = start_server(legacy_db, legacy_log, LEGACY_PORT)
        try:
            code, h = call("GET", "/api/health", base=f"http://127.0.0.1:{LEGACY_PORT}")
            check("旧卷服务健康", code == 200 and h["boot_state"]["round_id"] == 1)
            code, cur = call("GET", "/api/installs/current",
                             base=f"http://127.0.0.1:{LEGACY_PORT}")
            check("旧安装会话迁移后仍活动",
                  code == 200 and cur["active"]["session_id"] == "inst_legacy"
                  and cur["active"]["status"] == "installing"
                  and cur["active"]["round_id"] == 1)
            prog = cur["active"]["progress"]
            check("已提交进度保留（1 页已写/256B）",
                  prog["pages_written"] == 1
                  and prog["transferred_bytes"] == 256)
            code, logs = call("GET", "/api/boot/logs",
                              base=f"http://127.0.0.1:{LEGACY_PORT}")
            check("旧启动日志保留并归入轮次 1",
                  any(e["event_type"] == "init" and e["round_id"] == 1
                      for e in logs["events"]))
            code, resp = call("POST", "/api/installs/current/step", {},
                              base=f"http://127.0.0.1:{LEGACY_PORT}")
            check("旧卷上直接续装成功",
                  code == 200 and resp["step"]["page_index"] == 1
                  and resp["step"]["round_id"] == 1)
            code, cur = call("GET", "/api/installs/current",
                             base=f"http://127.0.0.1:{LEGACY_PORT}")
            check("续装后累计 2 页已写",
                  cur["active"]["progress"]["pages_written"] == 2)
        finally:
            kill_server(lproc, llog)

        info("19. 启动事件链（当前轮）")
        code, logs = call("GET", "/api/boot/logs?limit=20")
        for e in reversed(logs["events"]):
            sha12 = e["summary"].get("sha256", "")[:12] if e.get("summary") else ""
            print(f"  round{e['round_id']} #{e['id']:>2} {e['event_type']:<7} "
                  f"slot={e['selected_slot']} role={e['boot_role'] or '-':<9} "
                  f"sha={sha12}  {e['reason']}")
        check("日志全部属于当前轮",
              all(e["round_id"] == logs["round_id"] for e in logs["events"]))

    finally:
        try:
            kill_server(proc, logf)
        except Exception:  # noqa: BLE001
            pass

    failed = [c for c in CHECKS if not c[1]]
    print("\n" + "=" * 72)
    if failed:
        print(f"DRILL FINISHED WITH {len(failed)} FAILURE(S):")
        for name, _, detail in failed:
            print(f"  - {name}: {detail}")
        print(f"uvicorn 日志见: {log_path}")
        return 1
    print(f"ALL DRILL CHECKS PASSED ({len(CHECKS)} assertions)")
    print(f"（临时库与服务日志保留在 {tmp}）")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
