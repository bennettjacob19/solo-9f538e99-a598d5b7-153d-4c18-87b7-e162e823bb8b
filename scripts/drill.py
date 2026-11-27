#!/usr/bin/env python3
"""端到端本地演练（仅用标准库）。

脚本会：
1. 在临时 SQLite 上拉起真实 uvicorn 服务；
2. 初始化自定义 A/B 镜像并从 A 启动；
3. 验证非法镜像 / 不等长目标 / 无可行组合均被拒绝且不改分区；
4. 用“两项上限”逼出一个 raw/xor 组合并受理，重复提交被 409 拒绝；
5. 单步传 2 页 -> 模拟设备重启（仍启 A）-> SIGKILL 服务进程 -> 重新拉起；
6. 校验进度/累计字节/基页读取全部持久化，续传剩余页且旧页不重传，末步自动 SHA-256；
7. 重启试启动 B -> 不确认再重启 -> 回退 A；
8. 重新提交同一目标：B 已逐页等于目标 -> 全 same、0 代价；试启动后 confirm，默认区改 B。

用法：.venv/bin/python scripts/drill.py
"""

from __future__ import annotations

import json
import os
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


def call(method: str, path: str, body=None):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(
        BASE + path,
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


def wait_health(timeout_s: float = 40.0) -> None:
    deadline = time.time() + timeout_s
    last = None
    while time.time() < deadline:
        try:
            code, payload = call("GET", "/api/health")
            if code == 200 and payload.get("ok"):
                return
        except Exception as exc:  # noqa: BLE001
            last = exc
        time.sleep(0.4)
    raise RuntimeError(f"server did not become healthy: {last}")


def start_server(db_path: str, log_path: Path):
    logf = open(log_path, "ab", buffering=0)
    env = {**os.environ, "DB_PATH": db_path}
    proc = subprocess.Popen(
        [
            sys.executable, "-m", "uvicorn", "app.main:app",
            "--host", "127.0.0.1", "--port", str(PORT),
        ],
        cwd=str(ROOT),
        env=env,
        stdout=logf,
        stderr=subprocess.STDOUT,
    )
    wait_health()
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

    target = bytearray(image_a)  # 多数页与已确认 A 相同 -> XOR 全 0，高压缩
    # 第 0 页稀疏修改
    target[40] ^= 0x01
    target[41] ^= 0x80
    target[42] = (target[42] + 7) & 0xFF
    # 第 2 页直接等于备用区 B 的同页 -> same 沿用
    target[2 * PAGE : 3 * PAGE] = fw.page_of(image_b, 2)
    # 最后一页填确定性伪随机 -> 不可压缩，raw 更划算
    seed = 0x12345678
    for j in range(PAGE):
        seed = (1103515245 * seed + 12345) & 0xFFFFFFFF
        target[(N_PAGES - 1) * PAGE + j] = (seed >> 16) & 0xFF
    return image_a, image_b, bytes(target)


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

    proc, logf = start_server(db_path, log_path)
    try:
        # ------------------------------------------------------------------ #
        info("1. 初始化 A/B，默认从 A 启动")
        code, resp = call("POST", "/api/admin/init", {
            "image_a_hex": image_a.hex(),
            "image_b_hex": image_b.hex(),
        })
        check("init 200", code == 200, f"code={code} {resp}")
        check("confirmed_slot=A", resp["boot_state"]["confirmed_slot"] == "A")
        check("A 摘要正确", resp["partitions"]["A"]["sha256"] == sha_a)
        check("B 摘要正确", resp["partitions"]["B"]["sha256"] == sha_b)

        code, st = call("GET", "/api/boot/state")
        check("boot state normal/A",
              st["confirmed_slot"] == "A" and st["boot_phase"] == "normal")

        # ------------------------------------------------------------------ #
        info("2. 非法镜像与不等长目标被拒绝")
        bad17 = b"\x5a" * (17 * PAGE)
        code, resp = call("POST", "/api/admin/init", {
            "image_a_hex": bad17.hex(), "image_b_hex": image_b.hex(),
        })
        check("17 页镜像 422", code == 422 and resp["detail"]["code"] == "INVALID_IMAGE")
        code, st = call("GET", "/api/boot/state")
        check("非法 init 后仍是 A", st["confirmed_slot"] == "A")

        code, resp = call("POST", "/api/installs/plan", {
            "target_image_hex": (b"\x00" * PAGE).hex(),
            "max_transfer_bytes": 1000, "max_base_reads": 4,
        })
        check("不等长目标 422",
              code == 422 and resp["detail"]["code"] == "LENGTH_MISMATCH")

        # ------------------------------------------------------------------ #
        info("3. 无可行组合 -> 422，且分区一字节不改")
        before = call("GET", "/api/partitions?include_hex=true")[1]
        code, resp = call("POST", "/api/installs/plan", {
            "target_image_hex": target.hex(),
            "max_transfer_bytes": 10,   # reads=0 只允许 raw，差得远
            "max_base_reads": 0,
        })
        check("无解返回 NO_FEASIBLE_COMBINATION",
              code == 422 and resp["detail"]["code"] == "NO_FEASIBLE_COMBINATION",
              json.dumps(resp.get("detail", {}), ensure_ascii=False)[:300])
        after = call("GET", "/api/partitions?include_hex=true")[1]
        check("无解后分区未改动",
              before["partitions"] == after["partitions"])

        # ------------------------------------------------------------------ #
        info("4. 用两项上限逼出唯一最优组合并受理（read 上限=1）")
        opts = fw.compute_page_options(target, image_b, image_a)
        expect = fw.find_combination(opts, 10**9, 1)  # reads<=1 下最省字节
        check("本地预判存在 reads<=1 的解", expect.feasible)
        byte_cap = expect.total_bytes  # 把字节上限正好压到该最优值，两项上限同时生效

        code, plan = call("POST", "/api/installs/plan", {
            "target_image_hex": target.hex(),
            "max_transfer_bytes": byte_cap,
            "max_base_reads": 1,
        })
        check("plan 201", code == 201, f"code={code} {str(plan)[:300]}")
        sess0 = plan["session"]
        sid = sess0["session_id"]
        check("目标区为备用 B / 基页区 A",
              sess0["target_slot"] == "B" and sess0["base_slot"] == "A")
        check("规划累计字节=本地最优",
              sess0["planned_totals"]["transfer_bytes"] == expect.total_bytes,
              f"{sess0['planned_totals']} vs {expect.total_bytes}/{expect.total_reads}")
        check("规划基页读取=1",
              sess0["planned_totals"]["base_reads"] == expect.total_reads == 1)
        methods = {p["index"]: p["method"] for p in sess0["pages"]}
        check("第 2 页判定 same 沿用", methods[2] == "same", str(methods))
        print("    逐页方案:")
        for p in sess0["pages"]:
            extra = ""
            if p["method"] != "same":
                extra = f" (raw={p['raw_option_bytes']}, xor={p['xor_option_bytes']})"
            print(f"      page {p['index']:>2}: {p['method']:<8} "
                  f"{p['transfer_bytes']:>3}B reads={p['base_reads']}{extra}")

        code, dup = call("POST", "/api/installs/plan", {
            "target_image_hex": target.hex(),
            "max_transfer_bytes": 4096, "max_base_reads": 16,
        })
        check("已有安装时再次规划 -> 409",
              code == 409 and dup["detail"]["code"] == "ACTIVE_INSTALL_EXISTS")

        # ------------------------------------------------------------------ #
        info("5. 单步传写前两页")
        sent_indexes: list[int] = []
        cum_bytes = 0
        cum_reads = 0
        for _ in range(2):
            code, resp = call("POST", f"/api/installs/{sid}/step", {})
            check("step 200", code == 200, str(resp)[:300])
            st = resp["step"]
            sent_indexes.append(st["page_index"])
            cum_bytes += st["transferred_bytes_this_step"]
            cum_reads += st["base_reads_this_step"]
            prog = resp["session"]["progress"]
            check("累计传输字节一致", prog["transferred_bytes"] == cum_bytes)
            check("累计基页读取一致", prog["base_reads"] == cum_reads)
            print(f"      -> page {st['page_index']} {st['method']} "
                  f"+{st['transferred_bytes_this_step']}B "
                  f"+{st['base_reads_this_step']} read | "
                  f"累计 {cum_bytes}B / {cum_reads} reads")
        check("前两页按序为 0,1", sent_indexes == [0, 1], str(sent_indexes))

        # ------------------------------------------------------------------ #
        info("6. 安装中模拟重启：仍启动旧区 A")
        code, rb = call("POST", "/api/boot/reboot", {"note": "装了两页后设备重启"})
        check("reboot 200", code == 200)
        check("安装中重启选择 A", rb["selected_slot"] == "A" and rb["role"] == "confirmed")
        check("启动摘要=A 镜像", rb["summary"]["sha256"] == sha_a)
        check("返回逐页摘要", len(rb["summary"]["pages"]) == N_PAGES)

        # ------------------------------------------------------------------ #
        info("7. 硬重启服务进程，验证 SQLite 断点续装")
        kill_server(proc, logf)
        proc, logf = start_server(db_path, log_path)

        code, cur = call("GET", f"/api/installs/{sid}")
        check("重启后会话仍在", code == 200 and cur["session"]["status"] == "installing")
        prog = cur["session"]["progress"]
        check("累计字节已持久化", prog["transferred_bytes"] == cum_bytes,
              f"{prog['transferred_bytes']} != {cum_bytes}")
        check("基页读取已持久化", prog["base_reads"] == cum_reads)
        check("已写 2 页已持久化", prog["pages_written"] == 2)
        written = [p["index"] for p in cur["session"]["pages"] if p["status"] == "written"]
        check("已写页正是 0,1", written == [0, 1], str(written))

        resumed_indexes: list[int] = []
        verification = None
        while True:
            code, resp = call("POST", f"/api/installs/current/step", {})
            if code == 409 and resp["detail"]["code"] == "NO_PENDING_PAGES":
                break
            check("续传 step 200", code == 200, str(resp)[:300])
            st = resp["step"]
            check("旧页不重传", st["page_index"] not in sent_indexes)
            resumed_indexes.append(st["page_index"])
            cum_bytes += st["transferred_bytes_this_step"]
            cum_reads += st["base_reads_this_step"]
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
        check("最终基页读取=规划值",
              cur["session"]["progress"]["base_reads"]
              == sess0["planned_totals"]["base_reads"])
        check("会话状态 verified", cur["session"]["status"] == "verified")

        # ------------------------------------------------------------------ #
        info("8. 校验通过后重启 -> 试启动 B（未确认）")
        code, rb = call("POST", "/api/boot/reboot", {"note": "试启动"})
        check("第一次重启进 trial B",
              rb["selected_slot"] == "B" and rb["role"] == "trial" and rb["trial"])
        check("试启动摘要=目标 SHA", rb["summary"]["sha256"] == sha_t)
        code, st = call("GET", "/api/boot/state")
        check("boot_phase=trial, trial_slot=B",
              st["boot_phase"] == "trial" and st["trial_slot"] == "B")
        check("试启动期间 confirmed_slot 仍是 A（尚未确认）",
              st["confirmed_slot"] == "A")

        # ------------------------------------------------------------------ #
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

        # ------------------------------------------------------------------ #
        info("10. 再次提交同一目标：B 已等于目标 -> 全 same / 0 传输，走确认成功路径")
        code, plan2 = call("POST", "/api/installs/plan", {
            "target_image_hex": target.hex(),
            "max_transfer_bytes": 0, "max_base_reads": 0,
        })
        check("全 same 计划在 0/0 上限下受理", code == 201, str(plan2)[:300])
        s2 = plan2["session"]
        check("6 页全部 reused",
              s2["progress"]["pages_reused_same"] == N_PAGES
              and s2["progress"]["pages_pending"] == 0)
        check("规划/累计代价均为 0",
              s2["planned_totals"]["transfer_bytes"] == 0
              and s2["planned_totals"]["base_reads"] == 0
              and s2["progress"]["transferred_bytes"] == 0)
        check("零页会话自动校验 verified", s2["status"] == "verified")

        code, rb3 = call("POST", "/api/boot/reboot", {})
        check("再次试启动 B", rb3["role"] == "trial"
              and rb3["summary"]["sha256"] == sha_t)
        code, cf = call("POST", "/api/boot/confirm")
        check("confirm 200 且 confirmed_slot=B",
              code == 200 and cf["confirmed_slot"] == "B"
              and cf["summary"]["sha256"] == sha_t)
        code, rb4 = call("POST", "/api/boot/reboot", {})
        check("确认后重启正常进 B（不再是 trial 角色）",
              rb4["selected_slot"] == "B" and rb4["role"] == "confirmed")
        check("B 摘要仍为目标 SHA", rb4["summary"]["sha256"] == sha_t)

        # ------------------------------------------------------------------ #
        info("11. SHA-256 失败门：篡改目标区后禁止试启动，继续用旧区")
        # 此时 confirmed=B(==T)；再次装 T 会以 B 为基页、写入另一区 A
        code, plan3 = call("POST", "/api/installs/plan", {
            "target_image_hex": target.hex(),
            "max_transfer_bytes": 4096, "max_base_reads": 16,
        })
        check("第三版计划受理", code == 201, str(plan3)[:300])
        sid3 = plan3["session"]["session_id"]
        v3 = plan3.get("verification")
        if not (v3 and v3.get("ok")):  # 若不是全 same，则逐页传完
            while True:
                code, resp = call("POST", f"/api/installs/{sid3}/step", {})
                if code == 409 and resp["detail"]["code"] == "NO_PENDING_PAGES":
                    break
                check("第三版 step 200", code == 200, str(resp)[:300])
                if resp["session"]["progress"]["pages_pending"] == 0:
                    check("第三版末步校验通过",
                          resp["verification"] and resp["verification"]["ok"])
                    break

        # 直接在 SQLite 里翻转目标区一个字节，模拟落盘损坏
        import sqlite3
        db_conn = sqlite3.connect(db_path)
        try:
            row = db_conn.execute(
                "SELECT data FROM partitions WHERE slot='A'"
            ).fetchone()
            corrupted = bytearray(row[0])
            corrupted[100] ^= 0xFF
            db_conn.execute("UPDATE partitions SET data=? WHERE slot='A'",
                            (bytes(corrupted),))
            db_conn.commit()
        finally:
            db_conn.close()

        code, vf = call("POST", f"/api/installs/{sid3}/verify")
        check("篡改后 verify 报 ok=false/status=failed",
              code == 200 and vf["verification"]["ok"] is False
              and vf["session"]["status"] == "failed",
              str(vf)[:300])
        code, rb5 = call("POST", "/api/boot/reboot", {"note": "校验失败后重启"})
        check("校验失败仍启动旧确认区 B",
              rb5["selected_slot"] == "B" and rb5["role"] == "confirmed"
              and rb5["summary"]["sha256"] == sha_t
              and "校验失败" in rb5["reason"],
              rb5.get("reason", ""))

        # ------------------------------------------------------------------ #
        info("12. 启动历史")
        code, logs = call("GET", "/api/boot/logs?limit=20")
        for e in reversed(logs["events"]):
            sha12 = e["summary"].get("sha256", "")[:12] if e.get("summary") else ""
            print(f"  #{e['id']:>2} {e['event_type']:<7} "
                  f"slot={e['selected_slot']} role={e['boot_role'] or '-':<9} "
                  f"sha={sha12}  {e['reason']}")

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
