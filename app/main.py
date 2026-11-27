"""网关固件 A/B 分区本地演练服务。

状态机：

    init(A/B, confirmed=A)
        │
        ▼
   normal ──plan(受理)──► installing ◄──── 进程重启后 SQLite 恢复
        ▲                    │ 逐页 step（可多次 reboot，仍启动旧区）
        │                    ▼ 全部传完并 SHA-256 通过
        │                verified
        │                    │ 下次 reboot
        │                    ▼
        │                  trial（试启动新区，未确认）
        │                    │
        │          confirm   │ 再次 reboot（未确认）
        │                    ▼
        └──────────────  rollback → normal/旧区

只有 trial 之后 confirm 才会改 confirmed_slot。
"""

from __future__ import annotations

import json
import threading
import uuid
from datetime import datetime, timezone
from typing import Any, Optional

from fastapi import FastAPI, HTTPException
from fastapi.responses import RedirectResponse

from . import firmware as fw
from .schemas import InitRequest, PlanRequest, RebootRequest, StepRequest
from .storage import Store, get_meta, set_meta

OPS_LOCK = threading.RLock()
store = Store()

app = FastAPI(
    title="网关固件 A/B 分批传输与试启动回退演练",
    version="1.0.0",
    description=(
        "慢链路固件升级本地模拟：SQLite 持久化分区/进度，每页 256B、最多 16 页；"
        "支持备用区同页沿用、raw / XOR+zlib 两种传输编码、两项上限组合受理、"
        "单步传写、断点续装、SHA-256 校验门、试启动确认与未确认回退。\n\n"
        "交互入口：先 `POST /api/admin/init` 初始化 A/B（默认从 A 启动），"
        "可用 `GET /demo/plan-request` 生成可直接提交的目标镜像请求体。"
    ),
)


# --------------------------------------------------------------------------- #
# 工具函数
# --------------------------------------------------------------------------- #

def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def other_slot(slot: str) -> str:
    return "B" if slot == "A" else "A"


def boot_state(conn) -> dict[str, Any]:
    initialized = get_meta(conn, "initialized") == "1"
    active_id = get_meta(conn, "active_session_id")
    active_status: Optional[str] = None
    if active_id:
        row = conn.execute(
            "SELECT status FROM sessions WHERE id=?", (active_id,)
        ).fetchone()
        if row is None:
            active_id = None
            set_meta(conn, "active_session_id", None)
        else:
            active_status = row["status"]
    return {
        "initialized": initialized,
        "confirmed_slot": get_meta(conn, "confirmed_slot") if initialized else None,
        "boot_phase": get_meta(conn, "boot_phase", "normal") if initialized else None,
        "trial_slot": get_meta(conn, "trial_slot") or None,
        "active_session_id": active_id,
        "active_session_status": active_status,
    }


def require_initialized(conn) -> None:
    if get_meta(conn, "initialized") != "1":
        raise HTTPException(
            status_code=409,
            detail={
                "code": "NOT_INITIALIZED",
                "message": "尚未初始化，请先在 /docs 调用 POST /api/admin/init",
            },
        )


def load_session(conn, session_id: str) -> Any:
    if session_id == "current":
        active_id = get_meta(conn, "active_session_id")
        if not active_id:
            raise HTTPException(
                status_code=404,
                detail={"code": "NO_ACTIVE_SESSION", "message": "当前没有进行中的安装会话"},
            )
        session_id = active_id
    row = conn.execute("SELECT * FROM sessions WHERE id=?", (session_id,)).fetchone()
    if row is None:
        raise HTTPException(
            status_code=404,
            detail={"code": "SESSION_NOT_FOUND", "session_id": session_id},
        )
    return row


def page_rows(conn, session_id: str) -> list:
    return conn.execute(
        "SELECT * FROM plan_pages WHERE session_id=? ORDER BY idx", (session_id,)
    ).fetchall()


def session_detail(conn, row, *, include_bodies: bool = False) -> dict[str, Any]:
    pages = page_rows(conn, row["id"])
    pending = sum(1 for p in pages if p["status"] == "pending")
    written = sum(1 for p in pages if p["status"] == "written")
    reused = sum(1 for p in pages if p["status"] == "reused")
    d = {
        "session_id": row["id"],
        "status": row["status"],
        "target_slot": row["target_slot"],
        "base_slot": row["base_slot"],
        "page_size": row["page_size"],
        "page_count": row["page_count"],
        "target_sha256": row["target_sha256"],
        "limits": {
            "max_transfer_bytes": row["max_transfer_bytes"],
            "max_base_reads": row["max_base_reads"],
        },
        "planned_totals": {
            "transfer_bytes": row["total_transfer_bytes"],
            "base_reads": row["total_base_reads"],
        },
        "progress": {
            "transferred_bytes": row["transferred_bytes"],
            "base_reads": row["base_reads"],
            "pages_total": len(pages),
            "pages_reused_same": reused,
            "pages_written": written,
            "pages_pending": pending,
            "percent": round(100.0 * (written + reused) / max(1, len(pages)), 1),
        },
        "verification": {
            "ok": None if row["verify_ok"] is None else bool(row["verify_ok"]),
            "detail": row["verify_detail"],
        },
        "created_at": row["created_at"],
        "updated_at": row["updated_at"],
        "pages": [_page_dict(p, include_body=include_bodies) for p in pages],
    }
    return d


def _page_dict(p, *, include_body: bool = False) -> dict[str, Any]:
    import base64

    d = {
        "index": p["idx"],
        "method": p["method"],
        "status": p["status"],
        "transfer_bytes": p["cost_bytes"],
        "base_reads": p["cost_reads"],
        "payload_len": p["payload_len"],
        "raw_option_bytes": p["raw_option_bytes"],
        "xor_option_bytes": p["xor_option_bytes"],
        "restored_sha256_12": p["restored_sha12"],
        "updated_at": p["updated_at"],
    }
    if include_body and p["payload"] is not None:
        d["payload_base64"] = base64.b64encode(bytes(p["payload"])).decode()
    return d


def run_verification(conn, session_id: str) -> dict[str, Any]:
    """对整个目标分区做 SHA-256 校验并推进 verified/failed。"""
    s = conn.execute("SELECT * FROM sessions WHERE id=?", (session_id,)).fetchone()
    part = conn.execute(
        "SELECT data FROM partitions WHERE slot=?", (s["target_slot"],)
    ).fetchone()
    actual = fw.sha256_hex(bytes(part["data"]))
    ok = actual == s["target_sha256"]
    pending = conn.execute(
        "SELECT COUNT(*) AS c FROM plan_pages WHERE session_id=? AND status='pending'",
        (session_id,),
    ).fetchone()["c"]

    if pending > 0:
        detail = f"仍有 {pending} 页未传输，不能做整区校验"
        conn.execute(
            "UPDATE sessions SET verify_ok=0, verify_detail=?, updated_at=? WHERE id=?",
            (detail, now_iso(), session_id),
        )
        return {"ok": False, "blocked": True, "detail": detail,
                "slot_sha256": actual, "target_sha256": s["target_sha256"]}

    new_status = "verified" if ok else "failed"
    detail = (
        "整区 SHA-256 与目标一致，允许下次重启试启动"
        if ok
        else "整区 SHA-256 不一致，禁止试启动，继续使用旧区"
    )
    conn.execute(
        "UPDATE sessions SET status=?, verify_ok=?, verify_detail=?, updated_at=? WHERE id=?",
        (new_status, 1 if ok else 0,
         f"{detail}; slot={actual}; target={s['target_sha256']}", now_iso(), session_id),
    )
    return {
        "ok": ok,
        "blocked": False,
        "detail": detail,
        "status": new_status,
        "slot_sha256": actual,
        "target_sha256": s["target_sha256"],
    }


def add_boot_event(
    conn,
    *,
    event_type: str,
    selected_slot: Optional[str],
    boot_role: Optional[str],
    reason: str,
    summary: Optional[dict],
) -> int:
    cur = conn.execute(
        "INSERT INTO boot_events(at, event_type, selected_slot, boot_role, reason, summary_json)"
        " VALUES(?,?,?,?,?,?)",
        (
            now_iso(),
            event_type,
            selected_slot,
            boot_role,
            reason,
            json.dumps(summary or {}, ensure_ascii=False),
        ),
    )
    return cur.lastrowid


# --------------------------------------------------------------------------- #
# 基础信息
# --------------------------------------------------------------------------- #

@app.get("/", tags=["meta"])
def root() -> dict:
    return {
        "service": "gateway-ab-drill",
        "docs": "/docs",
        "workflow": [
            "POST /api/admin/init",
            "POST /api/installs/plan",
            "POST /api/installs/{id}/step （可反复，支持重启进程后续装）",
            "POST /api/installs/{id}/verify （最后一步会自动校验）",
            "POST /api/boot/reboot （verified 后第一次重启=试启动）",
            "POST /api/boot/confirm （试启动后确认；不确认再次 reboot 即回退）",
        ],
    }


@app.get("/api/health", tags=["meta"])
def health() -> dict:
    with store.tx() as conn:
        return {"ok": True, "time": now_iso(), "boot_state": boot_state(conn)}


# --------------------------------------------------------------------------- #
# 初始化与分区查询
# --------------------------------------------------------------------------- #

@app.post("/api/admin/init", tags=["partition"])
def initialize(req: InitRequest) -> dict:
    """初始化（或重置）A/B 两区镜像，默认确认 A 区为启动区。"""
    # 先完整解析/校验，确保非法输入不会改动既有分区
    try:
        if req.image_a_hex or req.image_b_hex:
            if not (req.image_a_hex and req.image_b_hex):
                raise fw.FirmwareError("自定义镜像必须同时提供 image_a_hex 与 image_b_hex")
            image_a = fw.validate_image(fw.decode_blob(req.image_a_hex), "image_a")
            image_b = fw.validate_image(fw.decode_blob(req.image_b_hex), "image_b")
            if len(image_a) != len(image_b):
                raise fw.FirmwareError("A/B 镜像必须等长")
        else:
            image_a = fw.demo_image(b"A1", req.pages, req.seed)
            image_b = fw.demo_image(b"B0", req.pages, req.seed + 1)
    except fw.FirmwareError as exc:
        raise HTTPException(
            status_code=422, detail={"code": "INVALID_IMAGE", "message": str(exc)}
        ) from exc

    with OPS_LOCK, store.tx() as conn:
        for table in ("plan_pages", "sessions", "boot_events", "partitions", "meta"):
            conn.execute(f"DELETE FROM {table}")  # noqa: S608 (固定表名)
        ts = now_iso()
        conn.execute(
            "INSERT INTO partitions(slot, data, updated_at) VALUES(?,?,?)",
            ("A", image_a, ts),
        )
        conn.execute(
            "INSERT INTO partitions(slot, data, updated_at) VALUES(?,?,?)",
            ("B", image_b, ts),
        )
        set_meta(conn, "initialized", "1")
        set_meta(conn, "confirmed_slot", "A")
        set_meta(conn, "boot_phase", "normal")
        set_meta(conn, "trial_slot", None)
        set_meta(conn, "active_session_id", None)
        summaries = {
            "A": fw.image_summary(image_a),
            "B": fw.image_summary(image_b),
        }
        event_id = add_boot_event(
            conn,
            event_type="init",
            selected_slot="A",
            boot_role="confirmed",
            reason="初始化 A/B 两区，默认从 A 区启动",
            summary={
                "selected_slot": "A",
                **fw.image_summary(image_a),
                "partitions": summaries,
            },
        )
        state = boot_state(conn)

    return {
        "message": "initialized; A is the confirmed boot slot",
        "event_id": event_id,
        "boot_state": state,
        "partitions": summaries,
    }


@app.get("/api/partitions", tags=["partition"])
def list_partitions(include_hex: bool = False) -> dict:
    with store.tx() as conn:
        require_initialized(conn)
        rows = conn.execute("SELECT * FROM partitions ORDER BY slot").fetchall()
        out = []
        for r in rows:
            data = bytes(r["data"])
            item = {
                "slot": r["slot"],
                "updated_at": r["updated_at"],
                **fw.image_summary(data),
            }
            if include_hex:
                item["image_hex"] = data.hex()
            out.append(item)
        return {"partitions": out, "boot_state": boot_state(conn)}


@app.get("/api/partitions/{slot}", tags=["partition"])
def get_partition(slot: str, include_hex: bool = False) -> dict:
    slot = slot.upper()
    if slot not in ("A", "B"):
        raise HTTPException(status_code=404, detail={"code": "UNKNOWN_SLOT"})
    with store.tx() as conn:
        require_initialized(conn)
        r = conn.execute("SELECT * FROM partitions WHERE slot=?", (slot,)).fetchone()
        if r is None:  # pragma: no cover
            raise HTTPException(status_code=404, detail={"code": "SLOT_EMPTY"})
        data = bytes(r["data"])
        out = {
            "slot": slot,
            "updated_at": r["updated_at"],
            **fw.image_summary(data),
        }
        if include_hex:
            out["image_hex"] = data.hex()
        return out


# --------------------------------------------------------------------------- #
# 安装规划 / 受理
# --------------------------------------------------------------------------- #

@app.post("/api/installs/plan", status_code=201, tags=["install"])
def create_plan(req: PlanRequest) -> dict:
    """提交目标镜像与两项上限；存在可行组合才受理并创建唯一安装会话。"""
    try:
        target = fw.validate_image(fw.decode_blob(req.target_image_hex), "target")
    except fw.FirmwareError as exc:
        raise HTTPException(
            status_code=422, detail={"code": "INVALID_IMAGE", "message": str(exc)}
        ) from exc

    with OPS_LOCK, store.tx() as conn:
        require_initialized(conn)
        state = boot_state(conn)
        if state["active_session_id"] and state["active_session_status"] in (
            "installing",
            "verified",
            "trial",
        ):
            raise HTTPException(
                status_code=409,
                detail={
                    "code": "ACTIVE_INSTALL_EXISTS",
                    "message": "一次只装一版：请先完成/确认/回退或取消当前安装",
                    "current": state,
                },
            )

        confirmed = state["confirmed_slot"]
        target_slot = other_slot(confirmed)
        base_row = conn.execute(
            "SELECT data FROM partitions WHERE slot=?", (confirmed,)
        ).fetchone()
        target_row = conn.execute(
            "SELECT data FROM partitions WHERE slot=?", (target_slot,)
        ).fetchone()
        base_image = bytes(base_row["data"])
        standby_image = bytes(target_row["data"])

        if len(target) != len(base_image):
            raise HTTPException(
                status_code=422,
                detail={
                    "code": "LENGTH_MISMATCH",
                    "message": (
                        f"目标镜像 {len(target)}B 与分区镜像 {len(base_image)}B 不等长"
                    ),
                },
            )

        options = fw.compute_page_options(target, standby_image, base_image)
        combo = fw.find_combination(
            options, req.max_transfer_bytes, req.max_base_reads
        )

        if not combo.feasible:
            # 关键：无解时在此之前没有任何写操作，分区原样保留
            raise HTTPException(
                status_code=422,
                detail={
                    "code": "NO_FEASIBLE_COMBINATION",
                    "message": "不存在同时满足传输字节上限与基页读取上限的组合，分区未改动",
                    "limits": {
                        "max_transfer_bytes": req.max_transfer_bytes,
                        "max_base_reads": req.max_base_reads,
                    },
                    "cost_diagnostics": combo.diagnostics,
                },
            )

        fw.apply_choice(options, combo)
        sid = "inst_" + uuid.uuid4().hex[:12]
        ts = now_iso()
        conn.execute(
            "INSERT INTO sessions(id, target_slot, base_slot, page_size, page_count,"
            " target_sha256, target_blob, max_transfer_bytes, max_base_reads, status,"
            " total_transfer_bytes, total_base_reads, created_at, updated_at)"
            " VALUES(?,?,?,?,?,?,?,?,?, 'installing', ?,?,?,?)",
            (
                sid,
                target_slot,
                confirmed,
                fw.PAGE_SIZE,
                len(options),
                fw.sha256_hex(target),
                target,
                req.max_transfer_bytes,
                req.max_base_reads,
                combo.total_bytes,
                combo.total_reads,
                ts,
                ts,
            ),
        )
        for o in options:
            status = "reused" if o.method == "same" else "pending"
            conn.execute(
                "INSERT INTO plan_pages(session_id, idx, method, payload, payload_len,"
                " cost_bytes, cost_reads, raw_option_bytes, xor_option_bytes,"
                " status, updated_at)"
                " VALUES(?,?,?,?,?,?,?,?,?,?,?)",
                (
                    sid,
                    o.index,
                    o.method,
                    o.payload,
                    len(o.payload) if o.payload is not None else 0,
                    o.cost_bytes,
                    o.cost_reads,
                    o.raw_bytes,
                    o.xor_bytes,
                    status,
                    ts,
                ),
            )
        set_meta(conn, "active_session_id", sid)

        verification = None
        pending = [o for o in options if o.method != "same"]
        if not pending:
            # 备用区已经逐页等于目标：零传输，直接进入整区校验
            verification = run_verification(conn, sid)

        srow = conn.execute("SELECT * FROM sessions WHERE id=?", (sid,)).fetchone()
        result = {
            "accepted": True,
            "selection_rule": "满足两项上限的组合中取累计传输字节最少，并列取基页读取更少",
            "feasible_combinations": combo.feasible_count,
            "verification": verification,
            "session": session_detail(conn, srow, include_bodies=req.include_bodies),
            "boot_state": boot_state(conn),
        }
    return result


@app.get("/api/installs/current", tags=["install"])
def get_current_install(include_bodies: bool = False) -> dict:
    with store.tx() as conn:
        require_initialized(conn)
        active_id = get_meta(conn, "active_session_id")
        if not active_id:
            return {"active": None, "boot_state": boot_state(conn)}
        row = load_session(conn, "current")
        return {
            "active": session_detail(conn, row, include_bodies=include_bodies),
            "boot_state": boot_state(conn),
        }


@app.get("/api/installs/{session_id}", tags=["install"])
def get_install(session_id: str, include_bodies: bool = False) -> dict:
    with store.tx() as conn:
        require_initialized(conn)
        row = load_session(conn, session_id)
        return {
            "session": session_detail(conn, row, include_bodies=include_bodies),
            "boot_state": boot_state(conn),
        }


@app.post("/api/installs/{session_id}/step", tags=["install"])
def step_install(session_id: str, req: Optional[StepRequest] = None) -> dict:
    """单步传写一页（xor_zlib 页此刻模拟设备读基页还原）。"""
    req = req or StepRequest()
    with OPS_LOCK, store.tx() as conn:
        require_initialized(conn)
        s = load_session(conn, session_id)
        sid = s["id"]
        if s["status"] != "installing":
            raise HTTPException(
                status_code=409,
                detail={
                    "code": "SESSION_NOT_STEPPABLE",
                    "message": f"会话状态为 {s['status']}，不能继续传页",
                    "session_id": sid,
                },
            )

        row = conn.execute(
            "SELECT * FROM plan_pages WHERE session_id=? AND status='pending'"
            " ORDER BY idx LIMIT 1",
            (sid,),
        ).fetchone()
        if row is None:
            raise HTTPException(
                status_code=409,
                detail={"code": "NO_PENDING_PAGES",
                        "message": "没有待传页，请调用 verify 或直接 reboot"},
            )
        if req.page_index is not None and req.page_index != row["idx"]:
            raise HTTPException(
                status_code=409,
                detail={
                    "code": "PAGE_ORDER_MISMATCH",
                    "message": "按页序传写，请先传最早的待传页",
                    "expected_page_index": row["idx"],
                    "requested_page_index": req.page_index,
                },
            )

        idx = row["idx"]
        part = conn.execute(
            "SELECT data FROM partitions WHERE slot=?", (s["target_slot"],)
        ).fetchone()
        buf = bytearray(bytes(part["data"]))
        payload = bytes(row["payload"]) if row["payload"] is not None else b""

        step_reads = 0
        if row["method"] == "raw":
            restored = payload
        elif row["method"] == "xor_zlib":
            step_reads = 1
            base_row = conn.execute(
                "SELECT data FROM partitions WHERE slot=?", (s["base_slot"],)
            ).fetchone()
            base_page = fw.page_of(bytes(base_row["data"]), idx)
            try:
                restored = fw.restore_xor_payload(payload, base_page)
            except fw.FirmwareError as exc:
                raise HTTPException(
                    status_code=422,
                    detail={"code": "RESTORE_FAILED", "message": str(exc)},
                ) from exc
        else:  # pragma: no cover - same 页不会是 pending
            raise HTTPException(status_code=500, detail={"code": "BAD_PAGE_METHOD"})

        if len(restored) != fw.PAGE_SIZE:
            raise HTTPException(
                status_code=500, detail={"code": "BAD_RESTORED_PAGE_LENGTH"}
            )

        start = idx * fw.PAGE_SIZE
        buf[start : start + fw.PAGE_SIZE] = restored
        conn.execute(
            "UPDATE partitions SET data=?, updated_at=? WHERE slot=?",
            (bytes(buf), now_iso(), s["target_slot"]),
        )
        restored12 = fw.sha256_hex(restored)[:12]
        conn.execute(
            "UPDATE plan_pages SET status='written', restored_sha12=?, updated_at=?"
            " WHERE session_id=? AND idx=?",
            (restored12, now_iso(), sid, idx),
        )
        conn.execute(
            "UPDATE sessions SET transferred_bytes=transferred_bytes+?,"
            " base_reads=base_reads+?, updated_at=? WHERE id=?",
            (row["payload_len"], step_reads, now_iso(), sid),
        )

        remaining = conn.execute(
            "SELECT COUNT(*) AS c FROM plan_pages WHERE session_id=? AND status='pending'",
            (sid,),
        ).fetchone()["c"]
        verification = None
        if remaining == 0:
            verification = run_verification(conn, sid)

        s2 = conn.execute("SELECT * FROM sessions WHERE id=?", (sid,)).fetchone()
        import base64

        result = {
            "step": {
                "session_id": sid,
                "page_index": idx,
                "method": row["method"],
                "transferred_bytes_this_step": row["payload_len"],
                "base_reads_this_step": step_reads,
                "base_page_index": idx if row["method"] == "xor_zlib" else None,
                "payload_base64": base64.b64encode(payload).decode(),
                "restored_sha256_12": restored12,
            },
            "verification": verification,
            "session": session_detail(conn, s2),
        }
    return result


@app.post("/api/installs/{session_id}/verify", tags=["install"])
def verify_install(session_id: str) -> dict:
    with OPS_LOCK, store.tx() as conn:
        require_initialized(conn)
        s = load_session(conn, session_id)
        sid = s["id"]
        if s["status"] not in ("installing", "failed", "verified"):
            raise HTTPException(
                status_code=409,
                detail={
                    "code": "VERIFY_NOT_ALLOWED",
                    "message": f"会话状态 {s['status']} 不允许校验",
                },
            )
        pending = conn.execute(
            "SELECT COUNT(*) AS c FROM plan_pages WHERE session_id=? AND status='pending'",
            (sid,),
        ).fetchone()["c"]
        if pending > 0:
            raise HTTPException(
                status_code=409,
                detail={
                    "code": "VERIFY_INCOMPLETE",
                    "message": f"仍有 {pending} 页待传，整区校验无意义",
                    "pending_pages": pending,
                },
            )
        verification = run_verification(conn, sid)
        s2 = conn.execute("SELECT * FROM sessions WHERE id=?", (sid,)).fetchone()
        return {"verification": verification, "session": session_detail(conn, s2)}


@app.post("/api/installs/{session_id}/cancel", tags=["install"])
def cancel_install(session_id: str) -> dict:
    """放弃当前安装占用；已写入分区的页保留（之后可作为备用区相同页沿用）。"""
    with OPS_LOCK, store.tx() as conn:
        require_initialized(conn)
        s = load_session(conn, session_id)
        sid = s["id"]
        if s["status"] in ("confirmed", "cancelled", "rolled_back"):
            raise HTTPException(
                status_code=409,
                detail={"code": "SESSION_TERMINAL", "status": s["status"]},
            )
        conn.execute(
            "UPDATE sessions SET status='cancelled', updated_at=? WHERE id=?",
            (now_iso(), sid),
        )
        if get_meta(conn, "active_session_id") == sid:
            set_meta(conn, "active_session_id", None)
        return {
            "cancelled": sid,
            "note": "已写页保留在目标分区，未回滚分区字节",
            "boot_state": boot_state(conn),
        }


# --------------------------------------------------------------------------- #
# 模拟启动 / 确认
# --------------------------------------------------------------------------- #

@app.get("/api/boot/state", tags=["boot"])
def get_boot_state() -> dict:
    with store.tx() as conn:
        require_initialized(conn)
        return boot_state(conn)


@app.post("/api/boot/reboot", tags=["boot"])
def reboot(req: Optional[RebootRequest] = None) -> dict:
    """模拟一次设备重启：按当前安装/确认状态选择分区，并真实读取分区算摘要。"""
    req = req or RebootRequest()
    with OPS_LOCK, store.tx() as conn:
        require_initialized(conn)
        state = boot_state(conn)
        confirmed = state["confirmed_slot"]
        phase = state["boot_phase"]
        active_id = state["active_session_id"]
        active_status = state["active_session_status"]

        selected_slot: str
        role: str
        reason: str

        if phase == "trial":
            # 试启动后未确认，又重启 -> 回旧区
            trial_slot = state["trial_slot"]
            selected_slot = confirmed
            role = "rollback"
            reason = (
                f"试启动 {trial_slot} 后未确认即再次重启，回退到已确认区 {confirmed}"
            )
            if active_id:
                conn.execute(
                    "UPDATE sessions SET status='rolled_back', verify_detail=?,"
                    " updated_at=? WHERE id=?",
                    ("unconfirmed trial boot; rolled back on next reboot",
                     now_iso(), active_id),
                )
            set_meta(conn, "boot_phase", "normal")
            set_meta(conn, "trial_slot", None)
            set_meta(conn, "active_session_id", None)

        elif active_id and active_status == "verified":
            s = conn.execute(
                "SELECT target_slot FROM sessions WHERE id=?", (active_id,)
            ).fetchone()
            selected_slot = s["target_slot"]
            role = "trial"
            reason = "整区 SHA-256 已通过：本次重启试启动新区（仅一次，未确认）"
            conn.execute(
                "UPDATE sessions SET status='trial', updated_at=? WHERE id=?",
                (now_iso(), active_id),
            )
            set_meta(conn, "boot_phase", "trial")
            set_meta(conn, "trial_slot", selected_slot)

        elif active_id and active_status == "installing":
            selected_slot = confirmed
            role = "confirmed"
            reason = "安装尚未完成：重启后仍启动旧的已确认区，已写页保留可续传"

        elif active_id and active_status == "failed":
            selected_slot = confirmed
            role = "confirmed"
            reason = "整区 SHA-256 校验失败：继续使用旧区，禁止试启动"

        else:
            selected_slot = confirmed
            role = "confirmed"
            reason = "常规启动已确认区"

        part = conn.execute(
            "SELECT data FROM partitions WHERE slot=?", (selected_slot,)
        ).fetchone()
        if part is None:  # pragma: no cover
            raise HTTPException(status_code=500, detail={"code": "SLOT_MISSING"})
        data = bytes(part["data"])
        summary = fw.image_summary(data)
        event_id = add_boot_event(
            conn,
            event_type="boot",
            selected_slot=selected_slot,
            boot_role=role,
            reason=(reason + (f"；备注: {req.note}" if req.note else "")),
            summary=summary,
        )
        result = {
            "event_id": event_id,
            "at": now_iso(),
            "selected_slot": selected_slot,
            "role": role,
            "trial": role == "trial",
            "rolled_back": role == "rollback",
            "reason": reason,
            "summary": summary,
        }
        result["boot_state"] = boot_state(conn)
    return result


@app.post("/api/boot/confirm", tags=["boot"])
def confirm_trial() -> dict:
    """确认当前试启动区为新的默认启动区（仅此入口修改 confirmed_slot）。"""
    with OPS_LOCK, store.tx() as conn:
        require_initialized(conn)
        state = boot_state(conn)
        if state["boot_phase"] != "trial" or not state["trial_slot"]:
            raise HTTPException(
                status_code=409,
                detail={
                    "code": "NO_PENDING_TRIAL",
                    "message": "只有试启动之后才能确认；当前没有未确认的试启动",
                    "boot_state": state,
                },
            )
        trial_slot = state["trial_slot"]
        active_id = state["active_session_id"]
        set_meta(conn, "confirmed_slot", trial_slot)
        set_meta(conn, "boot_phase", "normal")
        set_meta(conn, "trial_slot", None)
        if active_id:
            conn.execute(
                "UPDATE sessions SET status='confirmed', updated_at=? WHERE id=?",
                (now_iso(), active_id),
            )
        set_meta(conn, "active_session_id", None)

        part = conn.execute(
            "SELECT data FROM partitions WHERE slot=?", (trial_slot,)
        ).fetchone()
        summary = fw.image_summary(bytes(part["data"]))
        event_id = add_boot_event(
            conn,
            event_type="confirm",
            selected_slot=trial_slot,
            boot_role="confirmed",
            reason=f"试启动检查通过，确认 {trial_slot} 为新的默认启动区",
            summary=summary,
        )
        return {
            "confirmed_slot": trial_slot,
            "event_id": event_id,
            "summary": summary,
            "boot_state": boot_state(conn),
        }


@app.get("/api/boot/logs", tags=["boot"])
def boot_logs(limit: int = 50) -> dict:
    limit = max(1, min(limit, 500))
    with store.tx() as conn:
        require_initialized(conn)
        rows = conn.execute(
            "SELECT * FROM boot_events ORDER BY id DESC LIMIT ?", (limit,)
        ).fetchall()
        events = []
        for r in rows:
            events.append(
                {
                    "id": r["id"],
                    "at": r["at"],
                    "event_type": r["event_type"],
                    "selected_slot": r["selected_slot"],
                    "boot_role": r["boot_role"],
                    "reason": r["reason"],
                    "summary": json.loads(r["summary_json"]),
                }
            )
        return {"events": events, "boot_state": boot_state(conn)}


# --------------------------------------------------------------------------- #
# /docs 辅助：生成可直接提交的演示目标
# --------------------------------------------------------------------------- #

@app.get("/demo/plan-request", tags=["demo"])
def demo_plan_request(
    max_transfer_bytes: Optional[int] = None,
    max_base_reads: Optional[int] = None,
) -> dict:
    """基于当前分区构造一个能体现 same/raw/xor 三种页的目标，并给出受理参数。"""
    with OPS_LOCK, store.tx() as conn:
        require_initialized(conn)
        state = boot_state(conn)
        confirmed = state["confirmed_slot"]
        standby = other_slot(confirmed)
        base_img = bytes(
            conn.execute("SELECT data FROM partitions WHERE slot=?", (confirmed,)).fetchone()["data"]
        )
        standby_img = bytes(
            conn.execute("SELECT data FROM partitions WHERE slot=?", (standby,)).fetchone()["data"]
        )

        n = len(base_img) // fw.PAGE_SIZE
        target = bytearray(base_img)

        # 1) 第 0 页做少量稀疏修改 -> 与基页 XOR 几乎全 0，压缩率极高
        target[40] ^= 0x01
        target[41] ^= 0x80
        target[42] = (target[42] + 7) & 0xFF

        # 2) 最后一页填确定性伪随机 -> 不可压缩，raw 比 xor_zlib 更省
        rnd_idx = n - 1
        seed = 0x12345678
        for j in range(fw.PAGE_SIZE):
            seed = (1103515245 * seed + 12345) & 0xFFFFFFFF
            target[rnd_idx * fw.PAGE_SIZE + j] = (seed >> 16) & 0xFF

        # 3) 中间一页直接复制备用区现有页 -> same，0 代价
        same_idx = 2 if n >= 4 else (0 if rnd_idx != 0 else -1)
        if same_idx >= 0 and same_idx != rnd_idx:
            target[same_idx * fw.PAGE_SIZE : (same_idx + 1) * fw.PAGE_SIZE] = (
                fw.page_of(standby_img, same_idx)
            )

        target_b = bytes(target)
        options = fw.compute_page_options(target_b, standby_img, base_img)
        wide = fw.find_combination(options, 10**9, 10**9)
        fw.apply_choice(options, wide)

        body = {
            "target_image_hex": target_b.hex(),
            "max_transfer_bytes": (
                max_transfer_bytes
                if max_transfer_bytes is not None
                else wide.total_bytes
            ),
            "max_base_reads": (
                max_base_reads if max_base_reads is not None else wide.total_reads
            ),
        }
        return {
            "hint": "把 request_body 贴到 POST /api/installs/plan；默认上限取无约束最优组合的总代价，必然受理",
            "request_body": body,
            "target_sha256": fw.sha256_hex(target_b),
            "preview_optimal_totals": {
                "transfer_bytes": wide.total_bytes,
                "base_reads": wide.total_reads,
            },
            "preview_pages": [o.as_plan_dict() for o in options],
        }


@app.get("/favicon.ico", include_in_schema=False)
def favicon() -> "Response":
    from fastapi import Response

    return Response(status_code=204)


@app.get("/docs-quick", include_in_schema=False)
def docs_quick_redirect() -> RedirectResponse:
    return RedirectResponse(url="/docs")
