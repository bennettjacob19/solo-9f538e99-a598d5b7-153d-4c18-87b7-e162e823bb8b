"""旧轮次分批回收引擎（与 FastAPI 解耦，可独立单测）。

口径（对应需求）：
- 回收对象：``sealed`` 状态的旧轮次（当前 active 轮永不回收）。
- 每批**逐条**访问旧 ``plan_pages`` / ``sessions`` / ``boot_events``，
  每条记录“按主键 SELECT 一次 + DELETE 一次”合计 2 次访问，
  一批内三类记录的访问次数合计不超过 ``BATCH_ACCESS_LIMIT``（128）。
- 三类行清空后，才回收该轮 ``partitions``（整块删除，单独计数，
  不计入 128 的逐条访问上限）并把轮次置为 ``reclaimed``。
- 暂停/继续/游标/累计统计全部落 meta，进程重启后按最后一次成功批次接续。
- 回收释放的 SQLite 页进入 freelist，随后的新安装写操作直接复用该空间。
"""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any, Optional

from .storage import get_meta, set_meta

# 每批“逐条访问”上限（SELECT + DELETE 各算一次访问）
BATCH_ACCESS_LIMIT = 128
# 每删除一条业务行的访问次数
ACCESSES_PER_ROW = 2

META_PAUSED = "reclaim_paused"            # "1" / "0"
META_BATCHES = "reclaim_batches"          # 已完成批次数
META_ACCESSES = "reclaim_accesses"        # 累计逐条访问次数
META_ROWS = "reclaim_rows_deleted"        # 累计删除行数（三类表）
META_PARTITIONS = "reclaim_partitions"    # 累计回收分区块数
META_LAST_AT = "reclaim_last_at"
META_LAST_BATCH = "reclaim_last_batch"    # 最近一批的 JSON 摘要


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def _meta_int(conn, key: str) -> int:
    raw = get_meta(conn, key)
    return int(raw) if raw not in (None, "") else 0


def is_paused(conn) -> bool:
    return get_meta(conn, META_PAUSED) == "1"


def set_paused(conn, paused: bool) -> None:
    set_meta(conn, META_PAUSED, "1" if paused else "0")


def gc_stats(conn) -> dict[str, int]:
    return {
        "batches": _meta_int(conn, META_BATCHES),
        "accesses": _meta_int(conn, META_ACCESSES),
        "rows_deleted": _meta_int(conn, META_ROWS),
        "partitions_reclaimed": _meta_int(conn, META_PARTITIONS),
    }


def freelist_count(conn) -> int:
    """SQLite 空闲页数：回收删除的页先进入这里，随后被新写操作复用。"""
    return conn.execute("PRAGMA freelist_count").fetchone()[0]


def page_size(conn) -> int:
    return conn.execute("PRAGMA page_size").fetchone()[0]


def sealed_rounds(conn) -> list[int]:
    rows = conn.execute(
        "SELECT round_id FROM rounds WHERE status='sealed' ORDER BY round_id"
    ).fetchall()
    return [r["round_id"] for r in rows]


def pending_counts(conn, round_id: int) -> dict[str, int]:
    """某轮待回收的逐条行数（三类表），每次都按主键现查，不依赖脆弱游标。"""
    out: dict[str, int] = {}
    out["plan_pages"] = conn.execute(
        "SELECT COUNT(*) AS c FROM plan_pages pp"
        " JOIN sessions s ON s.id = pp.session_id WHERE s.round_id=?",
        (round_id,),
    ).fetchone()["c"]
    out["sessions"] = conn.execute(
        "SELECT COUNT(*) AS c FROM sessions WHERE round_id=?", (round_id,)
    ).fetchone()["c"]
    out["boot_events"] = conn.execute(
        "SELECT COUNT(*) AS c FROM boot_events WHERE round_id=?", (round_id,)
    ).fetchone()["c"]
    out["partitions"] = conn.execute(
        "SELECT COUNT(*) AS c FROM partitions WHERE round_id=?", (round_id,)
    ).fetchone()["c"]
    out["total_rows"] = out["plan_pages"] + out["sessions"] + out["boot_events"]
    return out


def all_pending(conn) -> list[dict[str, Any]]:
    """所有 sealed 轮的待回收明细，按轮次升序（先封先收）。"""
    result = []
    for rid in sealed_rounds(conn):
        counts = pending_counts(conn, rid)
        result.append({"round_id": rid, **counts})
    return result


def total_pending_rows(conn) -> int:
    return sum(item["total_rows"] for item in all_pending(conn))


def _delete_one_row(conn, table: str, round_id: int) -> bool:
    """逐条删除并真实访问：按主键 SELECT 一次 + DELETE 一次。

    plan_pages 通过 sessions 关联到轮次，先删它（外键依赖）。
    返回是否真的删到一条。
    """
    if table == "plan_pages":
        row = conn.execute(
            "SELECT pp.session_id, pp.idx FROM plan_pages pp"
            " JOIN sessions s ON s.id = pp.session_id"
            " WHERE s.round_id=? ORDER BY pp.session_id, pp.idx LIMIT 1",
            (round_id,),
        ).fetchone()
        if row is None:
            return False
        conn.execute(
            "DELETE FROM plan_pages WHERE session_id=? AND idx=?",
            (row["session_id"], row["idx"]),
        )
        return True

    if table == "sessions":
        row = conn.execute(
            "SELECT id FROM sessions WHERE round_id=? ORDER BY id LIMIT 1",
            (round_id,),
        ).fetchone()
        if row is None:
            return False
        conn.execute("DELETE FROM sessions WHERE id=?", (row["id"],))
        return True

    if table == "boot_events":
        row = conn.execute(
            "SELECT id FROM boot_events WHERE round_id=? ORDER BY id LIMIT 1",
            (round_id,),
        ).fetchone()
        if row is None:
            return False
        conn.execute("DELETE FROM boot_events WHERE id=?", (row["id"],))
        return True

    raise ValueError(f"unknown reclaim table {table}")


# 顺序很重要：先删子表 plan_pages，再删父表 sessions
ROW_TABLES = ("plan_pages", "sessions", "boot_events")


def run_batch(conn, *, access_limit: int = BATCH_ACCESS_LIMIT,
              force: bool = False) -> dict[str, Any]:
    """执行一个回收批次（在调用方事务内运行，随调用方一起提交）。

    ``force=True`` 时忽略暂停标志（手动“收一批”），仍受访问上限约束。
    """
    paused = is_paused(conn) and not force
    rounds_before = sealed_rounds(conn)

    batch = {
        "at": now_iso(),
        "ran": False,
        "paused": paused,
        "access_limit": access_limit,
        "accesses_this_batch": 0,
        "rows_deleted_this_batch": 0,
        "by_table": {t: 0 for t in ROW_TABLES},
        "partitions_reclaimed_this_batch": [],
        "rounds_reclaimed_this_batch": [],
        "pending_rows_before": total_pending_rows(conn),
        "pending_rounds": list(rounds_before),
    }
    # 尚未成功初始化（如 v0 未初始化卷的占位轮 1）：不回收，留给首次 init 接管
    if get_meta(conn, "initialized") != "1":
        batch["paused"] = True
        batch["pending_rows_after"] = total_pending_rows(conn)
        return batch
    if paused or not rounds_before:
        batch["pending_rows_after"] = total_pending_rows(conn)
        return batch

    batch["ran"] = True
    accesses = 0
    rows_deleted = 0
    by_table = {t: 0 for t in ROW_TABLES}
    partitions_reclaimed: list[dict[str, Any]] = []
    rounds_reclaimed: list[int] = []

    for rid in rounds_before:
        # 逐条回收三类业务行，整批共享 128 访问预算
        for table in ROW_TABLES:
            while accesses + ACCESSES_PER_ROW <= access_limit:
                if not _delete_one_row(conn, table, rid):
                    break
                accesses += ACCESSES_PER_ROW
                rows_deleted += 1
                by_table[table] += 1
            if accesses + ACCESSES_PER_ROW > access_limit:
                break
        if accesses + ACCESSES_PER_ROW > access_limit:
            break

        # 三类行已清空（本批预算还有余量）：回收分区块并封单轮次
        remaining = pending_counts(conn, rid)
        if remaining["total_rows"] == 0:
            parts = conn.execute(
                "SELECT slot FROM partitions WHERE round_id=? ORDER BY slot", (rid,)
            ).fetchall()
            slots = [p["slot"] for p in parts]
            conn.execute("DELETE FROM partitions WHERE round_id=?", (rid,))
            conn.execute(
                "UPDATE rounds SET status='reclaimed', reclaimed_at=? WHERE round_id=?",
                (now_iso(), rid),
            )
            partitions_reclaimed.append({"round_id": rid, "slots": slots})
            rounds_reclaimed.append(rid)

    # 持久化累计进度（与本批删除在同一事务里提交）
    stats_before = gc_stats(conn)
    new_batches = stats_before["batches"] + 1
    new_accesses = stats_before["accesses"] + accesses
    new_rows = stats_before["rows_deleted"] + rows_deleted
    new_parts = stats_before["partitions_reclaimed"] + sum(
        len(p["slots"]) for p in partitions_reclaimed
    )
    set_meta(conn, META_BATCHES, str(new_batches))
    set_meta(conn, META_ACCESSES, str(new_accesses))
    set_meta(conn, META_ROWS, str(new_rows))
    set_meta(conn, META_PARTITIONS, str(new_parts))
    set_meta(conn, META_LAST_AT, batch["at"])

    batch.update(
        {
            "accesses_this_batch": accesses,
            "rows_deleted_this_batch": rows_deleted,
            "by_table": by_table,
            "partitions_reclaimed_this_batch": partitions_reclaimed,
            "rounds_reclaimed_this_batch": rounds_reclaimed,
        }
    )
    set_meta(conn, META_LAST_BATCH, _json_dumps(batch))
    batch["pending_rows_after"] = total_pending_rows(conn)
    batch["cumulative"] = {
        "batches": new_batches,
        "accesses": new_accesses,
        "rows_deleted": new_rows,
        "partitions_reclaimed": new_parts,
    }
    return batch


def _json_dumps(obj: Any) -> str:
    import json

    return json.dumps(obj, ensure_ascii=False)


def last_batch(conn) -> Optional[dict[str, Any]]:
    import json

    raw = get_meta(conn, META_LAST_BATCH)
    if not raw:
        return None
    try:
        return json.loads(raw)
    except ValueError:  # pragma: no cover
        return None


def full_status(conn) -> dict[str, Any]:
    """回收总览：暂停态、累计统计、实访问条数、待回收明细、freelist。"""
    pending = all_pending(conn)
    stats = gc_stats(conn)
    ps = page_size(conn)
    free_pages = freelist_count(conn)
    return {
        "paused": is_paused(conn),
        "batch_access_limit": BATCH_ACCESS_LIMIT,
        "accesses_per_row": ACCESSES_PER_ROW,
        "cumulative": stats,
        "last_batch_at": get_meta(conn, META_LAST_AT),
        "last_batch": last_batch(conn),
        "pending_rounds": pending,
        "pending_rows_total": sum(p["total_rows"] for p in pending),
        "space": {
            "sqlite_page_size": ps,
            "freelist_pages": free_pages,
            "freelist_bytes": free_pages * ps,
            "note": "删除产生的空闲页由 SQLite 自动复用给后续新安装的写入",
        },
    }
