"""SQLite 持久化：轮次（round）、A/B 分区、安装会话、逐页进度、启动事件。

schema 版本：
- v1（当前）：所有业务表带 ``round_id``，每轮初始化只写新轮数据；
  被封存（sealed）旧轮的行由后台回收器分批删除（见 ``app/reclaim.py``）。
- v0（历史）：无 ``round_id`` 的单轮表结构。打开旧 SQLite 卷时自动迁移：
  旧数据整体归入轮次 1 并保持 active，安装进度/启动日志不丢，可直接续装。
"""

from __future__ import annotations

import os
import sqlite3
from contextlib import contextmanager
from pathlib import Path
from typing import Iterator

SCHEMA_VERSION = 1

SCHEMA_V1 = """
CREATE TABLE IF NOT EXISTS meta (
    key   TEXT PRIMARY KEY,
    value TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS rounds (
    round_id     INTEGER PRIMARY KEY,
    status       TEXT NOT NULL,              -- active | sealed | reclaimed
    created_at   TEXT NOT NULL,
    sealed_at    TEXT,
    reclaimed_at TEXT
);

CREATE TABLE IF NOT EXISTS partitions (
    round_id    INTEGER NOT NULL REFERENCES rounds(round_id),
    slot        TEXT NOT NULL,
    data        BLOB NOT NULL,
    updated_at  TEXT NOT NULL,
    PRIMARY KEY (round_id, slot)
);

CREATE TABLE IF NOT EXISTS sessions (
    id                  TEXT PRIMARY KEY,
    round_id            INTEGER NOT NULL REFERENCES rounds(round_id),
    target_slot         TEXT NOT NULL,
    base_slot           TEXT NOT NULL,
    page_size           INTEGER NOT NULL,
    page_count          INTEGER NOT NULL,
    target_sha256       TEXT NOT NULL,
    target_blob         BLOB NOT NULL,
    max_transfer_bytes  INTEGER NOT NULL,
    max_base_reads      INTEGER NOT NULL,
    status              TEXT NOT NULL,
    total_transfer_bytes INTEGER NOT NULL,
    total_base_reads    INTEGER NOT NULL,
    transferred_bytes   INTEGER NOT NULL DEFAULT 0,
    base_reads          INTEGER NOT NULL DEFAULT 0,
    verify_ok           INTEGER,
    verify_detail       TEXT,
    created_at          TEXT NOT NULL,
    updated_at          TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_sessions_round ON sessions(round_id);

CREATE TABLE IF NOT EXISTS plan_pages (
    session_id  TEXT NOT NULL REFERENCES sessions(id),
    idx         INTEGER NOT NULL,
    method      TEXT NOT NULL,              -- same | raw | xor_zlib
    payload     BLOB,
    payload_len INTEGER NOT NULL DEFAULT 0,
    cost_bytes  INTEGER NOT NULL,
    cost_reads  INTEGER NOT NULL,
    raw_option_bytes INTEGER,
    xor_option_bytes INTEGER,
    status      TEXT NOT NULL,              -- reused | pending | written
    restored_sha12 TEXT,
    updated_at  TEXT,
    PRIMARY KEY (session_id, idx)
);

CREATE TABLE IF NOT EXISTS boot_events (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    round_id    INTEGER NOT NULL REFERENCES rounds(round_id),
    at          TEXT NOT NULL,
    event_type  TEXT NOT NULL,              -- boot | confirm | init
    selected_slot TEXT,
    boot_role   TEXT,                       -- confirmed | trial | rollback
    reason      TEXT,
    summary_json TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_boot_events_round ON boot_events(round_id);
"""

# v0 -> v1 迁移：rounds/partitions 需要重建，sessions/boot_events 直接加列回填。
# 注意：必须逐条 execute（executescript 会隐式提交，破坏 defer_foreign_keys 事务）。
MIGRATION_V0_TO_V1 = [
    """
CREATE TABLE IF NOT EXISTS rounds (
    round_id     INTEGER PRIMARY KEY,
    status       TEXT NOT NULL,
    created_at   TEXT NOT NULL,
    sealed_at    TEXT,
    reclaimed_at TEXT
)
""",
    """
CREATE TABLE partitions_v1 (
    round_id    INTEGER NOT NULL REFERENCES rounds(round_id),
    slot        TEXT NOT NULL,
    data        BLOB NOT NULL,
    updated_at  TEXT NOT NULL,
    PRIMARY KEY (round_id, slot)
)
""",
    "INSERT INTO partitions_v1(round_id, slot, data, updated_at)"
    " SELECT 1, slot, data, updated_at FROM partitions",
    "DROP TABLE partitions",
    "ALTER TABLE partitions_v1 RENAME TO partitions",
    "ALTER TABLE sessions ADD COLUMN round_id INTEGER",
    "UPDATE sessions SET round_id = 1",
    "CREATE INDEX IF NOT EXISTS idx_sessions_round ON sessions(round_id)",
    "ALTER TABLE boot_events ADD COLUMN round_id INTEGER",
    "UPDATE boot_events SET round_id = 1",
    "CREATE INDEX IF NOT EXISTS idx_boot_events_round ON boot_events(round_id)",
]

DEFAULT_DB_PATH = "data/gateway.db"


def resolve_db_path() -> str:
    return (
        os.environ.get("GATEWAY_DB_PATH")
        or os.environ.get("DB_PATH")
        or DEFAULT_DB_PATH
    )


def _table_has_column(conn: sqlite3.Connection, table: str, column: str) -> bool:
    rows = conn.execute(f"PRAGMA table_info({table})").fetchall()
    return any(r[1] == column for r in rows)


class Store:
    def __init__(self, path: str | Path | None = None) -> None:
        self.path = str(path or resolve_db_path())
        if self.path != ":memory:":
            Path(self.path).expanduser().parent.mkdir(parents=True, exist_ok=True)
        self.init_schema()

    def connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self.path, timeout=15)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA foreign_keys = ON")
        conn.execute("PRAGMA journal_mode = WAL")
        return conn

    @contextmanager
    def tx(self) -> Iterator[sqlite3.Connection]:
        """事务上下文：正常退出提交，异常回滚，最终关闭连接。"""
        conn = self.connect()
        try:
            yield conn
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()

    def init_schema(self) -> None:
        with self.tx() as conn:
            user_version = conn.execute("PRAGMA user_version").fetchone()[0]
            if user_version >= SCHEMA_VERSION:
                # 已是当前版本，仅补齐 IF NOT EXISTS 元素（防御性）
                conn.executescript(SCHEMA_V1)
                return

            # 区分“全新库”与“v0 旧库”：旧库存在 partitions 表但没有 round_id 列
            legacy = conn.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name='partitions'"
            ).fetchone() is not None and not _table_has_column(conn, "partitions", "round_id")

            if legacy:
                self._migrate_v0(conn)
            else:
                conn.executescript(SCHEMA_V1)
            conn.execute(f"PRAGMA user_version = {SCHEMA_VERSION}")

    @staticmethod
    def _migrate_v0(conn: sqlite3.Connection) -> None:
        """把无 round_id 的 v0 卷整体迁入轮次 1，保留全部进度可续装。"""
        # 迁移过程中先建子表后建父行，延迟外键检查到事务提交（提交时均已就位）
        conn.execute("BEGIN")
        conn.execute("PRAGMA defer_foreign_keys = ON")
        for statement in MIGRATION_V0_TO_V1:
            conn.execute(statement)
        initialized = (
            conn.execute(
                "SELECT value FROM meta WHERE key='initialized'"
            ).fetchone()
        )
        if initialized is not None and initialized[0] == "1":
            ts = conn.execute(
                "SELECT MIN(created_at) FROM sessions"
            ).fetchone()[0] or _utc_now()
            conn.execute(
                "INSERT INTO rounds(round_id, status, created_at)"
                " VALUES(1, 'active', ?)",
                (ts,),
            )
            conn.execute(
                "INSERT INTO meta(key, value) VALUES('current_round_id', '1') "
                "ON CONFLICT(key) DO UPDATE SET value='1'"
            )
        else:
            # 未初始化过的旧卷：轮次 1 作为 sealed 占位行（满足外键），
            # 首次 init 会接管该轮并清空残留行，轮次编号仍从 1 开始
            conn.execute(
                "INSERT INTO rounds(round_id, status, created_at)"
                " VALUES(1, 'sealed', ?)",
                (_utc_now(),),
            )


def _utc_now() -> str:
    from datetime import datetime, timezone

    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def get_meta(conn: sqlite3.Connection, key: str, default: str | None = None) -> str | None:
    row = conn.execute("SELECT value FROM meta WHERE key=?", (key,)).fetchone()
    return row["value"] if row else default


def set_meta(conn: sqlite3.Connection, key: str, value: str | None) -> None:
    if value is None:
        conn.execute("DELETE FROM meta WHERE key=?", (key,))
    else:
        conn.execute(
            "INSERT INTO meta(key, value) VALUES(?, ?) "
            "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
            (key, value),
        )
