"""SQLite 持久化：A/B 分区、安装会话、逐页进度、启动事件。"""

from __future__ import annotations

import os
import sqlite3
from contextlib import contextmanager
from pathlib import Path
from typing import Iterator

SCHEMA = """
CREATE TABLE IF NOT EXISTS meta (
    key   TEXT PRIMARY KEY,
    value TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS partitions (
    slot       TEXT PRIMARY KEY,
    data       BLOB NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS sessions (
    id                  TEXT PRIMARY KEY,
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
    at          TEXT NOT NULL,
    event_type  TEXT NOT NULL,              -- boot | confirm | init
    selected_slot TEXT,
    boot_role   TEXT,                       -- confirmed | trial | rollback
    reason      TEXT,
    summary_json TEXT NOT NULL
);
"""

DEFAULT_DB_PATH = "data/gateway.db"


def resolve_db_path() -> str:
    return (
        os.environ.get("GATEWAY_DB_PATH")
        or os.environ.get("DB_PATH")
        or DEFAULT_DB_PATH
    )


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
            conn.executescript(SCHEMA)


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
