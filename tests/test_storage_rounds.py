"""轮次 schema 与 v0->v1 迁移的单元测试（仅标准库 + sqlite3）。"""

from __future__ import annotations

import sqlite3
import tempfile
import unittest
from pathlib import Path

from app.storage import SCHEMA_VERSION, Store, get_meta


V0_SCHEMA = """
CREATE TABLE meta (
    key   TEXT PRIMARY KEY,
    value TEXT NOT NULL
);
CREATE TABLE partitions (
    slot       TEXT PRIMARY KEY,
    data       BLOB NOT NULL,
    updated_at TEXT NOT NULL
);
CREATE TABLE sessions (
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
CREATE TABLE plan_pages (
    session_id  TEXT NOT NULL REFERENCES sessions(id),
    idx         INTEGER NOT NULL,
    method      TEXT NOT NULL,
    payload     BLOB,
    payload_len INTEGER NOT NULL DEFAULT 0,
    cost_bytes  INTEGER NOT NULL,
    cost_reads  INTEGER NOT NULL,
    raw_option_bytes INTEGER,
    xor_option_bytes INTEGER,
    status      TEXT NOT NULL,
    restored_sha12 TEXT,
    updated_at  TEXT,
    PRIMARY KEY (session_id, idx)
);
CREATE TABLE boot_events (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    at          TEXT NOT NULL,
    event_type  TEXT NOT NULL,
    selected_slot TEXT,
    boot_role   TEXT,
    reason      TEXT,
    summary_json TEXT NOT NULL
);
"""


def make_v0_db(path: str, *, initialized: bool = True) -> None:
    conn = sqlite3.connect(path)
    try:
        conn.executescript(V0_SCHEMA)
        conn.execute("INSERT INTO partitions(slot, data, updated_at) VALUES(?,?,?)",
                     ("A", b"\xaa" * 512, "t0"))
        conn.execute("INSERT INTO partitions(slot, data, updated_at) VALUES(?,?,?)",
                     ("B", b"\xbb" * 512, "t0"))
        conn.execute(
            "INSERT INTO sessions(id, target_slot, base_slot, page_size, page_count,"
            " target_sha256, target_blob, max_transfer_bytes, max_base_reads, status,"
            " total_transfer_bytes, total_base_reads, transferred_bytes, base_reads,"
            " created_at, updated_at)"
            " VALUES('inst_legacy','B','A',256,2,'sha','blob',999,9, 'installing',"
            " 300,1,123,1,'t0','t0')"
        )
        conn.execute(
            "INSERT INTO plan_pages(session_id, idx, method, payload_len, cost_bytes,"
            " cost_reads, status, updated_at) VALUES('inst_legacy',0,'raw',256,256,0,"
            " 'written','t0')"
        )
        conn.execute(
            "INSERT INTO plan_pages(session_id, idx, method, payload_len, cost_bytes,"
            " cost_reads, status, updated_at) VALUES('inst_legacy',1,'xor_zlib',44,44,"
            " 1, 'pending','t0')"
        )
        conn.execute(
            "INSERT INTO boot_events(at, event_type, selected_slot, boot_role, reason,"
            " summary_json) VALUES('t0','init','A','confirmed','legacy','{}')"
        )
        if initialized:
            conn.executemany(
                "INSERT INTO meta(key, value) VALUES(?,?)",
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


class LegacyMigrationTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.db_path = str(Path(self.tmp.name) / "legacy.db")
        make_v0_db(self.db_path)

    def tearDown(self):
        self.tmp.cleanup()

    def test_v0_volume_migrates_into_round_one_and_keeps_progress(self):
        store = Store(self.db_path)
        with store.tx() as conn:
            self.assertEqual(
                conn.execute("PRAGMA user_version").fetchone()[0], SCHEMA_VERSION
            )
            # 轮次 1 为 active，current_round_id 指向它
            rows = conn.execute(
                "SELECT round_id, status FROM rounds"
            ).fetchall()
            self.assertEqual([(r[0], r[1]) for r in rows], [(1, "active")])
            self.assertEqual(get_meta(conn, "current_round_id"), "1")

            # 分区整体迁入
            slots = conn.execute(
                "SELECT slot, data FROM partitions WHERE round_id=1 ORDER BY slot"
            ).fetchall()
            self.assertEqual([r[0] for r in slots], ["A", "B"])
            self.assertEqual(slots[0][1], b"\xaa" * 512)

            # 会话与逐页进度保留，可续装
            s = conn.execute(
                "SELECT round_id, status, transferred_bytes, base_reads"
                " FROM sessions WHERE id='inst_legacy'"
            ).fetchone()
            self.assertEqual((s[0], s[1], s[2], s[3]),
                             (1, "installing", 123, 1))
            pages = conn.execute(
                "SELECT idx, status FROM plan_pages WHERE session_id='inst_legacy'"
                " ORDER BY idx"
            ).fetchall()
            self.assertEqual([(p[0], p[1]) for p in pages],
                             [(0, "written"), (1, "pending")])

            # 启动日志保留并归入轮次 1
            ev = conn.execute(
                "SELECT round_id, event_type, reason FROM boot_events"
            ).fetchall()
            self.assertEqual([(e[0], e[1]) for e in ev], [(1, "init")])

            # 活动会话指针仍指向旧会话（续装入口不变）
            self.assertEqual(get_meta(conn, "active_session_id"), "inst_legacy")

    def test_uninitialized_v0_volume_starts_fresh_round_one(self):
        path = str(Path(self.tmp.name) / "empty_legacy.db")
        make_v0_db(path, initialized=False)
        Store(path)
        conn = sqlite3.connect(path)
        try:
            # 轮次 1 以 sealed 占位行存在（满足外键），首次 init 会接管它
            row = conn.execute(
                "SELECT round_id, status FROM rounds"
            ).fetchone()
            self.assertEqual((row[0], row[1]), (1, "sealed"))
            self.assertIsNone(
                conn.execute(
                    "SELECT value FROM meta WHERE key='current_round_id'"
                ).fetchone()
            )
            # 旧分区行仍在，首次 init 接管轮次 1 时会清空它们
            self.assertEqual(
                conn.execute("SELECT COUNT(*) FROM partitions").fetchone()[0], 2
            )
        finally:
            conn.close()

    def test_migration_is_idempotent(self):
        Store(self.db_path)
        Store(self.db_path)  # 再次打开不应报错或重复迁移
        store = Store(self.db_path)
        with store.tx() as conn:
            self.assertEqual(
                conn.execute("SELECT COUNT(*) FROM rounds").fetchone()[0], 1
            )


if __name__ == "__main__":
    unittest.main()
