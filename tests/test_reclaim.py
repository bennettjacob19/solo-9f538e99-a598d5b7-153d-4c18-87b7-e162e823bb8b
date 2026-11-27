"""分批回收引擎的单元测试：128 访问上限、暂停/继续、重启接续、空间复用。"""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from app import reclaim as gc
from app.storage import Store, get_meta, set_meta


class ReclaimEngineTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.store = Store(str(Path(self.tmp.name) / "reclaim.db"))

    def tearDown(self):
        self.tmp.cleanup()

    def _seed_round(self, conn, rid: int, *, sessions: int, pages: int,
                    events: int, status: str = "sealed") -> None:
        ts = "t"
        conn.execute(
            "INSERT INTO rounds(round_id, status, created_at) VALUES(?,?,?)",
            (rid, status, ts),
        )
        conn.execute(
            "INSERT INTO partitions(round_id, slot, data, updated_at)"
            " VALUES(?,?,?,?)", (rid, "A", b"a" * 256, ts)
        )
        conn.execute(
            "INSERT INTO partitions(round_id, slot, data, updated_at)"
            " VALUES(?,?,?,?)", (rid, "B", b"b" * 256, ts)
        )
        for k in range(sessions):
            sid = f"inst_r{rid}_{k}"
            conn.execute(
                "INSERT INTO sessions(id, round_id, target_slot, base_slot,"
                " page_size, page_count, target_sha256, target_blob,"
                " max_transfer_bytes, max_base_reads, status,"
                " total_transfer_bytes, total_base_reads, created_at, updated_at)"
                " VALUES(?,?, 'B','A',256,?,'sha',?,"
                " 999,9,'installing',0,0,?,?)",
                (sid, rid, pages, b"x" * (256 * pages), ts, ts),
            )
            for p in range(pages):
                conn.execute(
                    "INSERT INTO plan_pages(session_id, idx, method, payload_len,"
                    " cost_bytes, cost_reads, status, updated_at)"
                    " VALUES(?,?, 'raw',256,256,0,'pending',?)",
                    (sid, p, ts),
                )
        for e in range(events):
            conn.execute(
                "INSERT INTO boot_events(round_id, at, event_type, selected_slot,"
                " boot_role, reason, summary_json)"
                " VALUES(?,?,'boot','A','confirmed','r','{}')",
                (rid, f"t{e}"),
            )

    def test_batch_respects_128_access_limit_row_by_row(self):
        with self.store.tx() as conn:
            # 1 个会话 40 页 => 40 plan_pages + 1 session + 3 events = 44 行
            self._seed_round(conn, 1, sessions=1, pages=40, events=3)
            set_meta(conn, "initialized", "1")
            set_meta(conn, "current_round_id", "9")  # round 1 非当前轮

        with self.store.tx() as conn:
            batch = gc.run_batch(conn)
            # 128 访问 / 每条 2 次 = 最多 64 行；实际只有 44 行 -> 一批清空
            self.assertEqual(batch["accesses_this_batch"], 44 * 2)
            self.assertEqual(batch["rows_deleted_this_batch"], 44)
            self.assertLessEqual(batch["accesses_this_batch"],
                                 gc.BATCH_ACCESS_LIMIT)
            # 三类行清空后，分区与轮次一并回收
            self.assertEqual(batch["rounds_reclaimed_this_batch"], [1])
            self.assertEqual(
                batch["partitions_reclaimed_this_batch"][0]["slots"], ["A", "B"]
            )
            self.assertEqual(
                conn.execute(
                    "SELECT status FROM rounds WHERE round_id=1"
                ).fetchone()[0],
                "reclaimed",
            )
            self.assertEqual(
                conn.execute(
                    "SELECT COUNT(*) FROM partitions WHERE round_id=1"
                ).fetchone()[0],
                0,
            )

    def test_large_round_spans_multiple_batches_with_cursor_progress(self):
        with self.store.tx() as conn:
            # 2 会话 x 40 页 + 2 会话 + 6 事件 = 88 行 = 176 访问 > 128
            self._seed_round(conn, 1, sessions=2, pages=40, events=6)
            set_meta(conn, "initialized", "1")
            set_meta(conn, "current_round_id", "9")

        with self.store.tx() as conn:
            b1 = gc.run_batch(conn)
            self.assertEqual(b1["accesses_this_batch"], 128)
            self.assertEqual(b1["rows_deleted_this_batch"], 64)
            self.assertEqual(b1["rounds_reclaimed_this_batch"], [])
            remaining = gc.pending_counts(conn, 1)
            self.assertEqual(remaining["total_rows"], 88 - 64)

        # 模拟进程重启：重新打开库，游标/统计从 meta 接续
        store2 = Store(self.store.path)
        with store2.tx() as conn:
            stats = gc.gc_stats(conn)
            self.assertEqual(stats["batches"], 1)
            self.assertEqual(stats["accesses"], 128)
            self.assertEqual(stats["rows_deleted"], 64)
            b2 = gc.run_batch(conn)
            self.assertEqual(b2["accesses_this_batch"], (88 - 64) * 2)
            self.assertEqual(b2["rounds_reclaimed_this_batch"], [1])
            self.assertEqual(gc.full_status(conn)["pending_rows_total"], 0)

    def test_pause_blocks_auto_batch_but_force_runs_one(self):
        with self.store.tx() as conn:
            self._seed_round(conn, 1, sessions=1, pages=4, events=2)
            set_meta(conn, "initialized", "1")
            set_meta(conn, "current_round_id", "9")
            gc.set_paused(conn, True)

        with self.store.tx() as conn:
            paused_batch = gc.run_batch(conn)  # force=False
            self.assertTrue(paused_batch["paused"])
            self.assertFalse(paused_batch["ran"])
            self.assertEqual(gc.pending_counts(conn, 1)["total_rows"], 7)

        # 暂停态在“重新打开库”后仍然生效（状态持久化）
        store2 = Store(self.store.path)
        with store2.tx() as conn:
            self.assertTrue(gc.is_paused(conn))
            forced = gc.run_batch(conn, force=True)
            self.assertTrue(forced["ran"])
            self.assertEqual(forced["rows_deleted_this_batch"], 7)

        with store2.tx() as conn:
            gc.set_paused(conn, False)
        store3 = Store(self.store.path)
        with store3.tx() as conn:
            self.assertFalse(gc.is_paused(conn))

    def test_active_round_is_never_reclaimed(self):
        with self.store.tx() as conn:
            self._seed_round(conn, 1, sessions=1, pages=4, events=2,
                             status="active")
            set_meta(conn, "initialized", "1")
            set_meta(conn, "current_round_id", "1")

        with self.store.tx() as conn:
            batch = gc.run_batch(conn)
            self.assertFalse(batch["ran"])
            self.assertEqual(gc.pending_counts(conn, 1)["total_rows"], 7)
            self.assertEqual(
                conn.execute(
                    "SELECT status FROM rounds WHERE round_id=1"
                ).fetchone()[0],
                "active",
            )

    def test_multiple_sealed_rounds_reclaimed_in_order(self):
        with self.store.tx() as conn:
            self._seed_round(conn, 1, sessions=1, pages=2, events=1)  # 4 行
            self._seed_round(conn, 2, sessions=1, pages=2, events=1)  # 4 行
            set_meta(conn, "initialized", "1")
            set_meta(conn, "current_round_id", "9")

        with self.store.tx() as conn:
            batch = gc.run_batch(conn)
            # 8 行 x 2 = 16 访问，一轮内按 round_id 顺序全部回收
            self.assertEqual(batch["rounds_reclaimed_this_batch"], [1, 2])
            self.assertEqual(
                [r["round_id"] for r in gc.full_status(conn)["pending_rounds"]],
                [],
            )

    def test_freelist_grows_and_space_is_reused_by_new_writes(self):
        with self.store.tx() as conn:
            self._seed_round(conn, 1, sessions=2, pages=16, events=10)
            set_meta(conn, "initialized", "1")
            set_meta(conn, "current_round_id", "9")
            page_size = gc.page_size(conn)

        with self.store.tx() as conn:
            free_before = gc.freelist_count(conn)

        # 分批删完旧轮
        while True:
            with self.store.tx() as conn:
                batch = gc.run_batch(conn)
                if not batch["ran"] or gc.full_status(conn)["pending_rows_total"] == 0:
                    break

        with self.store.tx() as conn:
            free_after_delete = gc.freelist_count(conn)
            self.assertGreater(free_after_delete, free_before)

            # 新轮写入：SQLite 优先复用 freelist 页
            conn.execute(
                "INSERT INTO rounds(round_id, status, created_at)"
                " VALUES(2,'active','t')"
            )
            for slot in ("A", "B"):
                conn.execute(
                    "INSERT INTO partitions(round_id, slot, data, updated_at)"
                    " VALUES(2,?,?, 't')",
                    (slot, b"z" * (256 * 16)),
                )
            free_after_write = gc.freelist_count(conn)
            self.assertLessEqual(free_after_write, free_after_delete)
            # 状态接口暴露可复用空间
            status = gc.full_status(conn)
            self.assertEqual(status["space"]["sqlite_page_size"], page_size)
            self.assertEqual(
                status["space"]["freelist_bytes"],
                free_after_write * page_size,
            )

    def test_status_reports_real_accesses_and_pending(self):
        with self.store.tx() as conn:
            self._seed_round(conn, 1, sessions=1, pages=10, events=5)
            set_meta(conn, "initialized", "1")
            set_meta(conn, "current_round_id", "9")

        with self.store.tx() as conn:
            gc.run_batch(conn)
            status = gc.full_status(conn)
            self.assertFalse(status["paused"])
            self.assertEqual(status["batch_access_limit"], 128)
            self.assertEqual(status["cumulative"]["accesses"],
                             status["cumulative"]["rows_deleted"] * 2)
            self.assertEqual(status["cumulative"]["partitions_reclaimed"], 2)
            self.assertIsNotNone(status["last_batch_at"])
            self.assertEqual(status["pending_rounds"], [])


if __name__ == "__main__":
    unittest.main()
