"""初始化轮次接管的边界单测（直接调用路由函数，不依赖 HTTP 客户端）。"""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from app import main
from app import reclaim as gc
from app.schemas import InitRequest
from app.storage import Store, get_meta

try:  # discover -s tests 时测试目录在 sys.path 上
    from test_storage_rounds import make_v0_db
except ImportError:  # 以包方式导入
    from tests.test_storage_rounds import make_v0_db


class InitRoundTakeoverTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        # 把模块级 store 指向临时库（路由函数通过它访问数据）
        self._orig_store = main.store
        main.store = Store(str(Path(self.tmp.name) / "init.db"))

    def tearDown(self):
        main.store = self._orig_store
        self.tmp.cleanup()

    def test_fresh_db_init_starts_round_one_then_round_two(self):
        r1 = main.initialize(InitRequest(pages=4, seed=1))
        self.assertEqual(r1["round_id"], 1)
        self.assertEqual(r1["boot_state"]["confirmed_slot"], "A")
        r2 = main.initialize(InitRequest(pages=4, seed=2))
        self.assertEqual(r2["round_id"], 2)
        self.assertEqual(r2["previous_round_id"], 1)
        with main.store.tx() as conn:
            self.assertEqual(get_meta(conn, "current_round_id"), "2")
            sealed = conn.execute(
                "SELECT status FROM rounds WHERE round_id=1").fetchone()[0]
            self.assertEqual(sealed, "sealed")
            # 旧轮分区仍在（未被初始化清理），新轮分区独立
            self.assertEqual(
                conn.execute(
                    "SELECT COUNT(*) FROM partitions WHERE round_id=1").fetchone()[0],
                2,
            )
            self.assertEqual(
                conn.execute(
                    "SELECT COUNT(*) FROM partitions WHERE round_id=2").fetchone()[0],
                2,
            )

    def test_init_after_placeholder_was_reclaimed_still_round_one(self):
        # 构造未初始化的 v0 卷并触发迁移（轮次 1 为 sealed 占位）
        path = str(Path(self.tmp.name) / "legacy_empty.db")
        make_v0_db(path, initialized=False)
        main.store = Store(path)
        with main.store.tx() as conn:
            self.assertEqual(
                conn.execute(
                    "SELECT status FROM rounds WHERE round_id=1").fetchone()[0],
                "sealed",
            )
            # 未初始化时回收器被守卫挡住，不会动占位轮
            batch = gc.run_batch(conn, force=True)
            self.assertFalse(batch["ran"])
            # 模拟历史异常留下的 reclaimed 占位轮：首次 init 仍须稳健接管
            conn.execute("DELETE FROM partitions WHERE round_id=1")
            conn.execute(
                "UPDATE rounds SET status='reclaimed', reclaimed_at='t'"
                " WHERE round_id=1"
            )

        # 此时首次初始化必须成功接管轮次 1，而不是主键冲突
        resp = main.initialize(InitRequest(pages=4, seed=3))
        self.assertEqual(resp["round_id"], 1)
        self.assertEqual(resp["boot_state"]["round_id"], 1)
        with main.store.tx() as conn:
            self.assertEqual(get_meta(conn, "current_round_id"), "1")
            self.assertEqual(
                conn.execute(
                    "SELECT status FROM rounds WHERE round_id=1").fetchone()[0],
                "active",
            )
            self.assertEqual(
                conn.execute(
                    "SELECT COUNT(*) FROM partitions WHERE round_id=1").fetchone()[0],
                2,
            )


if __name__ == "__main__":
    unittest.main()
