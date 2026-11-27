"""核心规划/还原算法的标准库单元测试：python -m unittest discover -s tests -v"""

import unittest

from app import firmware as fw


def page(idx: int, seed: int = 0) -> bytes:
    p = bytearray(f"p{idx}-s{seed}".encode().ljust(fw.PAGE_SIZE, b"."))
    for j in range(12, fw.PAGE_SIZE):
        p[j] = (j * 13 + idx * 7 + seed) & 0xFF
    return bytes(p)


class ImageValidationTests(unittest.TestCase):
    def test_page_limits(self):
        fw.validate_image(b"\x00" * 256)
        fw.validate_image(b"\x00" * 4096)
        with self.assertRaises(fw.FirmwareError):
            fw.validate_image(b"\x00" * 128)          # 不足一页
        with self.assertRaises(fw.FirmwareError):
            fw.validate_image(b"\x00" * 300)          # 非整页
        with self.assertRaises(fw.FirmwareError):
            fw.validate_image(b"\x00" * 256 * 17)      # 超过 16 页

    def test_decode_hex_and_base64(self):
        self.assertEqual(fw.decode_blob("0x00ff"), b"\x00\xff")
        self.assertEqual(fw.decode_blob("00 ff\n"), b"\x00\xff")
        self.assertEqual(fw.decode_blob("base64:AA=="), b"\x00")


class PlanCombinationTests(unittest.TestCase):
    def setUp(self):
        self.n = 4
        self.base = b"".join(page(i, 1) for i in range(self.n))
        self.standby = b"".join(page(i, 9) for i in range(self.n))

    def test_all_same_is_free(self):
        # 备用区已经等于目标：全部 same，0/0 组合即使上限为 0 也受理
        opts = fw.compute_page_options(self.standby, self.standby, self.base)
        combo = fw.find_combination(opts, 0, 0)
        self.assertTrue(combo.feasible)
        self.assertEqual(combo.total_bytes, 0)
        self.assertEqual(combo.total_reads, 0)
        self.assertTrue(all(m == "same" for m in combo.choices.values()))

    def test_read_zero_forces_raw(self):
        target = bytearray(self.base)
        target[40] ^= 1
        target = bytes(target)
        opts = fw.compute_page_options(target, self.standby, self.base)
        # reads=0 时只能 raw；给不起 n*256 就无解
        combo = fw.find_combination(opts, 10, 0)
        self.assertFalse(combo.feasible)
        raw_combo = fw.find_combination(opts, 10_000, 0)
        self.assertTrue(raw_combo.feasible)
        self.assertEqual(raw_combo.total_reads, 0)
        self.assertTrue(all(c in ("raw", "same") for c in raw_combo.choices.values()))

    def test_xor_roundtrip_and_cost(self):
        t = page(3, 5)
        b = page(3, 1)
        payload = fw.make_xor_payload(t, b)
        restored = fw.restore_xor_payload(payload, b)
        self.assertEqual(restored, t)
        # 与基页相同的目标页，XOR 为全 0，压缩后必然远小于原页
        zero_payload = fw.make_xor_payload(b, b)
        self.assertLess(len(zero_payload), 64)

    def test_selected_combo_meets_limits_and_is_optimal(self):
        target = bytearray(self.base)
        target[0] ^= 0xFF
        target[256 + 10] ^= 0x10
        target[512 + 11] ^= 0x20
        target = bytes(target)
        opts = fw.compute_page_options(target, self.standby, self.base)

        max_bytes, max_reads = 900, 2
        combo = fw.find_combination(opts, max_bytes, max_reads)
        self.assertTrue(combo.feasible)
        self.assertLessEqual(combo.total_bytes, max_bytes)
        self.assertLessEqual(combo.total_reads, max_reads)

        # 独立穷举校验它确实是“字节最少、并列读取最少”的最优解
        variables = [o for o in opts if not o.same_as_standby]
        best = None
        for mask in range(1 << len(variables)):
            tb = tr = 0
            for j, o in enumerate(variables):
                if (mask >> j) & 1:
                    tb += o.xor_bytes
                    tr += 1
                else:
                    tb += o.raw_bytes
            if tb <= max_bytes and tr <= max_reads:
                key = (tb, tr, mask)
                best = key if best is None or key < best else best
        self.assertIsNotNone(best)
        self.assertEqual((combo.total_bytes, combo.total_reads, 0),
                         (best[0], best[1], 0))

    def test_sixteen_choice_pages_enumerates_fast(self):
        n = 16
        base = bytes((i * 17 + j) & 0xFF for i in range(n) for j in range(256))
        standby = bytes((i * 29 + j * 3) & 0xFF for i in range(n) for j in range(256))
        target = bytearray(base)
        for i in range(n):
            target[i * 256 + 7] ^= (i + 1) & 0xFF
        opts = fw.compute_page_options(bytes(target), standby, base)
        combo = fw.find_combination(opts, 4096, 16)
        self.assertTrue(combo.feasible)
        self.assertLessEqual(combo.total_bytes, 4096)
        self.assertLessEqual(combo.total_reads, 16)


if __name__ == "__main__":
    unittest.main()
