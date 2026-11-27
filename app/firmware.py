"""固件分页、异或差分、zlib 压缩与“两项上限”组合规划。

纯函数模块，不依赖 FastAPI / SQLite，便于单独测试。

口径约定：
- 页大小固定 256 字节，镜像长度必须是 256 的整数倍，最多 16 页（4096 字节）。
- 每页三种处置：
  1. ``same``     —— 与备用区同页逐字节相同，直接沿用，0 传输字节 / 0 基页读取；
  2. ``raw``      —— 传目标原页，256 传输字节 / 0 基页读取；
  3. ``xor_zlib`` —— 传 zlib(target_page XOR confirmed_base_page)，
                     传输字节 = 压缩正文长度，设备还原时产生 1 次基页读取。
- 受理条件：存在一种逐页组合，使“累计传输正文字节 <= max_transfer_bytes”
  且“累计基页读取数 <= max_base_reads”。
"""

from __future__ import annotations

import hashlib
import zlib
from dataclasses import dataclass, field
from typing import Optional

PAGE_SIZE = 256
MAX_PAGES = 16
MAX_IMAGE_BYTES = PAGE_SIZE * MAX_PAGES


class FirmwareError(ValueError):
    """镜像 / 分页 / 编码不合法。"""


def validate_image(data: bytes | bytearray, name: str = "image") -> bytes:
    """校验镜像长度，返回 bytes。"""
    if not isinstance(data, (bytes, bytearray)):
        raise FirmwareError(f"{name} 必须是字节串")
    data = bytes(data)
    if len(data) == 0:
        raise FirmwareError(f"{name} 不能为空")
    if len(data) % PAGE_SIZE != 0:
        raise FirmwareError(
            f"{name} 长度 {len(data)} 不是 {PAGE_SIZE} 字节页大小的整数倍"
        )
    pages = len(data) // PAGE_SIZE
    if pages > MAX_PAGES:
        raise FirmwareError(
            f"{name} 共 {pages} 页，超过最多 {MAX_PAGES} 页（{MAX_IMAGE_BYTES} 字节）"
        )
    return data


def decode_blob(text: str) -> bytes:
    """解析请求里的二进制串：默认 hex，也支持 ``base64:`` 前缀和 ``0x`` 前缀。"""
    if not isinstance(text, str):
        raise FirmwareError("二进制内容必须是字符串")
    s = text.strip()
    if s.startswith("base64:"):
        import base64

        try:
            return base64.b64decode(s[len("base64:") :], validate=True)
        except Exception as exc:  # noqa: BLE001
            raise FirmwareError(f"base64 解析失败: {exc}") from exc
    if s.startswith("0x") or s.startswith("0X"):
        s = s[2:]
    s = "".join(s.split())
    try:
        return bytes.fromhex(s)
    except ValueError as exc:
        raise FirmwareError(f"hex 解析失败: {exc}") from exc


def page_of(image: bytes, index: int) -> bytes:
    start = index * PAGE_SIZE
    return image[start : start + PAGE_SIZE]


def xor_bytes(a: bytes, b: bytes) -> bytes:
    if len(a) != len(b):
        raise FirmwareError("异或两页长度不一致")
    return bytes(x ^ y for x, y in zip(a, b))


def make_xor_payload(target_page: bytes, base_page: bytes, level: int = 9) -> bytes:
    return zlib.compress(xor_bytes(target_page, base_page), level)


def restore_xor_payload(payload: bytes, base_page: bytes) -> bytes:
    """设备侧：zlib 解压后与基页异或，还原目标页。"""
    raw_xor = zlib.decompress(payload)
    if len(raw_xor) != PAGE_SIZE:
        raise FirmwareError(
            f"异或正文解压后为 {len(raw_xor)} 字节，应为 {PAGE_SIZE}"
        )
    restored = xor_bytes(raw_xor, base_page)
    if len(restored) != PAGE_SIZE:
        raise FirmwareError("还原页长度错误")
    return restored


def sha256_hex(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def image_summary(data: bytes, *, with_pages: bool = True) -> dict:
    """真正读取整个分区后计算的摘要。"""
    data = bytes(data)
    summary = {
        "sha256": sha256_hex(data),
        "size_bytes": len(data),
        "page_size": PAGE_SIZE,
        "page_count": len(data) // PAGE_SIZE if len(data) % PAGE_SIZE == 0 else None,
    }
    if with_pages and len(data) % PAGE_SIZE == 0:
        summary["pages"] = [
            {
                "index": i,
                "sha256_12": hashlib.sha256(page_of(data, i)).hexdigest()[:12],
            }
            for i in range(len(data) // PAGE_SIZE)
        ]
    return summary


@dataclass
class PageOption:
    index: int
    same_as_standby: bool
    # 选中的方案（find_combination 后回填）
    method: Optional[str] = None
    payload: Optional[bytes] = None
    cost_bytes: int = 0
    cost_reads: int = 0
    # 两种可传方案的代价（same 页为 None）
    raw_bytes: Optional[int] = None
    xor_bytes: Optional[int] = None
    xor_reads: int = 1
    raw_payload: Optional[bytes] = field(default=None, repr=False)
    xor_payload: Optional[bytes] = field(default=None, repr=False)

    def as_plan_dict(self, include_body: bool = False) -> dict:
        import base64

        d = {
            "index": self.index,
            "method": self.method,
            "status": (
                "reused"
                if self.method == "same"
                else ("written" if False else "pending")
            ),
            "transfer_bytes": self.cost_bytes,
            "base_reads": self.cost_reads,
            "raw_option_bytes": self.raw_bytes,
            "xor_option_bytes": self.xor_bytes,
        }
        if include_body and self.payload is not None:
            d["payload_base64"] = base64.b64encode(self.payload).decode()
        return d


def compute_page_options(
    target: bytes, standby: bytes, confirmed_base: bytes
) -> list[PageOption]:
    """逐页计算 same / raw / xor_zlib 三种关系与代价。"""
    n = len(target) // PAGE_SIZE
    if not (len(standby) == len(target) == len(confirmed_base)):
        raise FirmwareError("A/B/目标镜像必须等长")
    options: list[PageOption] = []
    for i in range(n):
        t = page_of(target, i)
        s = page_of(standby, i)
        b = page_of(confirmed_base, i)
        if t == s:
            options.append(
                PageOption(index=i, same_as_standby=True, method="same",
                           cost_bytes=0, cost_reads=0)
            )
            continue
        raw_payload = t
        xor_payload = make_xor_payload(t, b)
        options.append(
            PageOption(
                index=i,
                same_as_standby=False,
                raw_bytes=len(raw_payload),
                xor_bytes=len(xor_payload),
                raw_payload=raw_payload,
                xor_payload=xor_payload,
            )
        )
    return options


@dataclass
class Combination:
    feasible: bool
    choices: dict[int, str]          # page index -> raw | xor_zlib
    total_bytes: int
    total_reads: int
    feasible_count: int = 0
    diagnostics: dict = field(default_factory=dict)


def _diagnostics(options: list[PageOption]) -> dict:
    variable = [o for o in options if not o.same_as_standby]
    all_raw = sum(o.raw_bytes or PAGE_SIZE for o in variable)
    all_xor = sum(o.xor_bytes or 0 for o in variable)
    cheapest_bytes = 0
    cheapest_reads = 0
    best_saving = 0
    for o in variable:
        rl, xl = o.raw_bytes or PAGE_SIZE, o.xor_bytes or PAGE_SIZE
        if xl < rl:
            cheapest_bytes += xl
            cheapest_reads += 1
            best_saving = max(best_saving, rl - xl)
        else:
            cheapest_bytes += rl
    same_pages = sum(1 for o in options if o.same_as_standby)
    return {
        "page_count": len(options),
        "same_pages": same_pages,
        "choice_pages": len(variable),
        "all_raw_bytes": all_raw,
        "all_xor_zlib_bytes": all_xor,
        "all_xor_zlib_reads": len(variable),
        "unconstrained_min_bytes": cheapest_bytes,
        "reads_for_unconstrained_min": cheapest_reads,
        "max_single_page_saving_bytes": best_saving,
    }


def find_combination(
    options: list[PageOption],
    max_transfer_bytes: int,
    max_base_reads: int,
) -> Combination:
    """枚举所有 raw/xor 组合（<=2^16），选满足两项上限且传输字节最少的组合。

    字节相同则取基页读取更少者，再相同按确定性顺序取。
    """
    if max_transfer_bytes < 0 or max_base_reads < 0:
        raise FirmwareError("上限不能为负")

    variable = [o for o in options if not o.same_as_standby]
    k = len(variable)
    diagnostics = _diagnostics(options)

    best_key: Optional[tuple] = None
    best_mask = 0
    best_bytes = 0
    best_reads = 0
    feasible_count = 0

    for mask in range(1 << k):
        total_bytes = 0
        total_reads = 0
        for j, o in enumerate(variable):
            if (mask >> j) & 1:  # xor_zlib
                total_bytes += o.xor_bytes or 0
                total_reads += 1
            else:                # raw
                total_bytes += o.raw_bytes or PAGE_SIZE
        if total_bytes <= max_transfer_bytes and total_reads <= max_base_reads:
            feasible_count += 1
            # 主目标：传输字节最少（慢链路）；次序：基页读取最少；mask 保证确定性
            key = (total_bytes, total_reads, mask)
            if best_key is None or key < best_key:
                best_key = key
                best_mask = mask
                best_bytes = total_bytes
                best_reads = total_reads

    if best_key is None:
        return Combination(
            feasible=False,
            choices={},
            total_bytes=0,
            total_reads=0,
            feasible_count=0,
            diagnostics=diagnostics,
        )

    choices: dict[int, str] = {}
    for j, o in enumerate(variable):
        choices[o.index] = "xor_zlib" if (best_mask >> j) & 1 else "raw"
    # same 页
    for o in options:
        if o.same_as_standby:
            choices[o.index] = "same"

    return Combination(
        feasible=True,
        choices=choices,
        total_bytes=best_bytes,
        total_reads=best_reads,
        feasible_count=feasible_count,
        diagnostics=diagnostics,
    )


def apply_choice(options: list[PageOption], combo: Combination) -> None:
    """把选中的 method/payload/cost 回填到 PageOption。"""
    for o in options:
        method = combo.choices[o.index]
        o.method = method
        if method == "same":
            o.payload = None
            o.cost_bytes = 0
            o.cost_reads = 0
        elif method == "raw":
            o.payload = o.raw_payload
            o.cost_bytes = o.raw_bytes or PAGE_SIZE
            o.cost_reads = 0
        elif method == "xor_zlib":
            o.payload = o.xor_payload
            o.cost_bytes = o.xor_bytes or 0
            o.cost_reads = 1
        else:  # pragma: no cover
            raise FirmwareError(f"未知方案 {method}")


def demo_image(tag: bytes, pages: int = 8, seed: int = 7) -> bytes:
    """生成确定性的演练镜像（各页带 tag 头与可压缩的周期图案）。"""
    if not (1 <= pages <= MAX_PAGES):
        raise FirmwareError(f"页数必须在 1..{MAX_PAGES}")
    out = bytearray()
    for i in range(pages):
        page = bytearray(PAGE_SIZE)
        header = f"GW-{tag.decode('ascii', 'replace')}-p{i:02d}".encode()
        page[: len(header)] = header
        for j in range(len(header), PAGE_SIZE):
            page[j] = (j * 31 + i * 17 + seed * 13) & 0xFF
        out.extend(page)
    return bytes(out)
