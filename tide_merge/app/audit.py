"""旧复核软件回单算法核对核心。

输入:
* 对照档:本服务合档产出的 Parquet,含 station/utc_second/old_level/new_level,
  两列同为 int16 或 int32,两个最负值为保留码(未报、报缺);
* 回单 CSV:旧复核软件算出的差值,表头 station,utc_second,diff,按测点、
  UTC 秒升序,每秒每点至多一行,差值 = 新水位 - 旧水位(mm),软件没算的秒位
  不列。

四种口径(2 x 2):
* 行口径:「跳过任一侧未报或报缺」 vs 「把保留码当实测」;
* 减法口径:「精确相减」 vs 「按原列位宽有符号回绕」(int16 按 16 位、
  int32 按 32 位回绕)。

输出:能完整重现回单的全部口径,以及每个被排除口径的第一处多算/漏算/错算
(含两侧原值)。全程分块读:哈希按 1 MiB 块、Parquet 按批、CSV 按行流式读取,
解析失败抛 AuditError,由网页层转为通用提示、不出诊断。
"""

from __future__ import annotations

import csv
import hashlib
import os
from dataclasses import dataclass
from typing import Iterator, Optional

import pyarrow as pa
import pyarrow.parquet as pq

CHUNK_SIZE = 1 << 20       # 哈希/拷贝分块 1 MiB
PARQUET_BATCH = 50_000     # Parquet 每批行数

RECEIPT_COLUMNS = ("station", "utc_second", "diff")
REFERENCE_COLUMNS = ("station", "utc_second", "old_level", "new_level")

# 口径标识
SKIP_EXACT = "skip_exact"
SKIP_WRAP = "skip_wrap"
KEEP_EXACT = "keep_exact"
KEEP_WRAP = "keep_wrap"

POLICIES = (
    (SKIP_EXACT, "跳过缺失 + 精确相减",
     "任一侧未报或报缺的秒位不列;两侧均为实测时按整数精确相减"),
    (SKIP_WRAP, "跳过缺失 + 有符号回绕",
     "任一侧未报或报缺的秒位不列;两侧均为实测时相减后按原列位宽有符号回绕"),
    (KEEP_EXACT, "保留码当实测 + 精确相减",
     "未报/报缺分别以两个保留码数值参与相减,结果按整数精确表达"),
    (KEEP_WRAP, "保留码当实测 + 有符号回绕",
     "未报/报缺分别以两个保留码数值参与相减,结果按原列位宽有符号回绕"),
)
POLICY_NAME = {pid: name for pid, name, _ in POLICIES}
POLICY_DESC = {pid: desc for pid, _, desc in POLICIES}


class AuditError(Exception):
    """读档或解析失败(网页层只给通用提示,不出诊断)。"""


class DigestMismatchError(AuditError):
    """填写的 SHA-256 与现档不一致(需明确提示按现档重跑回单)。"""

    def __init__(self, provided: str, actual: str):
        super().__init__(
            f"摘要不符:所填 {provided} 与现档内容 SHA-256({actual})不一致,"
            "请按现档重跑回单后再核对。"
        )
        self.provided = provided
        self.actual = actual


# ---------------------------------------------------------------------------
# 摘要与换档检测
# ---------------------------------------------------------------------------

def sha256_file(path: str) -> str:
    """分块计算文件内容 SHA-256,不整档入内存。"""
    h = hashlib.sha256()
    try:
        with open(path, "rb") as f:
            while True:
                block = f.read(CHUNK_SIZE)
                if not block:
                    break
                h.update(block)
    except OSError as e:
        raise AuditError(f"读取失败: {e}")
    return h.hexdigest()


def stat_snapshot(path: str) -> tuple:
    """取文件指纹,用于核对前后判断是否换档。"""
    try:
        st = os.stat(path)
    except OSError as e:
        raise AuditError(f"读取失败: {e}")
    return (st.st_dev, st.st_ino, st.st_size, st.st_mtime_ns)


def is_swapped(before: tuple, after: tuple) -> bool:
    return before != after


def verify_digest(path: str, provided: Optional[str]) -> str:
    """核对填写摘要;返回现档实际摘要。空白表示不做摘要校验。"""
    actual = sha256_file(path)
    if provided and provided.strip().lower() != actual:
        raise DigestMismatchError(provided.strip(), actual)
    return actual


# ---------------------------------------------------------------------------
# 回单 CSV 流式解析
# ---------------------------------------------------------------------------

def iter_receipt_rows(
    path: str,
) -> Iterator[tuple[str, int, int]]:
    """逐行流式解析回单,严格校验表头、字段、升序与唯一性。

    每次调用独立打开一个文件句柄;核对四口径时各持一份迭代器,
    互不影响,且都不把整份回单载入内存。
    """
    try:
        f = open(path, "r", encoding="utf-8-sig", newline="")
    except OSError as e:
        raise AuditError(f"回单读取失败: {e}")
    try:
        reader = csv.reader(f)
        try:
            header = next(reader)
        except StopIteration:
            raise AuditError("回单为空")
        if [c.strip() for c in header] != list(RECEIPT_COLUMNS):
            raise AuditError("回单表头不合法")
        prev_key: Optional[tuple[str, int]] = None
        for line_no, parts in enumerate(reader, start=2):
            if len(parts) != 3 or any(c == "" for c in parts):
                raise AuditError(f"第 {line_no} 行字段不合法")
            station = parts[0].strip()
            if not station:
                raise AuditError(f"第 {line_no} 行测点为空")
            try:
                second = int(parts[1])
                diff = int(parts[2])
            except ValueError:
                raise AuditError(f"第 {line_no} 行整数解析失败")
            key = (station, second)
            if prev_key is not None and key <= prev_key:
                raise AuditError("回单未按 (station, utc_second) 升序或存在重复")
            prev_key = key
            yield station, second, diff
    except UnicodeDecodeError as e:
        raise AuditError(f"回单编码不合法: {e}")
    except csv.Error as e:
        raise AuditError(f"回单 CSV 解析失败: {e}")
    finally:
        f.close()


def parse_receipt(path: str) -> list[tuple[str, int, int]]:
    """一次性解析回单(供小数据/校验场景);核对主流程用流式迭代器。"""
    return list(iter_receipt_rows(path))


# ---------------------------------------------------------------------------
# 对照档 Parquet 流式读取
# ---------------------------------------------------------------------------

def _level_bits(level_type: pa.DataType) -> int:
    if pa.types.is_signed_integer(level_type):
        bits = level_type.bit_width
        if bits in (16, 32):
            return bits
    raise AuditError("水位列必须是 int16 或 int32 有符号整数")


def iter_reference_rows(
    path: str,
) -> Iterator[tuple[tuple[str, int], int, int, int]]:
    """分批读对照档,产出 ((station, second), old_level, new_level, 位宽)。

    同时校验:四列齐全且类型正确、两水位列同型、按 (station, second) 严格升序。
    """
    try:
        pf = pq.ParquetFile(path)
    except (pa.ArrowException, OSError) as e:
        raise AuditError(f"对照档无法打开: {e}")

    schema = pf.schema_arrow
    missing = [c for c in REFERENCE_COLUMNS if c not in schema.names]
    if missing:
        raise AuditError(f"对照档缺少列: {','.join(missing)}")
    station_type = schema.field("station").type
    if not (pa.types.is_string(station_type) or pa.types.is_large_string(station_type)):
        raise AuditError("station 列必须是字符串")
    if not pa.types.is_integer(schema.field("utc_second").type):
        raise AuditError("utc_second 列必须是整数")
    old_type = schema.field("old_level").type
    new_type = schema.field("new_level").type
    if old_type != new_type:
        raise AuditError("old_level 与 new_level 类型必须一致")
    bits = _level_bits(old_type)

    prev_key: Optional[tuple[str, int]] = None
    try:
        for batch in pf.iter_batches(batch_size=PARQUET_BATCH):
            stations = batch.column("station").to_pylist()
            seconds = batch.column("utc_second").to_pylist()
            old_vals = batch.column("old_level").to_pylist()
            new_vals = batch.column("new_level").to_pylist()
            for station, second, old_v, new_v in zip(
                stations, seconds, old_vals, new_vals
            ):
                if station is None or second is None or old_v is None or new_v is None:
                    raise AuditError("对照档存在空字段")
                key = (station, int(second))
                if prev_key is not None and key <= prev_key:
                    raise AuditError(
                        "对照档未按 (station, utc_second) 升序或存在重复行"
                    )
                prev_key = key
                yield key, int(old_v), int(new_v), bits
    except (pa.ArrowException, OSError) as e:
        raise AuditError(f"对照档读取失败: {e}")


# ---------------------------------------------------------------------------
# 四口径核算
# ---------------------------------------------------------------------------

def signed_wrap(value: int, bits: int) -> int:
    """按 bits 位宽做有符号回绕(16 位:模 65536;32 位:模 2^32)。"""
    modulus = 1 << bits
    half = 1 << (bits - 1)
    y = value % modulus
    if y >= half:
        y -= modulus
    return y


def _state(value: int, sentinel_min: int) -> tuple[str, int]:
    """返回 (状态, 参与运算的数值)。状态: V 实测 / M 报缺 / U 未报。"""
    if value == sentinel_min:
        return "U", value
    if value == sentinel_min + 1:
        return "M", value
    return "V", value


def raw_label(kind: str, value: int) -> str:
    if kind == "V":
        return f"实测 {value} mm"
    if kind == "M":
        return f"报缺(保留码 {value})"
    return f"未报(保留码 {value})"


class _Peeker:
    """对有序迭代器只缓存当前一行(单行预读,内存 O(1))。"""

    def __init__(self, it: Iterator[tuple[str, int, int]]):
        self._it = it
        self.current: Optional[tuple[str, int, int]] = None
        self.consumed = 0
        self.advance()

    def advance(self) -> None:
        try:
            self.current = next(self._it)
            self.consumed += 1
        except StopIteration:
            self.current = None

    def close(self) -> None:
        """关闭底层生成器与文件句柄(异常路径下也确保释放)。"""
        close = getattr(self._it, "close", None)
        if callable(close):
            close()


@dataclass
class _Comparator:
    """单口径与回单的流式有序归并比较器,只记第一处差异。

    每个比较器持有一个独立的回单预读器,内存占用为单行 O(1);
    被回单超前消耗的键必不在对照档中,直接标注「对照档无此测点秒位」,
    无需缓存任何两侧原值。
    """

    policy_id: str
    skip_missing: bool
    wrap: bool
    peeker: _Peeker
    matched: bool = True
    first_issue: Optional[dict] = None
    expected_rows: int = 0

    def fail(self, issue: dict) -> None:
        if self.first_issue is None:
            self.first_issue = issue
            self.matched = False

    @staticmethod
    def _extra(station: str, second: int, actual_diff: int) -> dict:
        return {
            "kind": "多算", "station": station, "utc_second": second,
            "old_raw": "对照档无此测点秒位",
            "new_raw": "对照档无此测点秒位",
            "expected": "该口径不列此秒位", "actual": actual_diff,
        }

    def offer(self, key: tuple[str, int], old_kind: str, old_val: int,
              new_kind: str, new_val: int, bits: int) -> None:
        skipped = self.skip_missing and (old_kind != "V" or new_kind != "V")
        if not skipped:
            self.expected_rows += 1
            if self.wrap:
                diff = signed_wrap(new_val - old_val, bits)
            else:
                diff = new_val - old_val

        cur = self.peeker.current
        # 回单超前(指针键 < 当前对照键,含已切到下一测点):对照档不会再有该键 -> 多算
        while cur is not None and (cur[0], cur[1]) < key:
            self.fail(self._extra(cur[0], cur[1], cur[2]))
            self.peeker.advance()
            cur = self.peeker.current

        if cur is None:
            if not skipped:
                self.fail({
                    "kind": "漏算", "station": key[0], "utc_second": key[1],
                    "old_raw": raw_label(old_kind, old_val),
                    "new_raw": raw_label(new_kind, new_val),
                    "expected": diff, "actual": "回单未列",
                })
            return

        rcp_key = (cur[0], cur[1])
        if rcp_key > key:
            if not skipped:
                self.fail({
                    "kind": "漏算", "station": key[0], "utc_second": key[1],
                    "old_raw": raw_label(old_kind, old_val),
                    "new_raw": raw_label(new_kind, new_val),
                    "expected": diff, "actual": "回单未列",
                })
        else:  # rcp_key == key:回单与对照档在同一秒位相遇
            if skipped:
                self.fail({
                    "kind": "多算", "station": key[0], "utc_second": key[1],
                    "old_raw": raw_label(old_kind, old_val),
                    "new_raw": raw_label(new_kind, new_val),
                    "expected": "该口径不列此秒位", "actual": cur[2],
                })
            elif cur[2] != diff:
                self.fail({
                    "kind": "错算", "station": key[0], "utc_second": key[1],
                    "old_raw": raw_label(old_kind, old_val),
                    "new_raw": raw_label(new_kind, new_val),
                    "expected": diff, "actual": cur[2],
                })
            self.peeker.advance()

    def finish(self) -> None:
        # 对照档已读完,回单剩余行均为多算
        cur = self.peeker.current
        while cur is not None:
            self.fail(self._extra(cur[0], cur[1], cur[2]))
            self.peeker.advance()
            cur = self.peeker.current


def run_audit(reference_path: str, receipt_path: str) -> dict:
    """流式读同一份对照档与同一份回单,跑四种口径并给出核对结论。

    对照档只读一份(四口径共享);回单各口径独立开一个流式句柄。
    全程内存 O(1)(不含 PyArrow 批次缓冲),不整档载入。
    """
    comparators = [
        _Comparator(SKIP_EXACT, True, False,
                    _Peeker(iter_receipt_rows(receipt_path))),
        _Comparator(SKIP_WRAP, True, True,
                    _Peeker(iter_receipt_rows(receipt_path))),
        _Comparator(KEEP_EXACT, False, False,
                    _Peeker(iter_receipt_rows(receipt_path))),
        _Comparator(KEEP_WRAP, False, True,
                    _Peeker(iter_receipt_rows(receipt_path))),
    ]
    for key, old_v, new_v, bits in iter_reference_rows(reference_path):
        sentinel_min = -(1 << (bits - 1))
        old_kind, old_val = _state(old_v, sentinel_min)
        new_kind, new_val = _state(new_v, sentinel_min)
        try:
            for cmp_ in comparators:
                cmp_.offer(key, old_kind, old_val, new_kind, new_val, bits)
        except BaseException:
            for cmp_ in comparators:
                cmp_.peeker.close()
            raise

    for cmp_ in comparators:
        cmp_.finish()
    # 各比较器读同一份回单且都会耗尽,首个比较器的预读数即回单总行数
    receipt_row_count = comparators[0].peeker.consumed
    for cmp_ in comparators:
        cmp_.peeker.close()

    matched, excluded = [], []
    for cmp_ in comparators:
        item = {
            "policy_id": cmp_.policy_id,
            "name": POLICY_NAME[cmp_.policy_id],
            "description": POLICY_DESC[cmp_.policy_id],
            "expected_rows": cmp_.expected_rows,
        }
        if cmp_.matched:
            matched.append(item)
        else:
            item["issue"] = cmp_.first_issue
            excluded.append(item)

    return {
        "receipt_rows": receipt_row_count,
        "matched": matched,
        "excluded": excluded,
    }
