"""流式水位合档核心。

输入:两份按 (station, utc_second) 升序排列的读数码 CSV,每份同一测点每秒
最多一行。输出:单个 Parquet,按 (station, utc_second) 全外连接对齐,
新旧水位各占一列,水位为整毫米有符号整数,保留两个最负值作为状态码:

* 最小码   -> 未报(该侧不存在这一行)
* 次小码   -> 报缺(该行存在,但读数码等于缺测码)
* 实测水位 -> 不得占用上述两个保留值

换算: level_mm = code * scale + zero, 实测码必须精确换算为整毫米,
否则报错。两列统一选用能装下全部实测水位的最窄有符号整数类型(int16
或 int32)。

全程分块读取/写入,不把整档载入内存。
"""

from __future__ import annotations

import json
import os
import tempfile
from dataclasses import dataclass
from decimal import Decimal, localcontext
from typing import Iterator, Optional

import pyarrow as pa
import pyarrow.csv as pacsv
import pyarrow.parquet as pq

# ---------------------------------------------------------------------------
# 常量与类型
# ---------------------------------------------------------------------------

COLUMNS = ("station", "utc_second", "code")
BLOCK_SIZE = 1 << 20          # CSV 读取块 1 MiB
WRITE_BATCH = 50_000          # 每批写入 Parquet 的行数
DECIMAL_PRECISION = 60        # Decimal 运算精度
MAX_SCALE_DIGITS = 40         # 比例系数允许的有效数字位数,防病态输入

INT16_MIN, INT16_MAX = -(2**15), 2**15 - 1
INT32_MIN, INT32_MAX = -(2**31), 2**31 - 1

# 各类型下的保留码
SENTINELS = {
    pa.int16(): (INT16_MIN, INT16_MIN + 1),       # 未报, 报缺
    pa.int32(): (INT32_MIN, INT32_MIN + 1),
}
# 实测水位允许的闭区间(避开两个保留码)
USABLE_RANGE = {
    pa.int16(): (INT16_MIN + 2, INT16_MAX),
    pa.int32(): (INT32_MIN + 2, INT32_MAX - 1),
}


class MergeError(Exception):
    """合档可预期错误(输入不合法、精度不满足、超范围、写出失败等)。"""


@dataclass
class SideParams:
    missing_code: int
    scale: Decimal
    zero: int


@dataclass
class SideStats:
    rows: int = 0
    measured: int = 0
    missing: int = 0
    min_level: Optional[int] = None
    max_level: Optional[int] = None


# ---------------------------------------------------------------------------
# 参数解析
# ---------------------------------------------------------------------------

def parse_side_params(missing_raw: str, scale_raw: str, zero_raw: str,
                      label: str) -> SideParams:
    """解析并校验一侧的缺测码、比例、零点。"""
    missing_raw = (missing_raw or "").strip()
    scale_raw = (scale_raw or "").strip()
    zero_raw = (zero_raw or "").strip()
    if not missing_raw or not scale_raw or not zero_raw:
        raise MergeError(f"{label}:缺测码、比例、零点均不能为空")
    try:
        missing_code = int(missing_raw)
        zero = int(zero_raw)
    except ValueError:
        raise MergeError(f"{label}:缺测码与零点必须是整数")
    try:
        scale = Decimal(scale_raw)
    except Exception:
        raise MergeError(f"{label}:比例不是合法十进制数")
    if not scale.is_finite():
        raise MergeError(f"{label}:比例必须是有限十进制数")
    if len(scale.as_tuple().digits) > MAX_SCALE_DIGITS:
        raise MergeError(f"{label}:比例有效数字超过 {MAX_SCALE_DIGITS} 位")
    return SideParams(missing_code, scale, zero)


# ---------------------------------------------------------------------------
# CSV 流式读取与校验
# ---------------------------------------------------------------------------

def _check_header(path: str) -> None:
    """读取首行校验表头(同时兼容 UTF-8 BOM)。"""
    try:
        with open(path, "rb") as f:
            first = f.readline()
    except OSError as e:
        raise MergeError(f"无法读取 CSV 文件: {e}")
    if not first:
        raise MergeError("CSV 文件为空,缺少表头")
    try:
        text = first.decode("utf-8-sig").strip()
    except UnicodeDecodeError:
        raise MergeError("CSV 表头不是合法 UTF-8 文本")
    header = [c.strip() for c in text.split(",")]
    if header != list(COLUMNS):
        raise MergeError(
            "CSV 表头必须为 station,utc_second,code(三列、按此顺序),"
            f"实际为: {','.join(header)}"
        )


def iter_rows(path: str) -> Iterator[tuple[str, int, int]]:
    """逐行产出 (station, utc_second, code),内存占用受块大小限制。"""
    read_options = pacsv.ReadOptions(
        block_size=BLOCK_SIZE,
        column_names=list(COLUMNS),
        skip_rows=1,  # 表头已单独校验,按列位置读取
    )
    convert_options = pacsv.ConvertOptions(
        column_types={
            "station": pa.string(),
            "utc_second": pa.int64(),
            "code": pa.int64(),
        }
    )
    try:
        with pacsv.open_csv(
            path, read_options=read_options, convert_options=convert_options
        ) as reader:
            for batch in reader:
                stations = batch.column(0).to_pylist()
                seconds = batch.column(1).to_pylist()
                codes = batch.column(2).to_pylist()
                for station, second, code in zip(stations, seconds, codes):
                    if station is None or second is None or code is None:
                        raise MergeError(
                            "CSV 中存在空字段(station/utc_second/code 均必填)"
                        )
                    yield station, int(second), int(code)
    except pa.ArrowInvalid as e:
        raise MergeError(f"CSV 解析失败: {e}")
    except OSError as e:
        raise MergeError(f"CSV 读取失败: {e}")


def convert_exact(code: int, params: SideParams, label: str) -> int:
    """code * scale + zero,要求精确等于整数毫米。"""
    with localcontext() as ctx:
        ctx.prec = DECIMAL_PRECISION
        try:
            value = Decimal(code) * params.scale + Decimal(params.zero)
            integral = value.to_integral_value()
        except Exception:
            raise MergeError(f"{label}:读数码 {code} 换算失败")
        if value != integral:
            raise MergeError(
                f"{label}:读数码 {code} 按比例 {params.scale}、零点 "
                f"{params.zero} 换算为 {value} mm,不是整毫米"
            )
        return int(integral)


def analyze(path: str, params: SideParams, label: str) -> SideStats:
    """第一遍扫描:排序/唯一性校验、精确换算、统计实测水位范围。"""
    _check_header(path)
    stats = SideStats()
    prev_key: Optional[tuple[str, int]] = None
    lo32, hi32 = USABLE_RANGE[pa.int32()]
    for station, second, code in iter_rows(path):
        key = (station, second)
        if prev_key is not None and key <= prev_key:
            raise MergeError(
                f"{label}:数据未按 (station, utc_second) 升序排列或存在重复行,"
                f"冲突位置 station={station} utc_second={second}"
            )
        prev_key = key
        stats.rows += 1
        if code == params.missing_code:
            stats.missing += 1
            continue
        level = convert_exact(code, params, label)
        if not (lo32 <= level <= hi32):
            raise MergeError(
                f"{label}:读数码 {code} 换算结果 {level} mm 超出 int32 "
                f"实测可用区间 [{lo32}, {hi32}]"
            )
        stats.measured += 1
        stats.min_level = level if stats.min_level is None else min(stats.min_level, level)
        stats.max_level = level if stats.max_level is None else max(stats.max_level, level)
    return stats


def choose_level_type(stats: list[SideStats]) -> pa.DataType:
    """两列统一选用装得下全部实测值的最窄有符号整数类型。"""
    mins = [s.min_level for s in stats if s.measured]
    maxs = [s.max_level for s in stats if s.measured]
    if not mins:
        return pa.int16()  # 无实测数据时取最窄类型,保留码仍可表达
    lo, hi = min(mins), max(maxs)
    lo16, hi16 = USABLE_RANGE[pa.int16()]
    if lo16 <= lo and hi <= hi16:
        return pa.int16()
    lo32, hi32 = USABLE_RANGE[pa.int32()]
    if lo32 <= lo and hi <= hi32:
        return pa.int32()
    raise MergeError(
        f"实测水位范围 [{lo}, {hi}] 超出 int32 实测可用区间 [{lo32}, {hi32}]"
    )


# ---------------------------------------------------------------------------
# 归并写入
# ---------------------------------------------------------------------------

class _Peeker:
    """对有序迭代器缓存一个元素。"""

    def __init__(self, it: Iterator[tuple[str, int, int]]):
        self._it = it
        self.current: Optional[tuple[str, int, int]] = None
        self.advance()

    def advance(self) -> None:
        try:
            self.current = next(self._it)
        except StopIteration:
            self.current = None


def _level_for(code: int, params: SideParams, level_type: pa.DataType,
               label: str) -> int:
    if code == params.missing_code:
        return SENTINELS[level_type][1]  # 报缺
    level = convert_exact(code, params, label)
    if level in SENTINELS[level_type]:
        raise MergeError(
            f"{label}:实测水位 {level} mm 占用了保留码 "
            f"{SENTINELS[level_type]},请调整比例或零点"
        )
    return level


def _atomic_replace(tmp_path: str, final_path: str) -> None:
    try:
        with open(tmp_path, "rb") as f:
            os.fsync(f.fileno())
        os.replace(tmp_path, final_path)
    except OSError as e:
        try:
            os.unlink(tmp_path)
        except OSError:
            pass
        raise MergeError(f"写出结果文件失败: {e}")


def write_merged(
    old_path: str,
    new_path: str,
    old_params: SideParams,
    new_params: SideParams,
    level_type: pa.DataType,
    output_path: str,
) -> int:
    """第二遍:流式全外归并并分批写 Parquet,返回总行数。"""
    unreported, missing = SENTINELS[level_type]
    schema = pa.schema([
        ("station", pa.string()),
        ("utc_second", pa.int64()),
        ("old_level", level_type),
        ("new_level", level_type),
    ])

    left = _Peeker(iter_rows(old_path))
    right = _Peeker(iter_rows(new_path))

    out_dir = os.path.dirname(os.path.abspath(output_path))
    os.makedirs(out_dir, exist_ok=True)
    fd, tmp_path = tempfile.mkstemp(prefix=".merge-", suffix=".parquet",
                                    dir=out_dir)
    os.close(fd)

    stations: list[str] = []
    seconds: list[int] = []
    old_vals: list[int] = []
    new_vals: list[int] = []
    total = 0

    def flush(writer: pq.ParquetWriter) -> None:
        if not stations:
            return
        table = pa.Table.from_pydict(
            {
                "station": stations,
                "utc_second": seconds,
                "old_level": old_vals,
                "new_level": new_vals,
            },
            schema=schema,
        )
        writer.write_table(table)
        stations.clear()
        seconds.clear()
        old_vals.clear()
        new_vals.clear()

    try:
        with pq.ParquetWriter(tmp_path, schema, compression="snappy") as writer:
            while left.current is not None or right.current is not None:
                a, b = left.current, right.current
                if b is None or (a is not None and (a[0], a[1]) < (b[0], b[1])):
                    station, second, code = a  # type: ignore[misc]
                    stations.append(station)
                    seconds.append(second)
                    old_vals.append(_level_for(code, old_params, level_type, "旧档"))
                    new_vals.append(unreported)
                    left.advance()
                elif a is None or (b[0], b[1]) < (a[0], a[1]):
                    station, second, code = b
                    stations.append(station)
                    seconds.append(second)
                    old_vals.append(unreported)
                    new_vals.append(_level_for(code, new_params, level_type, "新档"))
                    right.advance()
                else:
                    station, second = a[0], a[1]
                    stations.append(station)
                    seconds.append(second)
                    old_vals.append(_level_for(a[2], old_params, level_type, "旧档"))
                    new_vals.append(_level_for(b[2], new_params, level_type, "新档"))
                    left.advance()
                    right.advance()
                total += 1
                if total % WRITE_BATCH == 0:
                    flush(writer)
            flush(writer)
    except MergeError:
        try:
            os.unlink(tmp_path)
        except OSError:
            pass
        raise
    except (pa.ArrowException, OSError) as e:
        try:
            os.unlink(tmp_path)
        except OSError:
            pass
        raise MergeError(f"Parquet 写出失败: {e}")

    _atomic_replace(tmp_path, output_path)
    return total


# ---------------------------------------------------------------------------
# 端到端流水线
# ---------------------------------------------------------------------------

def run_pipeline(
    old_path: str,
    new_path: str,
    old_params: SideParams,
    new_params: SideParams,
    output_path: str,
    metadata_path: str,
    sources: Optional[dict] = None,
) -> dict:
    """两遍扫描合档,成功后原子发布 parquet 与元数据,返回元数据字典。"""
    old_stats = analyze(old_path, old_params, "旧档")
    new_stats = analyze(new_path, new_params, "新档")
    level_type = choose_level_type([old_stats, new_stats])
    rows = write_merged(
        old_path, new_path, old_params, new_params, level_type, output_path
    )
    unreported, missing = SENTINELS[level_type]
    metadata = {
        "rows": rows,
        "level_type": str(level_type),
        "sentinels": {"unreported": unreported, "missing": missing},
        "old": {
            "rows": old_stats.rows,
            "measured": old_stats.measured,
            "missing": old_stats.missing,
            "min_level": old_stats.min_level,
            "max_level": old_stats.max_level,
        },
        "new": {
            "rows": new_stats.rows,
            "measured": new_stats.measured,
            "missing": new_stats.missing,
            "min_level": new_stats.min_level,
            "max_level": new_stats.max_level,
        },
        "sources": sources or {},
    }
    out_dir = os.path.dirname(os.path.abspath(metadata_path))
    fd, tmp_meta = tempfile.mkstemp(prefix=".meta-", suffix=".json", dir=out_dir)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            json.dump(metadata, f, ensure_ascii=False, indent=2)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp_meta, metadata_path)
    except OSError as e:
        try:
            os.unlink(tmp_meta)
        except OSError:
            pass
        raise MergeError(f"元数据写出失败: {e}")
    return metadata
