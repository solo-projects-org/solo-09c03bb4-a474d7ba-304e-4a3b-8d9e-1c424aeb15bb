"""合档核心逻辑测试。"""

import os
import sys

import pyarrow.parquet as pq
import pytest

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

from app.merge import (  # noqa: E402
    INT16_MIN,
    INT32_MIN,
    MergeError,
    SENTINELS,
    analyze,
    choose_level_type,
    parse_side_params,
    run_pipeline,
)


def write_csv(path, rows, header="station,utc_second,code\n", bom=False):
    with open(path, "w", encoding="utf-8") as f:
        if bom:
            f.write("﻿")
        f.write(header)
        for r in rows:
            f.write(",".join(str(x) for x in r) + "\n")


@pytest.fixture()
def paths(tmp_path):
    old = tmp_path / "old.csv"
    new = tmp_path / "new.csv"
    out = tmp_path / "out.parquet"
    meta = tmp_path / "out.meta.json"
    return old, new, out, meta


def params(missing, scale, zero):
    return parse_side_params(str(missing), str(scale), str(zero), "测试")


def read_output(out):
    table = pq.read_table(out)
    return table.schema, table.to_pylist()


def test_full_outer_join_and_sentinels(paths):
    old, new, out, meta = paths
    write_csv(old, [
        ("A", 1, 10), ("A", 2, -9000), ("A", 3, 30), ("B", 1, 40),
    ])
    write_csv(new, [
        ("A", 1, 20), ("A", 2, 40), ("A", 4, 80), ("B", 1, -9999),
    ])
    md = run_pipeline(str(old), str(new),
                      params(-9000, 1, 0), params(-9999, 1, 0),
                      str(out), str(meta))
    schema, rows = read_output(out)
    assert md["level_type"] == "int16"
    assert str(schema.field("old_level").type) == "int16"
    assert str(schema.field("new_level").type) == "int16"
    unrep, miss = SENTINELS[schema.field("old_level").type]
    expected = [
        {"station": "A", "utc_second": 1, "old_level": 10, "new_level": 20},
        {"station": "A", "utc_second": 2, "old_level": miss, "new_level": 40},
        {"station": "A", "utc_second": 3, "old_level": 30, "new_level": unrep},
        {"station": "A", "utc_second": 4, "old_level": unrep, "new_level": 80},
        {"station": "B", "utc_second": 1, "old_level": 40, "new_level": miss},
    ]
    assert rows == expected
    assert md["rows"] == 5
    assert md["sentinels"] == {"unreported": INT16_MIN, "missing": INT16_MIN + 1}


def test_scale_zero_exact_mm(paths):
    old, new, out, meta = paths
    write_csv(old, [("A", 1, 100), ("A", 2, -9000)])
    write_csv(new, [("A", 1, 20), ("A", 2, 40)])
    run_pipeline(str(old), str(new),
                 params(-9000, "0.5", 1000), params(-9999, "0.25", 100),
                 str(out), str(meta))
    _, rows = read_output(out)
    assert rows[0]["old_level"] == 1050   # 100*0.5+1000
    assert rows[0]["new_level"] == 105    # 20*0.25+100
    assert rows[1]["old_level"] == INT16_MIN + 1
    assert rows[1]["new_level"] == 110


def test_non_integral_mm_rejected(paths):
    old, new, out, meta = paths
    write_csv(old, [("A", 1, 3)])
    write_csv(new, [("A", 1, 20)])
    with pytest.raises(MergeError, match="不是整毫米"):
        run_pipeline(str(old), str(new),
                     params(-9000, "0.1", 0), params(-9999, 1, 0),
                     str(out), str(meta))
    assert not out.exists()


def test_unsorted_and_duplicate_rejected(paths):
    old, new, out, meta = paths
    write_csv(old, [("A", 2, 1), ("A", 1, 2)])
    write_csv(new, [("A", 1, 1)])
    with pytest.raises(MergeError, match="升序"):
        run_pipeline(str(old), str(new),
                     params(-9000, 1, 0), params(-9999, 1, 0),
                     str(out), str(meta))

    write_csv(old, [("A", 1, 1), ("A", 1, 2)])
    with pytest.raises(MergeError, match="升序"):
        run_pipeline(str(old), str(new),
                     params(-9000, 1, 0), params(-9999, 1, 0),
                     str(out), str(meta))


def test_int32_when_int16_too_small(paths):
    old, new, out, meta = paths
    # 旧档实测 40000,超出 int16 实测上限 32767
    write_csv(old, [("A", 1, 40000)])
    write_csv(new, [("A", 1, 5)])
    md = run_pipeline(str(old), str(new),
                      params(-9000, 1, 0), params(-9999, 1, 0),
                      str(out), str(meta))
    schema, rows = read_output(out)
    assert md["level_type"] == "int32"
    assert md["sentinels"] == {"unreported": INT32_MIN, "missing": INT32_MIN + 1}
    assert rows == [
        {"station": "A", "utc_second": 1, "old_level": 40000, "new_level": 5}
    ]


def test_measured_level_using_sentinel_rejected():
    # 选档与范围校验已在正常流水线中规避保留码,这里直接验证写入期防护
    import pyarrow as pa
    from app.merge import _level_for
    p = params(-9000, 1, 0)
    # 读数码换算结果恰为 int16 未报码 -32768
    with pytest.raises(MergeError, match="保留码"):
        _level_for(INT16_MIN, p, pa.int16(), "旧档")
    # 缺测码仍然映射为报缺码,不受影响
    assert _level_for(-9000, p, pa.int16(), "旧档") == INT16_MIN + 1


def test_int32_overflow_rejected(paths):
    old, new, out, meta = paths
    # int32 实测可用上限为 2147483646,2147483647 即超界
    write_csv(old, [("A", 1, 2147483647)])
    write_csv(new, [("A", 1, 1)])
    with pytest.raises(MergeError, match="int32"):
        run_pipeline(str(old), str(new),
                     params(-9000, 1, 0), params(-9999, 1, 0),
                     str(out), str(meta))


def test_bad_header_and_empty_file(paths, tmp_path):
    old, new, out, meta = paths
    bad = tmp_path / "bad.csv"
    write_csv(bad, [("A", 1, 1)], header="station,time,code\n")
    write_csv(new, [("A", 1, 1)])
    with pytest.raises(MergeError, match="表头"):
        run_pipeline(str(bad), str(new),
                     params(-9000, 1, 0), params(-9999, 1, 0),
                     str(out), str(meta))
    empty = tmp_path / "empty.csv"
    empty.write_text("", encoding="utf-8")
    with pytest.raises(MergeError, match="为空"):
        analyze(str(empty), params(-9000, 1, 0), "空档")


def test_bom_header_accepted(paths):
    old, new, out, meta = paths
    write_csv(old, [("A", 1, 7)], bom=True)
    write_csv(new, [("A", 1, 9)])
    run_pipeline(str(old), str(new),
                 params(-9000, 1, 0), params(-9999, 1, 0),
                 str(out), str(meta))
    _, rows = read_output(out)
    assert rows[0]["old_level"] == 7


def test_failure_keeps_previous_good_file(paths):
    old, new, out, meta = paths
    write_csv(old, [("A", 1, 1)])
    write_csv(new, [("A", 1, 2)])
    run_pipeline(str(old), str(new),
                 params(-9000, 1, 0), params(-9999, 1, 0),
                 str(out), str(meta))
    good_size = out.stat().st_size

    # 再来一次必然失败的合档(非整毫米),旧文件必须原样保留
    write_csv(old, [("A", 1, 3)])
    with pytest.raises(MergeError):
        run_pipeline(str(old), str(new),
                     params(-9000, "0.1", 0), params(-9999, 1, 0),
                     str(out), str(meta))
    assert out.exists() and out.stat().st_size == good_size
    _, rows = read_output(out)
    assert rows == [{"station": "A", "utc_second": 1,
                     "old_level": 1, "new_level": 2}]


def test_no_measured_uses_int16(paths):
    old, new, out, meta = paths
    write_csv(old, [("A", 1, -9000)])
    write_csv(new, [("A", 1, -9999)])
    md = run_pipeline(str(old), str(new),
                      params(-9000, 1, 0), params(-9999, 1, 0),
                      str(out), str(meta))
    assert md["level_type"] == "int16"


def test_decimal_scale_exactness(paths):
    old, new, out, meta = paths
    write_csv(old, [("A", 1, 8), ("A", 2, 1)])
    write_csv(new, [("A", 1, 4)])
    # 8*0.125=1.0 精确;1*0.125=0.125 非整毫米 -> 报错
    with pytest.raises(MergeError, match="不是整毫米"):
        run_pipeline(str(old), str(new),
                     params(-9000, "0.125", 0), params(-9999, 1, 0),
                     str(out), str(meta))
    # 换成可精确整除的数据即可通过
    write_csv(old, [("A", 1, 8), ("A", 2, 16)])
    run_pipeline(str(old), str(new),
                 params(-9000, "0.125", 0), params(-9999, 1, 0),
                 str(out), str(meta))
    _, rows = read_output(out)
    assert rows[0]["old_level"] == 1


def test_choose_level_type_logic():
    class S:
        def __init__(self, measured, lo=None, hi=None):
            self.measured = measured
            self.min_level = lo
            self.max_level = hi

    assert choose_level_type([S(0), S(0)]) == __import__("pyarrow").int16()
    assert choose_level_type([S(1, -32766, 32767), S(0)]) == __import__("pyarrow").int16()
    assert choose_level_type([S(1, -32767, 0), S(0)]) == __import__("pyarrow").int32()
    assert choose_level_type([S(1, 0, 32768), S(0)]) == __import__("pyarrow").int32()
