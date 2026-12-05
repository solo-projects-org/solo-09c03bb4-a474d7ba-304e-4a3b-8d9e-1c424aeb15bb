"""回单算法核对核心逻辑测试。"""

import os
import sys

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

from app.audit import (  # noqa: E402
    AuditError,
    DigestMismatchError,
    POLICY_NAME,
    KEEP_EXACT,
    KEEP_WRAP,
    SKIP_EXACT,
    SKIP_WRAP,
    is_swapped,
    parse_receipt,
    run_audit,
    sha256_file,
    signed_wrap,
    stat_snapshot,
    verify_digest,
)

INT16_MIN = -32768
INT16_MISS = -32767


def write_receipt(path, rows, header="station,utc_second,diff\n"):
    with open(path, "w", encoding="utf-8") as f:
        f.write(header)
        for r in rows:
            f.write(",".join(str(x) for x in r) + "\n")


def write_reference(path, rows, level_type=pa.int16()):
    """rows: (station, second, old, new)。"""
    table = pa.table({
        "station": pa.array([r[0] for r in rows], pa.string()),
        "utc_second": pa.array([r[1] for r in rows], pa.int64()),
        "old_level": pa.array([r[2] for r in rows], level_type),
        "new_level": pa.array([r[3] for r in rows], level_type),
    })
    pq.write_table(table, path)


@pytest.fixture()
def paths(tmp_path):
    ref = tmp_path / "ref.parquet"
    receipt = tmp_path / "receipt.csv"
    return ref, receipt


# 对照档:A1000 纯实测(可触发回绕),A1001 旧报缺,A1002 新未报,
# A1003 两侧实测(精确差),B1000 旧未报
BASE_REFS = [
    ("A", 1000, 32767, -1),
    ("A", 1001, INT16_MISS, 7),
    ("A", 1002, 100, INT16_MIN),
    ("A", 1003, 10, -32766),
    ("B", 1000, INT16_MIN, 30),
]


def test_signed_wrap():
    assert signed_wrap(-32768, 16) == -32768
    assert signed_wrap(-32769, 16) == 32767
    assert signed_wrap(65535, 16) == -1
    assert signed_wrap(2**31, 32) == -(2**31)
    assert signed_wrap(2**32 - 1, 32) == -1


def test_skip_exact_match(paths):
    ref, receipt = paths
    write_reference(ref, BASE_REFS)
    # 跳过缺失后仅剩 A1000、A1003;精确差分别为 -32768、-32776
    write_receipt(receipt, [("A", 1000, -32768), ("A", 1003, -32776)])
    result = run_audit(str(ref), str(receipt))
    matched = [p["policy_id"] for p in result["matched"]]
    assert matched == [SKIP_EXACT]
    excluded = {p["policy_id"]: p for p in result["excluded"]}
    # A1000 的精确差 -32768 在 int16 区间内、回绕后不变;第一处差异在 A1003:
    # -32776 回绕为 32760,与回单 -32776 不符
    issue = excluded[SKIP_WRAP]["issue"]
    assert issue["kind"] == "错算"
    assert issue["station"] == "A" and issue["utc_second"] == 1003
    assert issue["expected"] == 32760 and issue["actual"] == -32776
    assert "10" in issue["old_raw"] and "-32766" in issue["new_raw"]


def test_skip_wrap_match(paths):
    ref, receipt = paths
    write_reference(ref, BASE_REFS)
    write_receipt(receipt, [
        ("A", 1000, -32768),
        ("A", 1003, signed_wrap(-32776, 16)),   # 32760
    ])
    result = run_audit(str(ref), str(receipt))
    assert [p["policy_id"] for p in result["matched"]] == [SKIP_WRAP]
    excluded = {p["policy_id"]: p for p in result["excluded"]}
    assert excluded[SKIP_EXACT]["issue"]["kind"] == "错算"
    assert excluded[SKIP_EXACT]["issue"]["expected"] == -32776
    assert excluded[SKIP_EXACT]["issue"]["actual"] == 32760


def test_keep_exact_match(paths):
    ref, receipt = paths
    write_reference(ref, BASE_REFS)
    # 保留码当实测、精确相减,五个秒位全列
    write_receipt(receipt, [
        ("A", 1000, -32768),
        ("A", 1001, 32774),       # 7 - (-32767)
        ("A", 1002, -32868),      # -32768 - 100
        ("A", 1003, -32776),
        ("B", 1000, 32798),       # 30 - (-32768)
    ])
    result = run_audit(str(ref), str(receipt))
    assert [p["policy_id"] for p in result["matched"]] == [KEEP_EXACT]
    excluded = {p["policy_id"]: p for p in result["excluded"]}
    # 两个跳过口径:回单列了 A1001(跳过口径不列) -> 第一处多算
    for pid in (SKIP_EXACT, SKIP_WRAP):
        assert excluded[pid]["issue"]["kind"] == "多算"
        assert excluded[pid]["issue"]["station"] == "A"
        assert excluded[pid]["issue"]["utc_second"] == 1001
        assert "报缺" in excluded[pid]["issue"]["old_raw"]
    # keep_wrap:A1000 回绕不变,第一处在 A1001:32774 回绕为 -32762
    assert excluded[KEEP_WRAP]["issue"]["kind"] == "错算"
    assert excluded[KEEP_WRAP]["issue"]["utc_second"] == 1001
    assert excluded[KEEP_WRAP]["issue"]["expected"] == -32762


def test_keep_wrap_match(paths):
    ref, receipt = paths
    write_reference(ref, BASE_REFS)
    write_receipt(receipt, [
        ("A", 1000, signed_wrap(-32768, 16)),    # -32768
        ("A", 1001, signed_wrap(32774, 16)),     # -32762
        ("A", 1002, signed_wrap(-32868, 16)),    # 32668
        ("A", 1003, signed_wrap(-32776, 16)),    # 32760
        ("B", 1000, signed_wrap(32798, 16)),     # -32738
    ])
    result = run_audit(str(ref), str(receipt))
    assert [p["policy_id"] for p in result["matched"]] == [KEEP_WRAP]
    excluded = {p["policy_id"]: p for p in result["excluded"]}
    # 精确口径第一处差异在 A1001:精确 32774 vs 回绕 -32762
    assert excluded[KEEP_EXACT]["issue"]["kind"] == "错算"
    assert excluded[KEEP_EXACT]["issue"]["utc_second"] == 1001
    assert excluded[KEEP_EXACT]["issue"]["expected"] == 32774
    assert excluded[KEEP_EXACT]["issue"]["actual"] == -32762


def test_multiple_policies_match(paths):
    """只有纯实测行且差值不越界时,四种口径里两种精确/回绕可能同时重现。"""
    ref, receipt = paths
    write_reference(ref, [("A", 1, 10, 15), ("A", 2, -5, 7)])
    write_receipt(receipt, [("A", 1, 5), ("A", 2, 12)])
    result = run_audit(str(ref), str(receipt))
    # 无任何缺失行:skip 与 keep 行为相同;差值均在 int16 内,精确与回绕也相同
    assert {p["policy_id"] for p in result["matched"]} == {
        SKIP_EXACT, SKIP_WRAP, KEEP_EXACT, KEEP_WRAP,
    }
    assert result["excluded"] == []


def test_first_missing_row_detected(paths):
    """回单漏掉 skip_exact 应列的第二行 -> 漏算。"""
    ref, receipt = paths
    write_reference(ref, BASE_REFS)
    write_receipt(receipt, [("A", 1000, -32768)])
    result = run_audit(str(ref), str(receipt))
    excluded = {p["policy_id"] for p in result["excluded"]}
    assert SKIP_EXACT in excluded
    issue = next(p["issue"] for p in result["excluded"]
                 if p["policy_id"] == SKIP_EXACT)
    assert issue["kind"] == "漏算"
    assert (issue["station"], issue["utc_second"]) == ("A", 1003)
    assert issue["actual"] == "回单未列"
    assert issue["expected"] == -32776


def test_extra_row_for_unknown_key(paths):
    """回单列了对照档不存在的键 -> 多算,原值注明对照档无此键。"""
    ref, receipt = paths
    write_reference(ref, BASE_REFS)
    write_receipt(receipt, [
        ("A", 1000, -32768), ("A", 1003, -32776), ("Z", 9999, 1),
    ])
    result = run_audit(str(ref), str(receipt))
    issue = next(p["issue"] for p in result["excluded"]
                 if p["policy_id"] == SKIP_EXACT)
    assert issue["kind"] == "多算"
    assert issue["station"] == "Z" and issue["utc_second"] == 9999
    assert "对照档无此测点秒位" in issue["old_raw"]


def test_receipt_validation_errors(paths):
    ref, receipt = paths
    write_reference(ref, BASE_REFS)
    with pytest.raises(AuditError):
        parse_receipt(str(ref))  # 不是 CSV
    write_receipt(receipt, [("A", 1000, -32768)],
                  header="station,time,diff\n")
    with pytest.raises(AuditError):
        run_audit(str(ref), str(receipt))
    write_receipt(receipt, [("A", 1002, 1), ("A", 1001, 2)])
    with pytest.raises(AuditError):
        run_audit(str(ref), str(receipt))
    write_receipt(receipt, [("A", 1000, 1), ("A", 1000, 2)])
    with pytest.raises(AuditError):
        run_audit(str(ref), str(receipt))
    write_receipt(receipt, [("A", 1000, "")])
    with pytest.raises(AuditError):
        run_audit(str(ref), str(receipt))


def test_bad_reference(tmp_path, paths):
    ref, receipt = paths
    write_receipt(receipt, [("A", 1000, 1)])
    # 非 parquet
    ref.write_bytes(b"not a parquet file")
    with pytest.raises(AuditError):
        run_audit(str(ref), str(receipt))
    # 缺列
    bad = tmp_path / "bad.parquet"
    pq.write_table(pa.table({
        "station": pa.array(["A"], pa.string()),
        "utc_second": pa.array([1000], pa.int64()),
        "old_level": pa.array([1], pa.int16()),
    }), bad)
    with pytest.raises(AuditError):
        run_audit(str(bad), str(receipt))
    # 类型错误
    bad2 = tmp_path / "bad2.parquet"
    pq.write_table(pa.table({
        "station": pa.array(["A"], pa.string()),
        "utc_second": pa.array([1000], pa.int64()),
        "old_level": pa.array([1], pa.int32()),
        "new_level": pa.array([1], pa.int16()),
    }), bad2)
    with pytest.raises(AuditError):
        run_audit(str(bad2), str(receipt))


def test_digest_and_swap_detection(tmp_path):
    f = tmp_path / "f.bin"
    f.write_bytes(b"abc")
    digest = sha256_file(str(f))
    assert digest == "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
    before = stat_snapshot(str(f))
    assert verify_digest(str(f), digest) == digest
    assert verify_digest(str(f), "") == digest  # 留空不校验
    with pytest.raises(DigestMismatchError):
        verify_digest(str(f), "deadbeef")
    f.write_bytes(b"abcd")
    assert is_swapped(before, stat_snapshot(str(f)))


def test_int32_width_wrap(paths):
    ref, receipt = paths
    int32_min = -(2**31)
    int32_miss = int32_min + 1
    # 实测行:旧 2147483647、新 -2147483646,精确差 -4294967293、32 位回绕为 3;
    # 再加一行含报缺,用于区分「跳过缺失」与「保留码当实测」
    write_reference(ref, [
        ("A", 1, 2**31 - 1, int32_min + 2),
        ("A", 2, int32_miss, 10),
    ], level_type=pa.int32())
    # skip_wrap:跳过 A2,只列 A1=3
    write_receipt(receipt, [("A", 1, 3)])
    result = run_audit(str(ref), str(receipt))
    assert [p["policy_id"] for p in result["matched"]] == [SKIP_WRAP]
    issue = next(p["issue"] for p in result["excluded"]
                 if p["policy_id"] == SKIP_EXACT)
    assert issue["expected"] == -4294967293
    assert issue["actual"] == 3
    # keep_exact 在 A1 即错算(精确值未回绕);keep_wrap 在 A1 一致,
    # 首个差异是 A2 报缺行被回单漏列 -> 漏算
    excluded_map = {p["policy_id"]: p["issue"] for p in result["excluded"]}
    assert excluded_map[KEEP_EXACT]["kind"] == "错算"
    assert excluded_map[KEEP_EXACT]["utc_second"] == 1
    assert excluded_map[KEEP_WRAP]["kind"] == "漏算"
    assert excluded_map[KEEP_WRAP]["utc_second"] == 2
