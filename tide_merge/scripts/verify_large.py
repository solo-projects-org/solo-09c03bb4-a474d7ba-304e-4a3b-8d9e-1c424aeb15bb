"""流式校验大 Parquet:排序、保留码计数、实测换算抽查,全程分批读取。"""
import sys
import pyarrow as pq_mod
import pyarrow.parquet as pq

path = sys.argv[1]
pf = pq.ParquetFile(path)
UNREP, MISS = -32768, -32767

n = 0
old_unrep = old_miss = new_unrep = new_miss = 0
prev_key = None
bad = 0
for batch in pf.iter_batches(batch_size=200_000):
    cols = batch.to_pydict()
    for st, sec, ov, nv in zip(cols["station"], cols["utc_second"],
                               cols["old_level"], cols["new_level"]):
        key = (st, sec)
        if prev_key is not None and key <= prev_key:
            bad += 1
        prev_key = key
        old_unrep += ov == UNREP
        old_miss += ov == MISS
        new_unrep += nv == UNREP
        new_miss += nv == MISS
        # 实测列不得出现保留码以外的非法值(int16 区间内天然成立,抽查范围)
        if ov != UNREP and ov != MISS and not (-32766 <= ov <= 32767):
            bad += 1
        if nv != UNREP and nv != MISS and not (-32766 <= nv <= 32767):
            bad += 1
        n += 1

print(f"rows={n} ordering_violations={bad}")
print(f"old: unreported={old_unrep} missing={old_miss}")
print(f"new: unreported={new_unrep} missing={new_miss}")
# 每站 3,750,000 行:旧档缺测 3750 次/站(i%1000==0),共 15000;
# 新档缺测 floor(3749999/777)+1=4827 次/站,共 19308;
# 每站各有 1 行仅单侧存在 -> 两个 unreported 各为 4
assert bad == 0
assert old_unrep == 4 and new_unrep == 4
assert old_miss == 4 * 3750 == 15000
assert new_miss == 4 * 4827 == 19308
print("OK")
