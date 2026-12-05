"""大规模合档驱动:流式合档并报告峰值内存,随后抽查结果正确性。

用法: python scripts/run_large.py <old.csv> <new.csv> <out.parquet>
"""
import os
import resource
import sys
import time

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

import pyarrow.parquet as pq

from app.merge import parse_side_params, run_pipeline


def main() -> None:
    old_csv, new_csv, out = sys.argv[1], sys.argv[2], sys.argv[3]
    meta_path = out + ".meta.json"
    old_p = parse_side_params("-9000", "0.5", "1000", "旧档")
    new_p = parse_side_params("-9999", "0.25", "100", "新档")

    t0 = time.time()
    md = run_pipeline(old_csv, new_csv, old_p, new_p, out, meta_path)
    elapsed = time.time() - t0

    peak_kb = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    print(f"rows={md['rows']} type={md['level_type']} elapsed={elapsed:.1f}s")
    print(f"peak_rss={peak_kb / 1024:.1f} MiB")
    print(f"parquet_size={os.path.getsize(out) / 1e6:.1f} MB")

    # 流式读回校验:不整档载入,只读第一批 + 元数据
    pf = pq.ParquetFile(out)
    assert str(pf.schema_arrow.field("old_level").type) == md["level_type"]
    first = next(pf.iter_batches(batch_size=10)).to_pylist()
    print("first rows:", first[:3])
    # 总行数与行组数
    print(f"row_groups={pf.metadata.num_row_groups} total_rows={pf.metadata.num_rows}")
    assert pf.metadata.num_rows == md["rows"]


if __name__ == "__main__":
    main()
