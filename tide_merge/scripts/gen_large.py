"""生成大规模样例 CSV(放在 tests 之外的脚本目录,数据写到独立目录)。

用法: python scripts/gen_large.py <输出目录> <行数(每侧)>
数据按 (station, utc_second) 升序,同测点每秒一行。
旧档: code 偶数为实测、-9000 为缺测;比例 0.5、零点 1000。
新档: 故意偏移一秒制造全外连接;比例 0.25、零点 100;缺测码 -9999。
"""
import os
import sys


def main(out_dir: str, n: int) -> None:
    os.makedirs(out_dir, exist_ok=True)
    stations = ["STA01", "STA02", "STA03", "STA04"]
    per = n // len(stations)
    old_path = os.path.join(out_dir, "big_old.csv")
    new_path = os.path.join(out_dir, "big_new.csv")
    with open(old_path, "w", encoding="utf-8") as fo, \
         open(new_path, "w", encoding="utf-8") as fn:
        fo.write("station,utc_second,code\n")
        fn.write("station,utc_second,code\n")
        for st in stations:
            base = 1_700_000_000
            for i in range(per):
                sec = base + i
                code = -9000 if i % 1000 == 0 else 100 + 2 * (i % 500)
                fo.write(f"{st},{sec},{code}\n")
                # 新档整体晚 1 秒,与旧档形成大量仅一侧存在的行
                code2 = -9999 if i % 777 == 0 else 200 + 4 * (i % 300)
                fn.write(f"{st},{sec + 1},{code2}\n")
    print(old_path, os.path.getsize(old_path))
    print(new_path, os.path.getsize(new_path))


if __name__ == "__main__":
    main(sys.argv[1], int(sys.argv[2]))
