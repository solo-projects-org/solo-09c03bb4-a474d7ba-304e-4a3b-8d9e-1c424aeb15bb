# 港区换装点水位合档与回单算法核对（Flask + PyArrow）

换装点验潮仪更换后，供旧复核软件对照新旧两套水位的小服务，包含两块能力：

1. **合档**：网页上传两份**按测点、UTC 秒升序**的读数码 CSV，各自填写缺测码、
   比例、零点，流式合成一份 Parquet，新旧水位各占一列，按 `(station, utc_second)`
   全外连接对齐（任一侧有该行即保留）；
2. **回单算法核对**：用合档 Parquet 作对照档，检验旧复核软件回单（差值 CSV）
   用了四种口径中的哪一种，给出能重现整份回单的全部口径，以及被排除口径的
   第一处多算/漏算/错算。

## 数据约定

### 输入 CSV

两份文件表头均固定为（兼容 UTF-8 BOM）：

```
station,utc_second,code
```

- 按 `station`、`utc_second` 升序，同一测点每秒最多一行，重复或乱序即报错；
- `utc_second`、`code` 为 64 位整数，`station` 为字符串，字段不允许为空。

### 换算与整数类型

- 实测水位（毫米）= `code × scale + zero`，用 Decimal 精确计算，
  **结果必须精确等于整数**，否则整次合档报错；
- 缺测码所在行映射为「报缺」，不参与换算；
- 两列统一选用装得下全部实测水位的**最窄有符号整数类型**（`int16` 或
  `int32`），两个最负值保留为状态码，实测值不得占用：

| 类型 | 未报（该侧无此行） | 报缺（该行存在但缺测） | 实测可用区间 |
|---|---|---|---|
| int16 | -32768 | -32767 | -32766 ~ 32767 |
| int32 | -2147483648 | -2147483647 | -2147483646 ~ 2147483646 |

### 输出 Parquet

列：`station(string)`、`utc_second(int64)`、`old_level`、`new_level`
（类型两列一致，Snappy 压缩），按 `(station, utc_second)` 有序。
同时写出 `*.meta.json` 元数据（行数、类型、保留码、两侧统计）。

### 失败语义与内存策略

- 任何解析/换算/超范围/写出错误都中止本次合档；结果先写临时文件再
  `os.replace` 原子替换，**失败时上次成功的完整文件保持不变、仍可下载**；
- 上传：Werkzeug 大请求自动落盘，应用分块（1 MiB）复制，不整档入内存；
- 合档：两遍流式扫描（PyArrow 1 MiB 块读取，5 万行/批写入），归并只缓存
  两侧各一行；
- 下载：`send_file` 分块发送，不整档入内存。

## 启动（Docker Compose）

```bash
cd tide_merge
docker compose up --build
# 浏览器打开 http://localhost:8080
```

结果持久化在命名卷 `tide-data`（容器内 `/data`），容器重建后上次文件仍在。
环境变量：`TIDE_MAX_CONTENT_MB`（单次请求上限，默认 512）、
`TIDE_SECRET_KEY`（生产环境请修改）、`TIDE_DATA_DIR`（结果目录）。

网页操作：

1. 上传新旧 CSV，分别填缺测码/比例/零点，点「上传并合档」；
2. 合档成功后在第 2 区下载 `water_levels.parquet`，该区同时给出对照档内容
   SHA-256（回单核对时要填）；
3. 也可直接点「用样例合档」→「下载样例 Parquet」体验完整流程
   （样例参数已在页面注明）。

## 回单算法核对

旧复核软件算出的水位差可疑时，用本服务查清它采用的算法。

### 回单约定

回单 CSV 表头固定为（兼容 UTF-8 BOM）：

```
station,utc_second,diff
```

- 按 `station`、`utc_second` 升序，同一测点每秒最多一行，重复或乱序即报错；
- `diff = 新水位 − 旧水位`，单位毫米，整数；软件没算的秒位不列。

### 四种口径（2 × 2）

| 行口径 ＼ 减法口径 | 精确相减 | 按原列位宽有符号回绕 |
|---|---|---|
| 跳过任一侧未报或报缺 | `skip_exact` | `skip_wrap` |
| 把保留码当实测 | `keep_exact` | `keep_wrap` |

- **跳过缺失**：任一侧为未报（无此行）或报缺（缺测码）的秒位不列入回单；
- **保留码当实测**：未报/报缺分别以对照档两个保留码数值参与相减；
- **有符号回绕**：相减结果按水位列原位宽回绕——int16 按模 65536、
  int32 按模 2^32 取有符号值（如 int16 下 `-32769 → 32767`）。

### 核对与溯源规则

- 页面第 2 区给出对照档内容 **SHA-256**；核对表单必填该摘要，
  **摘要不符即提示「按现档重跑回单」**，不出核对结论；留空则不校验、
  结果按现档摘要标注；
- 核对前后各取一次文件指纹（设备/ inode /大小/ mtime），**期间换档则把
  结果标为旧档**；
- 输出：**能重现整份回单的全部口径**（可能不止一种），以及每种被排除口径
  的第一处**多算/漏算/错算**，含测点、UTC 秒与两侧原值（实测值或保留码）；
- 全程分块/流式读取（哈希 1 MiB 块、Parquet 5 万行/批、回单按行流），
  四个口径共享一份对照档流、各持一个单行回单预读器，内存 O(1)
  （不含 PyArrow 批次缓冲）；
- **读档或解析失败时只提示「读档或解析失败，未出诊断」，不泄露内部错误。**

### 可试的回单

页面第 4 区「生成样例对照档」→「下载样例回单 CSV」即可试跑。样例刻意覆盖
未报、报缺与 16 位回绕，四种口径互不相同；随附的样例回单唯一命中
`skip_exact`（跳过缺失 + 精确相减）。

## 本地开发与自测

```bash
python3 -m virtualenv .venv          # 或 python3 -m venv
.venv/bin/pip install -r requirements.txt pytest
.venv/bin/python -m pytest tests -q  # 41 项测试
```

大文件实测脚本（不随镜像打包）：

```bash
.venv/bin/python scripts/gen_large.py /tmp/tide-big 15000000
.venv/bin/python scripts/run_large.py /tmp/tide-big/big_old.csv \
    /tmp/tide-big/big_new.csv /tmp/tide-big/out.parquet
.venv/bin/python scripts/verify_large.py /tmp/tide-big/out.parquet
```

## 目录结构

```
tide_merge/
├── app/
│   ├── __init__.py
│   ├── merge.py            # 流式合档核心(参数校验/两遍扫描/原子发布)
│   ├── audit.py            # 回单四口径核对(SHA-256/换档检测/流式归并)
│   ├── web.py              # Flask 路由(上传/合档/样例/回单核对/下载)
│   └── templates/index.html
├── samples/
│   ├── old_readings.csv, new_readings.csv     # 合档样例
│   ├── audit_old.csv, audit_new.csv           # 核对样例两侧读数码
│   └── sample_receipt.csv                     # 可试的样例回单(命中 skip_exact)
├── tests/
│   ├── test_merge.py, test_web.py             # 合档核心 + Flask 端到端
│   ├── test_audit.py, test_audit_web.py       # 核对核心 + Flask 端到端
├── scripts/
├── Dockerfile
├── docker-compose.yml
└── requirements.txt
```
