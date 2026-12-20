# ETL 运行说明

使用 Python 3.11 或 3.12。从本目录执行命令，保留解压后五个目录的相对位置。

## 离线检查

无需联网或配置数据库。使用 7 条人工输入和小型商品目录生成 13 张表，测试程序会核对 97 行及其血缘。输入、预期结果和测试代码均随设计说明提供。

```sh
python -B ../02_数据存储设计说明/数据表测试用例/check_tables.py
```

## 从原始来源生成新快照

`数据来源.json` 保存原实验的下载地址、获取时间、字节数和 SHA-256。完整运行会下载大型输入，请遵循各数据源使用条件，预留充足空间，每批次使用新的数据目录和快照名。

```sh
python -m etl.run --data data --snapshot-id snap-repro-v1
python -m etl.audit data/snapshots/snap-repro-v1 --output data/reports/recheck.json
```

1. `etl/download.py` 获取 SNAP 评论、两版 Amazon 商品目录及 IMDb 的四份 TSV。配置和执行顺序见 `etl/run.py`。
2. `etl/catalog.py` 按 ASIN 查商品，按规范化片名和可用年份匹配作品。`etl/series.py`、`etl/enrich.py` 读取 `contracts/` 中的系列映射及核实记录。
3. `etl/pipeline.py` 解析、校验并去重，将有效电影、非电影、待判定、重复及异常分开记录，保留输入定位和处理事件。
4. `etl/audit.py` 校验清单、引用、行数及分类。快照目录中含 `manifest.json` 和 13 份 JSONL，审计结果位于 `data/reports/`。

三库装载器与查询程序共用数据库驱动和数据模型，位于目录 03 的 `relational/load.py`、`spark/load.py` 和 `graph/importer.py`。进入目录 03 后按《运行说明》操作。外部文件会更新，重建数据时请使用自己的快照 ID、清单和参考答案。
