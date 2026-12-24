# Amazon 电影评论的存储、查询与溯源

项目从 SNAP 的电影与电视评论中识别电影，将同一份快照分别装入 PostgreSQL、Spark SQL / Parquet 和 Neo4j。统一页面支持 16 项业务查询和 4 项溯源查询，可查看三库结果、耗时及来源。正式快照保留 466,228 条电影评论，覆盖 15,961 部作品。待判定输入单独保留，统计范围限于已识别作品。

## 提交内容

| 教学要求 | 阅读和运行入口 |
| --- | --- |
| ETL 脚本 | [下载与清洗](etl/run.py)、[转换规则](etl/pipeline.py)、[快照审计](etl/audit.py)、[来源回执](docs/evidence/source_receipts.json) |
| 存储设计与测试 | [设计说明 PDF](docs/数据存储设计说明.pdf) · [LaTeX](docs/16-数据存储设计说明.tex) · [DDL](relational/schema.sql) · [Spark Schema](spark/snapshot_schema.py) · [图导入](graph/importer.py) · [测试与样本](tests/) |
| 查询和统计程序 | [查询契约](contracts/queries.json) · [关系查询](relational/query_sql.py) · [Spark SQL](spark/query_sql.py) · [Cypher](graph/queries.py) · [应用](app/) · [性能测试](benchmarks/) |
| 项目报告 | [报告 PDF](docs/项目报告.pdf) · [LaTeX](docs/15-项目报告.tex) · [正式联合实验](docs/evidence/joint/) |
| 五分钟答辩 | [全组答辩 PPT](docs/全组答辩.pptx)共八页，含六页正文。PowerPoint 演讲者视图中前七页为单人讲稿，末页列出可能的提问与回答。四名成员各占 25%。 |

## 生成课程提交包

在仓库根目录运行 `python -B scripts/submission/build.py data/课程提交.zip`，输出文件需使用未占用的名称。打包程序只选取五项课程材料及其运行依赖。设计说明和项目报告仅打包 PDF，LaTeX 源码保留在仓库的 `docs/` 目录。[交付清单与校验记录](docs/evidence/joint/course-package.json)列出各目录的文件数。

解压后保留五个相邻目录。进入目录 02，使用 `python -B 数据表测试用例/check_tables.py` 离线复核 13 张表。进入目录 03，按[查询和统计程序说明](scripts/submission/queries.md)复核独立答案和三库统计。下载及清洗步骤见[ETL 说明](scripts/submission/etl.md)。

## 如何复现

- [正式联测与复现](docs/17-正式联测与复现.md)列出环境、装载、独立答案、计时和页面核验命令。[图仓库离线导入](docs/18-图仓库离线导入.md)及[关系库批量装载](docs/19-关系库批量装载.md)补充正式装载细节。
- 正式联测使用 `snap-full-v4`。[冻结清单](docs/evidence/snap-full-v4-manifest.json)是三库对账依据。提交包不含原始数据、快照、数据库文件或凭据。重新下载后请生成新的快照 ID，保留新旧来源的区别。
- 无正式数据时可用[集成样本](tests/fixtures/integration/)和[自动化工作流](.github/workflows/etl-spark.yml)核验程序。小样本的数据和性能与正式联测分开记录。
- 两份文档在 `docs/` 下使用 XeLaTeX 各编译两次即可，发布的 PDF 使用中文标题作为文件名。设计图和表格均在对应的 TeX 源码内。

[分工与学号](docs/项目分工.md) · [交接时间、证据和限制](docs/交接记录.md) · [文档索引](docs/README.md)
