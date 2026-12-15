# 组员 B 的 Spark 与三引擎实验验收

[交接记录](交接记录.md)按北京时间列出 H1–H4 的交付人、接收方、证据路径、实际完成时间和未解除的阻塞点。[PR #9](https://github.com/Anran-code/ETL_Final_Project/pull/9) 已于 2026-12-13 22:35:57 创建，22:35:58 请求 owner 审阅。首轮 [CI](https://github.com/Anran-code/ETL_Final_Project/actions/runs/49122416196) 于 22:39:19 通过。

唐荣炜（2452075）于 2026-12-13 完成单机双 worker 人工样本验收。**人工样本通过，正式快照与多机环境待验收。** 代码版本为 `9b4f59b`，基于 `db3a719`。本次运行的快照为 `fixture-MqVsZc2Z`，Schema 为 `v1.1`，规则为 `snap-imdb-v3`。来源 [manifest](evidence/b-standalone/manifest.json) 的 SHA-256 为 `e21c184f6038d3547bccd95c56928e12e62b6715bfe32bc2b0d479806c764cab`。

## H1　输入与装载

按[运行说明](03-组员B-Spark仓库与性能测试.md)在 Docker Desktop 的 Linux 容器中运行。Spark / PySpark 3.5.5 使用 Java 11.0.26、Python 3.11.18、Hadoop 3.3.4、UTC、内存目录及共享卷上的 `file:///`。一个 master、两个 worker 和一个 client driver 共用一台物理机。每个 executor 为 1 核、768 MiB 堆，shuffle 分区数为 2。两份三引擎回执的环境探针均得到 8 行、校验和 28、UTC 日期 2020-12-31。

13 个 JSONL 文件的字节哈希和行数均与清单一致。Spark 拒收 0 行，重放同一输入时复用首次发布的回执。三套引擎装载计数逐项相同。

| 实体 | 行数 | 实体 | 行数 | 实体 | 行数 |
| --- | ---: | --- | ---: | --- | ---: |
| movie | 2 | version | 3 | source_item | 6 |
| person | 4 | credit | 7 | genre | 2 |
| movie_genre | 3 | user | 3 | review | 3 |
| source_record | 7 | lineage_event | 23 | lineage_link | 33 |
| batch | 1 | | | | |

[Spark Parquet 清单](evidence/b-standalone/spark-load.json) · [PostgreSQL 16.15 回执](evidence/b-standalone/relational-load.json) · [Neo4j 5.26.0 回执](evidence/b-standalone/graph-load.json)

## H2　查询与页面

输入 7 条原始记录，保留 3 条，非电影、未知、重复、无效各 1 条。作品 m1 和 m2 的均分均为 4，与[人工预期](../tests/fixtures/integration/expected.json)一致。由 JSONL 生成的 [20 项独立答案](evidence/b-standalone/answers.json)与[手工用例](../tests/fixtures/integration/query_cases.json)逐项相同。[答案来源回执](evidence/b-standalone/reference.json)

Spark 使用 `spark.query.SparkAdapter` 接入。A 已在独立的人工快照上完成三引擎 HTTP 20/20 核对及浏览器检查，见 [A 的接收记录](验收-组员A.md)。本轮性能实验从适配器提交查询计时，截止到规定结果全部返回，网页渲染和应用启动不计入查询时间。

## H3　原始记录与差异

每套布局执行 20 个用例 × 3 个引擎 ×（1 次预热 + 5 次测量）。上限 100，实际每个用例 1–3 行。重新计算每个完整答案的结果指纹，与 720 条记录的行数、指纹及来源逐条相符。失败、超时、答案差异和缺失轮次均为 0。B04 对 Q09、Q10、Q14、Q15、Q16 的两种布局另做了 10 次完整核对，全部通过。

| Spark 应用 | 应用 ID 末四位 | executor 0 成功任务 | executor 1 成功任务 |
| --- | --- | ---: | ---: |
| 装载 | 0004 | 53 | 49 |
| 布局对照 | 0005 | 132 | 126 |
| 三引擎基线 | 0006 | 293 | 252 |
| 三引擎物化 | 0007 | 206 | 215 |

[事件日志摘要](evidence/b-standalone/workers.json)按应用统计，两个 executor 分属不同 worker 容器。校验器分别匹配两份实验回执中的应用 ID。缺少任意一份对应日志即失败。复跑时使用新的快照名，避免向仍在运行的数据库发布同名但哈希不同的快照。这两项复跑修正在 `9b4f59b` 中验证。[基线原始记录](evidence/b-standalone/baseline.json) · [物化原始记录](evidence/b-standalone/materialized.json) · [布局与计划](evidence/b-standalone/layouts.json)

另在独立的 PostgreSQL、Neo4j 和 Spark 本地测试环境执行 `python scripts/ci_tests.py`，124 项通过，无跳过、错误、失败或缺失必测项。[严格回归回执](evidence/b-standalone/regression.json)

## H4　汇总与答辩

- A 可将 `APP_BENCHMARK_REPORT` 指向以上任一份三引擎原始记录。已用页面的 `app.history.read_history` 分别读入两份记录，120 组各有 5 个样本，所有中位数与 B07 汇总相符。组长可引用[技术报告](11-Spark仓库与数据治理报告.md)、[逐项统计](evidence/b-standalone/summary.json)及[耗时图](evidence/b-standalone/latency.svg)。
- [B 的三页答辩稿及逐页备注](组员B-答辩.pptx)包含现场演示命令。演示按文档 03 的 B02、B04 在 `local[2]` 准备 `fixture-v1`。Q09 默认筛选均分严格大于 3 的作品，两种布局都应依次返回 `m1, 4, 2` 和 `m2, 4, 1`。追加 `--limit 1` 后只保留 m1 且 `truncated=true`。现场耗时与双 worker 实验分开说明。

## 2026-12-15　正式回执离线核对

22:53:48 完成[回执核对](evidence/b-handoff-review.json)。A 和 C 的装载回执均指向同一份 `snap-full-v4`，13 项计数与冻结清单一致。下表按共同契约补齐默认参数后比较。A 的正式参数与 B 的 `real_requests()` 一致。这里使用 C 在 12 月 10 日归档的完整答案检查，未使用早期页面展示记录。

| Q 编号 | 结果及处理 |
| --- | --- |
| Q05–Q08、Q10、Q13、Q17–Q20 | 10 项完整结果行数与指纹均一致。正式三引擎联调时仍须核对 Spark 结果和规定行序 |
| Q01–Q04 | A/B 未限制日期。C 对 Q01 指定年份 1800 至 2100（不含上界），Q02、Q03 指定 2001 年，Q04 指定时间段与星期一 |
| Q11、Q12、Q14、Q15 | A/B 的 `top_k=20`，C 的有效默认值为 100。不同排名范围不能直接比较 |
| Q16 | A/B 使用 2000–2012 年（不含上界）及类别、导演、演员和评分条件。C 使用 2001–2011 年（不含上界）及相同演员 |
| Q09 | 参数相同，均为 12,789 行，指纹不同。两端均通过各自的独立答案检查，精确指纹不带浮点容差。待逐行复核，暂不判定差异原因 |

22:55:51 用[冻结的人工样本](evidence/b-handoff-manifest.json)验证[装载](evidence/b-handoff-load.json)。22:56:42 完成[严格回归](evidence/b-handoff-regression.json)，129 项通过，无跳过。覆盖清单字节不一致时拒绝装载、仓库回执保护和离线核对。运行方式见[文档 03](03-组员B-Spark仓库与性能测试.md)。

## 等小组同步后继续

[正式清单](evidence/snap-full-v4-manifest.json)的 SHA-256 为 `b1571067dbc5cc71a1865b7a140fbc1ed736d1790dfda5b77cc4378b50ad52d3`。本机缺少 `snap-full-v4` 的 13 个 JSONL。收到冻结目录后先验证字节哈希、行数和正式集群的共享挂载，再发布 Spark 快照。待 A/C 同步正式连接、布局、参数及资源配置后，核对 Q01–Q20、哈利波特溯源与三库性能，更新页面和最终报告。正式数据按[组长交接要求](10-组长交接与验收清单.md)在组内传递。
