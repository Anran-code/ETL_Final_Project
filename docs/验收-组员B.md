# 组员 B 的 Spark 与三引擎实验验收

本页保留模块实验的原始结论。全组正式快照的复测进度和证据以[交接记录](交接记录.md)和[正式联测与复现](17-正式联测与复现.md)为准。

[交接记录](交接记录.md)按北京时间列出 H1–H4 的交付人、接收方、证据路径、实际完成时间和未解除的阻塞点。[PR #9](https://github.com/Anran-code/ETL_Final_Project/pull/9) 已于 2026-12-13 22:35:57 创建，22:35:58 请求 owner 审阅。首轮 [CI](https://github.com/Anran-code/ETL_Final_Project/actions/runs/49122416196) 于 22:39:19 通过。

**2026-12-19 更新**　组员 B 唐荣炜（2452075）已在单机 `local[2]` 接收并装载正式快照 [snap-full-v4](evidence/b-snap-full-v4/received.json)。[13 表回执](evidence/b-snap-full-v4/spark-load.json)与交接结论见文末。正式多机和三库联合验收尚待同步。

2026-12-13 的单机双 worker 人工样本使用代码 `9b4f59b`，基于 `db3a719`。当次快照为 `fixture-MqVsZc2Z`，Schema 为 `v1.1`，规则为 `snap-imdb-v3`。来源 [manifest](evidence/b-standalone/manifest.json) 的 SHA-256 为 `e21c184f6038d3547bccd95c56928e12e62b6715bfe32bc2b0d479806c764cab`。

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
- 12 月 13 日的人工演示使用 `fixture-v1`。Q09 默认筛选均分严格大于 3 的作品，依次返回 `m1, 4, 2` 和 `m2, 4, 1`。12 月 19 日的[新版答辩稿](组员B-答辩.pptx)改用正式快照，演示步骤与实测结果见文末。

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

## 2026-12-18　Q09 复核与三引擎完整答案演练

### 正式回执能证明什么

00:33:36 完成 [Q09 专项复核](evidence/b-handoff-score-review.json)。[A03](evidence/a03-full-baseline.json) 与 [A04](evidence/a04-full-baseline.json) 关联的独立答案文件相同。A04 和 [C 的完整核对](evidence/member-c-integration-benchmark.json)关联的 **Q09 单项答案** SHA-256 均为 `c3c1fa498a7ca996489a098efb613904a3c553a33ffa483cbe204e6df2b609a5`。其余查询含不同参数，不能直接比较整个答案文件的哈希。

两端各 12,789 行均通过同一项参考答案检查。[当时的比较器](https://github.com/Anran-code/ETL_Final_Project/blob/441feab/benchmarks/results.py)会对 Q09 排序，精确比较列、作品 ID、评论数、覆盖信息和截断标志，只有 `average_score` 允许绝对误差 `1e-6`。因此历史指纹差异可定位到均分。两端各自通过只能推出两端误差至多为 `2e-6`，仍需逐行实测能否满足 `1e-6`。

A 归档的前 20 行中，按整数评分和评论数反推参考均分，有 7 行末位不同，最大绝对差为 `4.44e-15`。例如 `tt0003740` 的归档均分为 4.71428571428571，按 33 除以 7 得 4.714285714285714。这个样本无法确定具体驱动设置、全量差异行数或 A 与 C 之间的最大误差。[C 修复后的单独复查](evidence/member-c-score-review-results.json)也只反映当次结果。

### 人工样本实测

00:28:43 导出[候选请求](evidence/b-handoff-requests.json)，前 20 组沿用 A/B 的请求，后 9 组保留 C 的其他参数。00:35:26 提交的 `ae1cdd3` 增加 `--verify-full`。该模式与计时分开，每个引擎按独立答案行数加一请求，检查来源、列、行序、行数、覆盖信息和截断标志。对带均分的答案，另按行计算三对引擎间的差值，超出容差则判失败。

[首轮验收](https://github.com/Anran-code/ETL_Final_Project/tree/1752fe8722fe02aeaaade92e9f10f23c4545dad5/docs/evidence/b-full-check)于 00:36:38 通过。随后发现某端分数相对独立答案超差时只报告第一处差异。00:53:33 提交修复 `a446758`。[新增回归测试](../tests/test_three_engine_benchmark.py)模拟图库 1,001 行均分各偏高 `2e-6`，两组涉及图库的配对均记录 1,001 行超差，用例仍判失败。若最后一行评论数也不同，整项拒绝配对。

下表为修复版复跑结果。快照 [fixture-KICXZhGP](evidence/b-full-check/manifest.json) 使用 Schema `v1.1`。[评分样本](../spark/standalone/score_fixture.py)使 m1 的均分为 33/7，m2 为 21/7。14 条有效评论中，Q09 仅返回 m1，验证了均分严格大于 3 的边界。运行环境为单机 Docker、Spark 3.5.5 双 worker、PostgreSQL 16.15 和 Neo4j 5.26.0。

| 北京时间 | 核对内容 | 结果 |
| --- | --- | --- |
| 00:53:29、00:53:40 | [关系库](evidence/b-full-check/relational-load.json)、[图库](evidence/b-full-check/graph-load.json)、[Spark](evidence/b-full-check/spark-load.json) 和[物化汇总](evidence/b-full-check/aggregate.json) | 三库清单哈希相同，13 项装载计数正确，物化汇总校验通过 |
| 00:54:04、00:54:31 | [基线](evidence/b-full-check/baseline.json)和[物化](evidence/b-full-check/materialized.json)逐项对照[独立答案](evidence/b-full-check/answers.json)与[来源回执](evidence/b-full-check/reference.json) | 各 87 次，合计 174 次有序结果指纹均相符。Q09 任意两端均分最大绝对差为 0 |
| 00:54:31 | [双 worker 事件记录](evidence/b-full-check/workers.json) | 依次为装载、物化、基线、物化后核对。两个 worker 的成功任务数分别为 52/50、12/5、68/65、55/50 |
| 00:55:40 | [严格回归](evidence/b-full-check/regression.json) | 142 项测试通过，无跳过。另见[交接记录](交接记录.md)中 00:40:21 完成的首轮默认计时回归，共 720 次执行 |

每套布局共 29 组请求、31 行独立答案。A/B 的 Q05、Q16、Q18–Q20 和追加的 Q02–Q04、Q16 共 9 组预期为空。这些用例检查了空结果契约，Q16 没有可配对的均分行。正式查询参数、哈利波特相关结果和多机性能均待组内联调。

## 2026-12-19　正式快照接收与单机装载

北京时间 00:14:57 同步到 `main` 的 `4d2beb2`。交接 ZIP 共 1,339,410,750 字节，SHA-256 为 `c97f65cc7f386e62f9a83c919f60b72c9aa63c7a41dc0fbc33f49b8864973e91`。解压后只有 13 个 JSONL 和一份 manifest，共 7,954,995,084 字节。清单与[正式冻结清单](evidence/snap-full-v4-manifest.json)逐字节相同，SHA-256 为 `b1571067dbc5cc71a1865b7a140fbc1ed736d1790dfda5b77cc4378b50ad52d3`。

00:16:28 [接收审计](evidence/b-snap-full-v4/received.json)通过，13 份文件的 SHA-256、行数及语义检查均通过，本地审计报告与[组长归档](evidence/snap-full-v4-audit.json)的 JSON 内容相同。项目盘空间不足，快照和 Spark 仓库使用本机另一块磁盘，通过 `data/snapshots`、`data/spark` 目录联接访问。正式数据按[组长交接要求](10-组长交接与验收清单.md)仅在组内传递。

00:17:09 [环境探针](evidence/b-snap-full-v4/environment.json)确认 Linux 容器、Spark 3.5.5、Java 11.0.26、Python 3.11.18、UTC、`local[2]`，4 GiB driver 堆，64 个 shuffle 分区，1 台主机。00:32:15 装载程序记下 `loaded_at`，00:32:29 写完[装载回执](evidence/b-snap-full-v4/spark-load.json)。13 张表回读行数与清单逐项相等，主键、引用关系和批次身份校验通过，拒收 0 行。

| 实体 | 清单与 Spark 行数 | Parquet 文件 | 字节 |
| --- | ---: | ---: | ---: |
| movie | 15,961 | 2 | 1,006,467 |
| version | 17,752 | 1 | 356,261 |
| source_item | 253,059 | 2 | 9,678,783 |
| person | 85,137 | 2 | 1,634,850 |
| credit | 155,568 | 2 | 1,083,431 |
| genre | 25 | 1 | 1,211 |
| movie_genre | 34,388 | 1 | 179,147 |
| user | 197,898 | 2 | 5,910,161 |
| review | 466,228 | 5 | 335,034,809 |
| source_record | 7,911,684 | 26 | 780,038,376 |
| lineage_event | 8,666,475 | 18 | 236,681,521 |
| lineage_link | 9,168,207 | 11 | 430,670,443 |
| batch | 1 | 1 | 2,313 |
| **跨表合计** | **26,972,383** | **74** | **1,802,277,773** |

00:32:41 [物化汇总](evidence/b-snap-full-v4/aggregate.json)覆盖 15,961 部作品和 466,228 条有效评论。00:33:25 在容器外重新读取基线 74 个文件和汇总 1 个文件，它们的路径、长度和 SHA-256 均与对应回执相符。

### 独立答案与历史引擎输出

00:18:12 从正式 JSONL 生成[独立答案回执](evidence/b-snap-full-v4/reference.json)，29 组请求共 28,036 行。只有 C 的 Q04 候选请求预期为空。00:27:26 [跨库历史复核](evidence/b-snap-full-v4/archived-checks.json)通过。从 29 组中分别恢复 A、C 的参数与原顺序，两份各 20 项的参考答案文件均精确复现了历史文件哈希。

- C 的 20 项规范化完整结果均与参考值相符。A 的 18 项直接匹配，Q09 和 Q16 将均分按 15 位有效数字表示后，有序行和规范化结果两种哈希均匹配。该检验无法确定数据库或驱动的实际设置。
- Q09 同时核对了 A 的完整有序结果和 C 修复后的完整有序行哈希。按两份哈希验证过的数值计算，12,789 行中 6,018 行均分末位不同，最大绝对差为 `5.329070518200751e-15`，超过 `1e-6` 的有 0 行。这是离线历史复核，实时联测仍需在同一轮记录三个引擎对的结果。
- Q17 按来源分类得到 23,574 个非电影来源、295,906 条关联原始记录、211,733 个未知来源、7,149,261 条关联原始记录。ETL 最终处置数包含进一步判断，应分开报告。
- Q18–Q20 与系列名单、审计报告和 [C 的首部作品详情](evidence/member-c-full-harry-potter-detail.json)吻合。8 部作品有 14 个发行条目、14 个来源和 5,693 条有效评论。已抓取来源页为 0。首部作品 `tt0241527` 的 2 条来源转版本事件以及 4 条原始记录的输入文件、行定位及处置状态均核实。

### Spark 完整查询与专项测量

00:34:19 完成[两种布局的完整核对](evidence/b-snap-full-v4/spark-full.json)。程序 `779d641` 对每个请求按参考行数加一调用，每种布局 29 次。58 次检查的来源、列、有序行、覆盖范围、截断状态和完整结果 SHA-256 均与独立答案相符。Q09 的 12,789 行与两组 Q16 的 2 行、9 行在两种布局间均分最大绝对差均为 0。空结果仅有追加的 Q04。

00:35:17 完成[专项核对和物理计划](evidence/b-snap-full-v4/layouts.json)。五类受影响查询共有 8 组参数，16 次完整核对通过。Q09 和两组 Q14 分别在每种布局预热 1 次后交替测量 5 轮，计时返回上限 100。中位耗时和开销分析见[报告 11](11-Spark仓库与数据治理报告.md)。Q09 的计时只包括前 100 行，完整性结论取自计时前的单独检查。

00:40:31 另一个独立会话完成[29 组轮换测量](evidence/b-snap-full-v4/timing.json)。每种布局、每组用例取得 5 个有效样本，合计 290 次测量和 58 次预热。[汇总](evidence/b-snap-full-v4/summary.json)绑定原始记录的 SHA-256。[图表](evidence/b-snap-full-v4/latency.svg)标注中位数和范围。00:43:05 [最终回归](evidence/b-snap-full-v4/regression.json)通过 147 项，零跳过。

### 2026-12-19　B 端独立补验

| 范围 | 完成时间（北京时间） | 结果及证据 |
| --- | --- | --- |
| B02 重复装载 | 01:37:35 | [复跑记录](evidence/b-acceptance/replay.json)显示两次装载返回的回执逐字节相同。保留原装载时间，重新核实 74 个基线文件的长度与哈希。重复使用现有物化汇总也通过校验 |
| B01/B03 双 worker | 01:35:00 | [完整核对](evidence/b-acceptance/spark-full.json)覆盖同一 29 组候选请求，两套布局均通过。两个容器合计完成 413 个查询任务。[任务证据](evidence/b-acceptance/workers.json)中的容器地址已替换为别名 |
| H2/H4 接口交接 | 01:32:50、01:33:23 | [基线](evidence/b-acceptance/http-baseline.json)和[物化](evidence/b-acceptance/http-materialized.json)分别通过 29 次有效请求及非法参数检查，历史统计的 58 组中位数与 5 次采样数均相符 |
| B05 首次调用 | 01:39:18、01:39:29 | 分别启动[基线](evidence/b-acceptance/first-baseline.json)与[物化](evidence/b-acceptance/first-materialized.json)会话，记录首次调用及其后 5 轮。启动时间、计时边界和数据见[报告 11](11-Spark仓库与数据治理报告.md) |
| B08 答辩 | 01:30:31、01:36:08 | [三页答辩稿及讲稿](组员B-答辩.pptx)使用正式快照实测。汇总复用、两次查询、完整核对共 4 条命令已实跑。[演示记录](evidence/b-acceptance/demo.json) |
| 严格回归 | 01:41:36 | [本地回归](evidence/b-acceptance/regression.json)通过 151 项，0 跳过 |

**交给 A 的使用说明**　[原始计时文件](evidence/b-snap-full-v4/timing.json)可供 `APP_BENCHMARK_REPORT` 读取。两种目标均为 Spark，返回上限为 100。通过 FastAPI TestClient 验证了配置、业务查询和历史统计三个 HTTP 接口。Q09、Q10 正确返回前 100 行并标记截断，C 参数的 Q04 成功返回空集。关系库和图库未配置，均返回明确错误且没有成功耗时，比较状态为 `insufficient`。该结果供 B 端交接，A 的实际部署与三库签收仍待联测。

**现场演示**　按[文档 03](03-组员B-Spark仓库与性能测试.md)执行 Q09，临时设置 `--limit 2`。两种布局均显示前两部作品，`row_count=2` 且 `truncated=true`。第二部作品均分为 33/7，投影片显示六位小数。[完整检查](evidence/b-acceptance/q09-demo-full.json)另取回全部 12,789 行，均分最大绝对差及超差行数均为 0。

### 2026-12-20　B06/B07 计时前完整核对

12 月 19 日 19:22:31，owner Anran-code 批准 [PR #11](https://github.com/Anran-code/ETL_Final_Project/pull/11)，19:22:34 合并。次日在本机三库使用人工样本验证计时流程。新增的 [6 项回归测试](../tests/test_three_engine_benchmark.py)与原有测试共 [157 项通过](evidence/b-verified-timing/regression.json)，零跳过。

按[文档 03 的 B06 命令](03-组员B-Spark仓库与性能测试.md)省略 `--query-id Q09`，选中 Q01–Q20。保留 `--limit 1`。在[基线](evidence/b-verified-timing/baseline.json)与[物化](evidence/b-verified-timing/materialized.json)中，`full_verification` 各记录 60 次完整核对。Q09 在核对时每库返回 2 行，计时时只返回 1 行。两次实验共 120 次预热、600 次测量，[B07 汇总](evidence/b-verified-timing/summary.json)只使用测量轮次。每套布局都在同一批连接上先核对后测量，保留系统缓存。

[反向验证](evidence/b-verified-timing/negative.json)仅替换人工答案副本中 Q09 第二行的评论数，另存并重算副本的 SHA-256。选择 Q01 和 Q09，测量上限仍为 1。即使错误落在限量结果之外，三库也都能检出。Q01 一同停止计时，输出仅有核对诊断。此项预期失败，正式快照与原始答案均未改动。

### 等小组同步后继续

正式快照接收和单机 Spark 功能验收已经完成。多机实验仍缺 master、各节点核数与内存分配、driver 和 executor 共用的可读写绝对路径。A、C 需交接实际连接和布局，统一 Q01–Q04、Q11、Q12、Q14–Q16 的参数及返回上限。随后在同一轮核验三库、记录 Q09 的三组成对差异，再测量和更新联合报告。详见[待协调事项](交接记录.md)。
