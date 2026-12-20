# 第三部分任务书：Spark 仓库与性能测试

负责人：组员 B 唐荣炜（学号：2452075）。关联：[共同契约](05-统一数据与查询接口.md)、[验收计划](06-联调验收与提交计划.md)。

## 1. 需求与职责边界

使用 Spark/SparkSQL 在文件型数据仓库执行课程查询，证明模型、分区和查询策略如何影响实际性能，并建立三种存储共用的实验流程。

本模块不是简单把 CSV 放入文件夹：应给出 Schema、存储布局、计算入口、资源配置、查询实现和优化依据。Hive 可用于元数据管理，实际文件系统及 Spark 部署模式必须记录。先验证样本；课程需要的分布式部署必须在最终环境中落实，若资源不足应尽早由组长协调，不将本地模式包装成集群。

B 负责测试框架与汇总；A/C 分别负责本引擎查询、优化与故障修复。结果正确性未通过的查询，不纳入“最快系统”结论。

### B01 环境验证

在仓库根目录用 Python 3.10 或 3.11、JDK 11 或 17 和 Spark 3.5.5 运行以下命令。使用独立 Python 环境时，先设置 `JAVA_HOME` 指向 JDK 根目录。集群已有 Spark 时，Python 端与集群使用相同 Spark 版本。

```shell
python -m pip install -r spark/requirements.txt
python -m spark.environment --master "local[2]" --output data/reports/spark-environment.json
```

部署环境可以通过 Spark 配置指定 master，此时省略 `--master`。装载、查询及测试入口统一通过 `spark.runtime.open_session` 获取会话，复用到本次工作结束。SQL 会话使用 UTC。应用启动和查询分别计时。

环境探针在两个分区上汇总 0 至 7，并校验跨 UTC 日界的时间戳。回执中的样本应为 8 行、校验和 28、日期 2020-12-31。回执同时记录实际 master、部署模式、运行时版本、默认文件系统、目录实现、可见主机数和执行资源。主机数取采样时 Spark 报告的活动进程所在主机，包含 driver；local 模式在 driver 内执行，独立 executor 数可为 0。最终环境需重新执行探针，核对分布式部署与资源分配。

本次 [本地模式环境回执](evidence/b01-spark-environment.json) 来自 Linux 容器内的一次真实运行。

## 2. 输入与模型

输入：统一快照、字段类型、Q01—Q20、A/C 适配器及环境信息。

建议保留来源层、规范实体层和按查询需要建立的汇总层。源文件可以来自原始包，但参与三引擎比较的有效实体集合必须一致。明确每层粒度、更新方式及生成规则。

正式存储可采用 Parquet；评论数据可按评论年份/月分区，电影数据视体量和查询选择布局。避免将人物 ID 等高基数字段直接用作海量小分区，避免为每条记录生成小文件。

### B02 快照装载

在仓库根目录执行以下命令。第一步从人工数据生成冻结快照，第二步将其转换为 Snappy Parquet。

```shell
python -m etl.pipeline --input tests/fixtures/integration/snap.txt --catalog tests/fixtures/integration/catalog.json --snapshot-id fixture-v1 --output data/fixture-json
python -m spark.load --source data/fixture-json --warehouse data/spark --master "local[2]"
```

每个已发布的快照位于 `<warehouse>/<snapshot_id>/`，包含 13 个以实体名命名的 Parquet 目录和 `receipt.json`。基线布局按实体保存，每行粒度和主键沿用 [实体契约](../contracts/entities.json)。作品上映日期存为 DATE，可空的月日保持 null；首次发现与评论时间等带时区的时间戳存为 TIMESTAMP，查询会话采用 UTC。ID 保持字符串。正式分布式环境须让 driver 和各 executor 在同一绝对路径挂载支持原子目录重命名的共享文件系统。

装载使用冻结输入。driver 逐行核对字段、类型、文件 SHA-256 和行数；Spark 显式读取并写入临时目录，回读各表核对行数、唯一主键、主要外键和批次身份。整批通过后发布。再次装载同一输入时复核已发布文件的 SHA-256 与清单；同名快照若来源不同会报错。读取时先用 `spark.load.read_receipt(warehouse, snapshot_id)` 检查快照标识，再读对应实体目录。

本地模式的 [人工样本装载回执](evidence/b02-spark-fixture-load.json) 记录 2 部作品、3 个版本、6 个来源、3 条有效评论，以及各 Parquet 文件的大小与 SHA-256。2026-12-19 用相同入口生成了[正式快照单机装载回执](evidence/b-snap-full-v4/spark-load.json)。

### 正式交接前核对

在仓库根目录执行 `python -m benchmarks.handoff`，仅使用 Python 标准库读取 A、C 已提交的回执。它会核对来源、Schema、13 项计数以及 20 个完整答案的有效参数、行数和指纹。输出中的 `different_parameters` 列出需要协商的参数，`needs_row_comparison` 列出应逐行复核的项目。命令正常退出表示回执可读且来源检查通过。正式三库验收仍需实测。[归档结果](evidence/b-handoff-review.json) · [组内待协调事项](交接记录.md)

运行 `python -m benchmarks.score_review` 可复核 Q09 的历史差异。脚本会检查 A03 与 A04 关联的答案文件、A04 与 C 端关联的 Q09 用例、完整结果回执，以及 C 端修复后的复查记录。[Q09 专项结果](evidence/b-handoff-score-review.json)

运行 `python -m benchmarks.handoff --requests` 会输出[29 组候选请求](evidence/b-handoff-requests.json)。前 20 组保留 A/B 参数，后 9 组追加 C 的不同有效参数。两套排名范围分别保留 `top_k=20` 和 `top_k=100`。该清单供交接演练使用，正式实验参数仍待小组确认。

拿到[正式冻结目录](10-组长交接与验收清单.md)并配置好集群默认 master 后，在 driver 与 executor 均可访问的共享工作目录中执行以下命令。

```shell
python -m spark.environment --output data/reports/formal-environment.json
python -m spark.load --source data/snapshots/snap-full-v4 --expected-manifest docs/evidence/snap-full-v4-manifest.json --warehouse data/spark
```

先检查环境回执里的 master 和资源是否符合组内约定。装载参数 `--expected-manifest` 指向独立归档的冻结清单。首次发布和复跑都在读取实体之前比较两份清单的字节 SHA-256，随后逐文件校验 JSONL。清单的原始换行也计入哈希，Git 已保留该文件的原始字节。若不一致，核对交接版本和传输方式，保留原件用于追查。

布局对照、Spark 基准及三引擎基准的 `--output` 应设在仓库之外，例如 `data/reports/`。指向仓库、独立答案或回执的输出路径会在启动引擎前被拒绝。

### 在正式快照上独立验收 Spark

2026-12-19 已收到 `snap-full-v4`。本机使用 Spark 3.5.5、`local[2]`、4 GiB driver 堆、64 个 shuffle 分区、UTC。以下命令以仓库根目录和本机路径为例。Linux 容器中把已解压的快照只读挂载到 `/source`，把仓库和报告分别挂载到 `/warehouse`、`/reports`，按挂载点替换路径。运行前核对[接收回执](evidence/b-snap-full-v4/received.json)中的 ZIP 和 manifest 哈希。使用空目录接收，保留原包，避免覆盖已有快照。

```shell
python -m etl.audit data/snapshots/snap-full-v4 --output data/reports/received-snap-full-v4.json
python -m spark.environment --master "local[2]" --output data/reports/environment.json
python -m spark.load --source data/snapshots/snap-full-v4 --expected-manifest docs/evidence/snap-full-v4-manifest.json --warehouse data/spark --master "local[2]"
python -m benchmarks.reference --source data/snapshots/snap-full-v4 --requests docs/evidence/b-handoff-requests.json --output data/reports/b-local-answers-29.json --receipt data/reports/b-local-reference-29.json
python scripts/check_b_handoff.py --cases data/reports/b-local-answers-29.json --reference-receipt data/reports/b-local-reference-29.json --source data/snapshots/snap-full-v4
python -m spark.optimize --warehouse data/spark --snapshot-id snap-full-v4 --master "local[2]"
python -m benchmarks.run --verify-full --master "local[2]" --warehouse data/spark --snapshot-id snap-full-v4 --dataset-kind snapshot --cases data/reports/b-local-answers-29.json --reference-receipt data/reports/b-local-reference-29.json --layout baseline --layout materialized --timeout-s 600 --output data/reports/spark-full.json
```

审计通过后，装载和独立答案生成可以并行。装载回执在 `data/spark/snap-full-v4/receipt.json`。全量答案、含来源明细的本地审计报告和数据库文件留在组内。只归档脱敏回执。若要核对首部作品的原始记录定位，保留 `--source`，该选项会逐行读取并校验 `source_record.jsonl`。

`check_b_handoff.py` 按有效参数匹配请求，恢复 A/C 各自的参数写法及顺序，核对两个独立答案文件的完整 SHA-256。只有重建结果同时命中历史指纹，才统计 Q09 的均分差异。这个步骤无需数据库连接。

`benchmarks.run --verify-full` 使用与三引擎相同的完整核对逻辑，按独立答案行数加一请求，校验行序与快照来源。报告中的两个目标分别是 Spark 的基线和物化布局。若要另测 B04 的 Q09、Q14，先确认 `passed=true` 且 `aborted=false`，再执行以下命令。100 是本轮本机计时上限，正式三库实验由小组另定。

```shell
python -m spark.compare_layouts --master "local[2]" --warehouse data/spark --snapshot-id snap-full-v4 --dataset-kind snapshot --cases data/reports/b-local-answers-29.json --reference-receipt data/reports/b-local-reference-29.json --limit 100 --output data/reports/layouts.json
```

若要复跑 29 组请求的单机轮换实验，使用独立会话，各布局每组预热一次、测量五次。

```shell
python -m benchmarks.run --master "local[2]" --warehouse data/spark --snapshot-id snap-full-v4 --dataset-kind snapshot --cases data/reports/b-local-answers-29.json --reference-receipt data/reports/b-local-reference-29.json --layout baseline --layout materialized --limit 100 --repeats 5 --timeout-s 600 --output data/reports/timing.json
python -m benchmarks.summarize --report data/reports/timing.json --output data/reports/summary.json --chart data/reports/latency.svg
```

### 复跑已发布快照与答辩演示

用同一份冻结输入、同一个 `--expected-manifest` 和已发布的 `--warehouse` 再次运行上面的 `spark.load`。本轮将输入和仓库都挂载为只读。入口仍会检查全部输入和既有 Parquet 清单，返回首次发布的回执。核对返回内容与 `data/spark/snap-full-v4/receipt.json`，保留原有 `loaded_at`。[重复装载结果](evidence/b-acceptance/replay.json)

[答辩第 3 页](组员B-答辩.pptx)使用已发布的基线和物化布局。先运行 `spark.optimize` 确认汇总，再分别查询前两行。两次均应返回 2 行且 `truncated=true`。随后对 Q09 的全部 12,789 行做完整核对。

```shell
python -m spark.query --warehouse data/spark --snapshot-id snap-full-v4 --query-id Q09 --master "local[2]" --limit 2 --layout baseline
python -m spark.query --warehouse data/spark --snapshot-id snap-full-v4 --query-id Q09 --master "local[2]" --limit 2 --layout materialized
python -m benchmarks.run --verify-full --warehouse data/spark --snapshot-id snap-full-v4 --dataset-kind snapshot --cases data/reports/b-local-answers-29.json --reference-receipt data/reports/b-local-reference-29.json --layout baseline --layout materialized --query-id Q09 --master "local[2]" --timeout-s 600 --output data/reports/q09-demo-full.json
```

若要复核首次调用开销，按以下命令分两次启动独立进程。两次都使用 4 GiB driver 堆和 64 个 shuffle 分区。每个进程只测一个布局的 Q09。首个 `warmup` 记录单独报告，随后 5 个 `measurement` 用来计算范围与中位数。

```shell
python -m benchmarks.run --master "local[2]" --warehouse data/spark --snapshot-id snap-full-v4 --dataset-kind snapshot --cases data/reports/b-local-answers-29.json --reference-receipt data/reports/b-local-reference-29.json --layout baseline --query-id Q09 --limit 100 --repeats 5 --timeout-s 600 --output data/reports/first-baseline.json
python -m benchmarks.run --master "local[2]" --warehouse data/spark --snapshot-id snap-full-v4 --dataset-kind snapshot --cases data/reports/b-local-answers-29.json --reference-receipt data/reports/b-local-reference-29.json --layout materialized --query-id Q09 --limit 100 --repeats 5 --timeout-s 600 --output data/reports/first-materialized.json
```

### B 端验收 A 的 HTTP 接口与历史统计

安装 `app/requirements.txt` 和 `spark/requirements.txt`，在仓库根目录打开 PowerShell。以下命令在当前脚本进程中使用真实 Spark 适配器和 FastAPI TestClient。关系库和图库保持未配置。无需开放端口或访问 A/C 的数据库。

```powershell
$env:APP_SPARK_WAREHOUSE = 'data/spark'
$env:APP_SPARK_MASTER = 'local[2]'
$env:APP_TIMEOUT_S = '240'
foreach ($layout in 'baseline', 'materialized') {
    $env:APP_SPARK_LAYOUT = $layout
    python scripts/check_b_page.py --cases data/reports/b-local-answers-29.json --reference-receipt docs/evidence/b-snap-full-v4/reference.json --report docs/evidence/b-snap-full-v4/timing.json --summary docs/evidence/b-snap-full-v4/summary.json --output "data/reports/http-$layout.json"
    if ($LASTEXITCODE -ne 0) { throw "HTTP acceptance failed for $layout" }
}
```

脚本通过 `/api/config` 核对配置，向 `/api/query` 提交 29 组正式请求和非法参数，再从 `/api/benchmark` 读取 58 组历史统计。HTTP 上限为 100，Q09、Q10 应截断。网页展示时请将 `APP_BENCHMARK_REPORT` 指向 [timing.json](evidence/b-snap-full-v4/timing.json)。其中 `baseline` 和 `materialized` 均为 Spark 布局，历史中位数来自各自的五轮有效测量。独立答案只在本地校验时读取。

### 正式快照的单机双 worker 核对

以下流程使用已装载的正式仓库和前述 29 组独立答案。只读挂载路径必须同时包含 `snap-full-v4/` 和 `.aggregates/`。PowerShell 示例优先解析本机目录联接，以便 Docker 使用实际存储路径。

```powershell
$warehouse = Get-Item -LiteralPath 'data/spark'
if ($warehouse.LinkType) { $warehouse = $warehouse.ResolveLinkTarget($true) }
$env:SPARK_WAREHOUSE_HOST = $warehouse.FullName
$compose = @('-p', 'etl-b-snapshot', '-f', 'spark/standalone/compose.yaml', '-f', 'spark/standalone/compose.snapshot.yaml')
docker compose @compose build master
docker compose @compose up -d --wait master worker1 worker2
docker compose @compose run --rm --no-deps snapshot
```

运行入口 [run_snapshot.sh](../spark/standalone/run_snapshot.sh) 创建独立输出目录 `data/b-standalone/snap-full-v4.*/`。核对 `spark-full.json` 和 `workers.json` 均通过。事件日志的应用 ID 必须对应本次报告的 `environment.application_id`。校验器按 `benchmark-*` 作业组关联阶段与成功任务，要求两个不同的 executor 主机均实际执行了查询。原始事件日志随运行容器退出而清理。取到回执后用 `docker compose @compose down --volumes` 清理该专用项目，外部只读仓库和本机输出保留。

### 在计时前完整核对各引擎

三库均装载同一正式快照、配置数据库连接后，可用以下命令复核 Q09。将 `--requests` 路径换成小组确认的版本后，去掉 `--query-id Q09` 即可检查整套用例。默认使用 Spark 基线布局。若已执行 B04 物化构建，追加 `--spark-layout materialized` 并指定另一份输出文件再核对。

```shell
python -m benchmarks.reference --source data/snapshots/snap-full-v4 --requests docs/evidence/b-handoff-requests.json --output data/reports/handoff-answers.json --receipt data/reports/handoff-reference.json
python -m benchmarks.three_engines --verify-full --warehouse data/spark --snapshot-id snap-full-v4 --dataset-kind snapshot --cases data/reports/handoff-answers.json --reference-receipt data/reports/handoff-reference.json --query-id Q09 --output data/reports/full-q09.json
```

`--verify-full` 会完整取回每组答案，每个引擎调用一次。按独立答案行数加一请求，可发现多出的行。核对来源、列、业务顺序、行数、覆盖信息和截断状态后，对带有均分的 Q09、Q16 再逐行比较三个引擎对。两端即使都在参考均分的容差范围内，彼此的差仍可能超过 `1e-6`。超差时该用例失败，`score_comparisons` 给出超差数量、最大绝对差和对应行号（从 1 开始）。回执不保存引擎返回的原始行。

当某一端相对独立答案的均分超差，程序仍会核对剩余行。若只有均分不同，回执保留失败状态和全部引擎对的统计。若任一端的清单、作品 ID、行序、计数或空值位置有误，回执不生成配对统计，避免把不同作品的均分配到一起。

`--verify-full` 仅核对正确性，不接受 `--limit`、`--repeats`。联合计时请改用下方 B06 的 `--verify-before-timing`，由程序在同一批连接上完成核对、预热和计时。两种选项互斥。

### B03 查询与页面接入

在 B02 已发布的人工快照上，可直接运行评分查询或整套查询验收。

```shell
python -m spark.query --warehouse data/spark --snapshot-id fixture-v1 --query-id Q09 --master "local[2]"
python -m unittest discover -s tests -p test_spark_queries.py -v
```

程序入口为 `spark.query.SparkAdapter(session, warehouse, snapshot_id)`。每个实例绑定一个不可变快照，拥有独立的临时视图，共用调用方维护的 SparkContext。可在接收请求前调用 `prepare()` 注册视图。页面调用 `execute(query_id, params, snapshot_id, limit)` 即得到统一结果。适配器遵循稳定排序，最多多取一行判断截断；计时从提交 SQL 到完整取回规定结果及覆盖信息。

Q01、Q16 的年份范围含起点、不含终点，查询 2020 年时传入 `year_start=2020`、`year_end=2021`。Q04 按 UTC 解释日期，Q05 按不区分大小写的字面子串匹配标题。Q09 的默认均分阈值为严格大于 3；Q16 省略某项条件时不会按该项筛选。合作次数默认下限为 1，排名的 `top_k` 默认 100，外层返回上限 `limit` 默认 100。Q20 保留每个来源到版本的映射事件，统计来源数时按 `source_item_id` 去重。[20 项固定样例及预期列、行与覆盖信息](../tests/fixtures/integration/query_cases.json)

人工快照的 20 项查询已在 Spark 3.5.5 的 `local[2]` 模式下执行，返回列、行与覆盖信息通过固定答案校验。[逐项实测回执](evidence/b03-spark-fixture-queries.json)

### B04 作品评论汇总与物理计划

Q09、Q10、Q14、Q15、Q16 共用同一个作品级汇总。基线在查询时连接评论、来源和发行版本，按作品计算评分总和、有效评论数及正面评论数。物化方案预先执行相同 SQL，将有有效评论的每部作品保存为一行 Snappy Parquet。两种布局通过同一适配器返回相同的列、顺序、截断状态和覆盖信息。

```shell
python -m spark.optimize --warehouse data/spark --snapshot-id fixture-v1 --master "local[2]"
python -m spark.query --warehouse data/spark --snapshot-id fixture-v1 --query-id Q09 --layout materialized --master "local[2]"
python -m spark.compare_layouts --warehouse data/spark --snapshot-id fixture-v1 --master "local[2]" --output data/reports/b04-fixture-layouts.json
```

新快照或汇总 SQL 变更后运行第一条命令全量重建。路径由快照 ID、源 manifest 的 SHA-256 和汇总 SQL 的 SHA-256 决定。构建先写暂存目录并回读核对作品唯一性和评论数，再原子发布；相同版本重复执行会校验并复用已有文件。查询入口默认使用 `baseline`，也可指定 `materialized`。适配器初始化时核验物化文件清单；每条查询的计时从提交 SQL 开始。

样本实验针对七条原始记录生成的固定答案，先分别验证五项受影响查询，再对 Q09、Q14 各执行五轮。每轮交替两种布局的顺序，使用已预热的会话，无显式 Spark 缓存，保留操作系统文件缓存。回执保存每次耗时和执行前物理计划，包括 Q09 的覆盖率查询。Q09 基线计划扫描 review、source_item 和 version 并按作品聚合；物化计划直接扫描作品汇总。Q14 仍需连接演员与类别。目录中 13 个基线 Parquet 文件共 27,709 字节，汇总增加 1 个 1,341 字节的文件；额外空间按 Parquet 文件字节数计算。[样本耗时、构建成本和物理计划](evidence/b04-spark-fixture-layouts.json)

本地样本上，Q09 的中位耗时由 494.72 毫秒降至 242.31 毫秒，Q14 由 409.92 毫秒降至 262.83 毫秒。本次预先构建并校验汇总用时 2,256.77 毫秒。正式快照应单独测量多节点上的全量构建成本、额外空间和查询时间，用实际读频率判断预先汇总能否抵消刷新成本。

### B05 通用测试框架

使用已发布的 `fixture-v1`，在项目根目录运行以下命令。默认选择全部固定用例；示例只测 Q09，省去其他查询的运行时间。

```powershell
python -m benchmarks.run --warehouse data/spark --snapshot-id fixture-v1 --query-id Q09 --master "local[2]" --repeats 5 --timeout-s 120 --output data/reports/b05-fixture.json
```

入口对每个用例先执行一轮预热，并逐引擎同独立答案核对；各引擎全部通过才进入测量。每轮轮换首先执行的引擎，同一时刻只提交一个请求。返回列、计数、ID、空值、截断标识及覆盖统计均须吻合。均分使用绝对容差 `1e-6`。按热度排名的 Q11、Q12、Q14、Q15 保留排序和并列顺序，其余查询在约定的 limit 内规范化行顺序。结果指纹用于追查实际返回数据，容差判定单独执行。错误、超时或答案差异会保留该次记录并使整次验收失败。

回执的 `execution_ms` 来自适配器；框架另记录调用的墙钟时间 `elapsed_ms`。超过墙钟时限时，框架停止整个运行并请求取消当前 Spark 作业组。已提交作业的清理由引擎执行。查询失败、超时及答案不符时，成功耗时字段均为空。单机实测中，Q09 预热 1 次、测量 5 次，六次均返回预期的两行，保存了每轮耗时、哈希、环境和代码指纹。[B05 逐次回执](evidence/b05-spark-fixture-benchmark.json)

### B06 三引擎串行测量

以下命令接续 B02 生成的 `data/fixture-json` 和 `data/spark`。先连接专用于人工样本的关系库与 Neo4j，设置 `RELATIONAL_DSN`、`GRAPH_HTTP_URL`、`GRAPH_USER`、`GRAPH_PASSWORD`。将同一个目录导入三套引擎，再从原始 JSONL 生成独立答案。输入文件、查询参数、结果上限和答案哈希共同确定这次实验。[关系库运行说明](14-关系型仓库与查询应用运行说明.md) · [图仓库运行说明](../graph/README.md)

```shell
python -m relational.load --source data/fixture-json --receipt data/reports/relational-fixture.json
python -m graph import data/fixture-json
python -m benchmarks.reference --source data/fixture-json --requests tests/fixtures/integration/query_cases.json --output data/reports/answers.json --receipt data/reports/reference.json
python -m spark.compare_layouts --warehouse data/spark --snapshot-id fixture-v1 --master "local[2]" --cases data/reports/answers.json --reference-receipt data/reports/reference.json --limit 1 --output data/reports/b04-layouts.json
python -m benchmarks.three_engines --verify-before-timing --warehouse data/spark --snapshot-id fixture-v1 --master "local[2]" --dataset-kind artificial --cases data/reports/answers.json --reference-receipt data/reports/reference.json --query-id Q09 --limit 1 --output data/reports/b06-baseline.json
python -m benchmarks.three_engines --verify-before-timing --warehouse data/spark --snapshot-id fixture-v1 --master "local[2]" --dataset-kind artificial --cases data/reports/answers.json --reference-receipt data/reports/reference.json --query-id Q09 --limit 1 --spark-layout materialized --output data/reports/b06-materialized.json
```

B04 先用完整答案核对 Q09、Q10、Q14、Q15、Q16 的两种布局，再按指定上限预热并交错测量 Q09、Q14。示例中 Q09 有两行，`--limit 1` 会检验第一行和截断标记。计划取自相同上限的执行前阶段。物化回执中的初次构建成本和本次准备耗时分别记录。

B06 的两条命令只改变 Spark 布局。省略 `--query-id Q09` 可测完整 Q01–Q20。人工样本标为 `artificial`。使用 [`--verify-before-timing`](../benchmarks/three_engines.py) 时，三个真实适配器在同一批连接上依次执行以下步骤。

1. 完整核对所有选中用例，包括 Q09、Q16 的三对均分差。此时 `--limit 1` 不生效。任一用例失败，整批不预热、不计时，进程退出码为 1。输出保留 `mode=full_verification` 和逐项诊断，没有 `runs`。超过墙钟时限时停止派发，记录取消与清理状态。
2. 全部通过后，每个用例在三个引擎各预热一次，再串行测五轮，每轮轮换起始引擎。按约定上限核对列、顺序、覆盖信息和实际来源。成功时记录适配器耗时和外层墙钟时间。示例的 Q09 只返回第一行，并要求截断标记为真。
3. 在同一份回执中查看 `full_verification` 的完整核对记录和 `runs` 的预热与测量记录。B07 仅统计测量轮次。`cache_state` 标明已在同一会话完整访问结果，未清空缓存。若两项选项均省略，保留原来的独立计时行为，不能与先核对再计时的回执配对计算加速比。

### B07 从逐次记录导出汇总

```shell
python -m benchmarks.summarize --report data/reports/b06-baseline.json --compare-report data/reports/b06-materialized.json --output data/reports/b07-summary.json --chart data/reports/b07-latency.svg
```

单份回执可省略 `--compare-report`。汇总按目标、查询和参数用例验证预热及测量轮号，导出样本数和最小、中位、最大毫秒数。两次实验的快照、独立答案、代码、参数、返回上限、缓存与资源口径都相符，才计算同引擎布局的加速倍数和耗时下降百分比。失败信息随诊断汇总保留。页面的 `APP_BENCHMARK_REPORT` 仍指向 B06 原始 JSON。正式三库验收待小组确认集群、各库连接和统一参数后执行。[汇总入口](../benchmarks/summarize.py)

### 在一台机器上复现两个 Spark worker 的完整验收

从仓库根目录使用 Docker Compose v2 和 Linux 容器。以下命令创建一套专用的 Spark Standalone、PostgreSQL 和 Neo4j 服务。数据库使用临时存储，网络仅供容器内部使用，无需配置本机数据库或映射端口。

```shell
docker compose -p etl-b-standalone -f spark/standalone/compose.yaml build master
docker compose -p etl-b-standalone -f spark/standalone/compose.yaml up -d --wait master worker1 worker2 relational graphdb
docker compose -p etl-b-standalone -f spark/standalone/compose.yaml run --rm --no-deps driver
```

一个 master 调度两个独立的 worker 容器。每个 worker 提供 1 核、1 GiB，executor 使用 1 核和 768 MiB 堆。driver 和 worker 将同一 Docker 卷挂载到 `/shared`，以相同绝对路径读取 Parquet。三种引擎共享这台机器的物理资源。学校集群的网络、共享文件系统和多机性能仍需单独验证。

[运行脚本](../spark/standalone/run_fixture.sh) 每次创建独立快照和日志目录。可以单独重跑第三条命令。输出中的 `/out/fixture.<随机后缀>` 对应宿主机的 `data/b-standalone/fixture.<随机后缀>/`，快照名和来源哈希以该次 `manifest.json` 为准。

1. `reference.json` 和 `answers.json` 记录独立答案来源和内容。Q01–Q20 各有一个固定参数用例，任何答案超过 100 行都会中止本次完整结果验收。
2. `layouts.json` 保留五项受影响查询的双布局核对、构建成本和物理计划。`baseline.json` 与 `materialized.json` 各含 60 次完整核对、60 次预热和 300 次测量。两次实验只切换 Spark 布局。
3. [worker 校验器](../scripts/verify_spark_workers.py) 按 Spark 应用汇总成功任务，核对两份测量回执中各自的应用 ID。只有每个应用都有至少两个不同主机上的 executor 完成任务才通过。`workers.json` 只保留应用与任务统计。原始事件日志可能含运行参数，留在临时卷内。
4. `summary.json` 和 `latency.svg` 分别给出各引擎的耗时统计与图表。网页使用原始的 `baseline.json` 或 `materialized.json`。出现失败时，按 `query_id`、`case_index`、目标和轮次查逐次记录。

若要复现 12 月 18 日的非计时演练，先运行上面的构建和启动服务命令，随后执行下列命令。

```shell
docker compose -p etl-b-standalone -f spark/standalone/compose.yaml run --rm --no-deps driver bash spark/standalone/run_fixture.sh --handoff
```

此模式用[人工评分样本](../spark/standalone/score_fixture.py)和 29 组候选请求，自动生成独立答案、装载三库、构建物化汇总、分别核对两套布局并检查两个 worker 的成功任务。`baseline.json` 与 `materialized.json` 的 `mode` 为 `full_verification`，每份含 87 次核对。该模式不生成延迟图，也不作为网页历史计时记录。[完整核对证据](evidence/b-full-check/)

确认已取得回执后，以下命令清理本次专用服务、临时仓库和原始事件日志。宿主机的结果目录会保留。

```shell
docker compose -p etl-b-standalone -f spark/standalone/compose.yaml down --volumes
```

## 3. 任务拆解

| 编号 | 任务 | 具体动作 | 完成证据 |
| --- | --- | --- | --- |
| B01 | 环境确认 | 记录 Spark、运行时、可选 Hive、文件系统、节点数和资源 | 可执行样本任务及环境清单 |
| B02 | Schema 与装载 | 显式字段类型，处理 null、时间、嵌套字段；生成快照目录 | Schema 文件、装载脚本、计数回执 |
| B03 | 查询 | 完成 Q01—Q20，实际触发计算并消费结果 | SparkSQL/代码、适配器及样本结果 |
| B04 | 存储与计算优化 | 比较分区裁剪、文件合并、压缩、连接或缓存策略 | 执行计划、文件规模、优化前后记录 |
| B05 | 测试框架 | 统一参数、预热、重复、超时、错误、结果归一和一致性检查 | 可自动运行的测试程序 |
| B06 | 跨系统实验 | 控制快照与返回量，采集资源、耗时和缓存状态 | 原始逐次记录及配置快照 |
| B07 | 汇总 | 计算中位数、最小值、最大值及收益率，生成图表数据 | 汇总数据及报告图表 |
| B08 | 材料 | 解释适用查询、优化原因、局限与复现方式 | 本人报告章节和 PPT |

## 4. 性能实验规范

1. 先跑固定正确性用例，检查列类型、空值、结果顺序/集合以及数值误差。
2. 使用相同 `snapshot_id`、`query_id`、参数、返回限制和投影列；预聚合只能使用当前快照生成的数据，并披露构建成本。
3. 采用长驻会话时三套系统保持一致的测试原则。连接建立及应用启动单独记录，不混入其中一套的查询时间。
4. `execution_ms` 从适配器提交查询开始，到完整消费本次规定结果为止；Spark 的惰性 DataFrame 构建时间不算已执行查询。超大结果统一按契约限制，不一边只取头部、一边全量取回。
5. 预热后每条查询至少测量 5 次，记录每一次结果；测试顺序交替，避免某个引擎总在机器空闲时运行。
6. 冷启动、热缓存分开。无法清空所有系统缓存时写明实际操作，不能宣称严格冷缓存。
7. 基线与优化版分别运行；基线不删除正确性必需的约束。每项优化记录耗时变化、存储空间和装载/刷新成本。
8. 并发压测属于额外实验；基础对比采用单请求串行。不同硬件下的结果只能说明该实验环境，不能笼统推断引擎优劣。

记录字段至少包括：`run_id`、代码版本、快照、引擎与版本、query_id、参数摘要、优化方案、缓存状态、重复序号、execution_ms、返回行数、结果指纹、状态、错误、资源配置。

## 5. 交接点

| 时点 | 方向 | 内容 | 通过条件 |
| --- | --- | --- | --- |
| H1 | 组长 → B | 标准样本与字段类型 | 显式 Schema 读取无隐式类型丢失 |
| H2 | B → A | Spark 适配器、会话生命周期、配置与错误样例 | 页面实际触发 Spark 查询并获得结果 |
| 实验准备 | A/C → B | 执行入口、基线/优化配置、环境信息 | 框架可独立调用且固定样本正确 |
| H3 | B → 全组 | 原始记录、失败清单、一致性差异 | 各模块负责人核查并修复差异 |
| H4 | B → A/组长 | 汇总数据、图表、实验方法与结论 | 页面可消费；报告能从记录追溯数值 |

## 6. 测试与交付

必测：空值、时间精度、分区边界、跨版本聚合、同电影多类别、多对多连接、同快照重复装载、真实 action 执行、错误/超时不被当作零耗时。

最终交付：`spark/`、`benchmarks/`、模块测试、Schema、部署和运行说明、原始实验记录、汇总图表、优化分析及本人报告/PPT。正式实验前不得在文档中填写虚构性能数字。
