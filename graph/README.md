# 组员 C：Neo4j 图数据库与血缘

正式联测的连接、启动、查询/血缘入口及完整第二次导入验收命令见 [C 正式环境联测交接](../docs/组员C-正式环境联测交接.md)。二次导入使用 `python -m graph.reimport`，必须有已 ready 的同源快照；回执通过前不得标记重跑验收完成。

本模块消费组长发布的 Schema v1.1 JSONL 快照。无需完整数据即可先使用人工联调样本开发；真实哈利波特证据和全量性能必须在组长的正式快照上复查。

## 接入统一查询页面（C → A）

安装 `app/requirements.txt`，配置现有 GRAPH_PASSWORD 与 GRAPH_HTTP_URL 后，在仓库根目录运行：

```powershell
$env:APP_SNAPSHOT_ID = 'snap-full-v4'
$env:APP_DATASET_KIND = 'snapshot'
$env:APP_GRAPH_FACTORY = 'graph.query:create_adapter'
$env:APP_GRAPH_BROWSER_URL = 'http://127.0.0.1:8765'
$env:APP_TIMEOUT_S = '180'
# 仅检查 C 时关闭其他引擎；正式三引擎联调时由 A 配置真实关系型与 Spark 环境。
$env:APP_RELATIONAL_ENABLED = '0'
$env:APP_SPARK_WAREHOUSE = ''
python -m app.server
```

另一个同样配置 GRAPH_* 的终端运行 `python -m graph serve snap-full-v4`。打开 `http://127.0.0.1:8000`，执行 Q20（movie_id=tt0241527），选择“图数据库”结果，并使用页脚“打开血缘与来源详情”入口。入口携带服务快照 ID，详情服务快照不一致时返回 409；页面中的其他引擎未配置状态不代表三引擎已验收。

工厂返回 `execute/receipt/cancel/close` 适配器。receipt 从 Neo4j 的 ready Snapshot 节点读取，不使用硬编码哈希。每次调用独占一个显式只读用途事务；超时或关闭时请求回滚该事务，正常完成也回滚释放资源。取消不涉及其他查询。网络完全断开时不能保证即时收到回滚确认，服务器的空闲事务超时负责兜底。该实现沿用项目锁定的 Neo4j 5.26 HTTP 事务 API。

真实数据库回归：设置 GRAPH_LIVE=1 后执行 `python -m unittest discover -s tests -p "test_graph*.py" -v`。页面验收需 Playwright 与本机 Edge：`python scripts/check_graph_ui.py --url http://127.0.0.1:8000 --output data/graph-browser-check.json`。

## 正式正确性与共享测时（C → B）

独立答案由 `benchmarks.reference` 从冻结 JSONL 生成，先完整核对每项结果，再用 B 的 `benchmarks.runner` 进行一次预热和至少五次测量。输入答案文件的 SHA 必须匹配独立回执，图端源 manifest 必须一致。

```powershell
python -m benchmarks.reference --source "ETL正式数据交接-snap-full-v4/data/snapshots/snap-full-v4" --output data/graph-answers.json --receipt data/graph-reference.json
python -m graph.acceptance --cases data/graph-answers.json --reference-receipt data/graph-reference.json --output data/graph-benchmark.json --limit 1000 --repeats 5
```

上述默认使用 B 的正式请求集；复现 C 冻结请求时，将 `docs/evidence/member-c-query-cases.json` 的 cases 映射转成 query_id/params 列表，通过 reference 的 `--requests` 传入。报告记录完整答案核对、源哈希、代码哈希、逐次耗时与返回上限；它是图端真实测试，不替代 A/B 实际执行及接收方签收。

## 环境与启动

- Python 3.10+；图端核心只使用标准库，统一应用另需 `app/requirements.txt`。
- Neo4j Community 5.26.0；Docker Compose 文件为 [docker-compose.yml](docker-compose.yml)。端口 7475/7688，独立卷 `member-c-neo4j-data`。本机 Docker Desktop 要先处于 running 状态。
- 在 `graph/` 目录复制 `.env.example` 为 `.env` 并设置本地密码。`.env` 已由仓库忽略。把同一密码设置到当前 PowerShell 的 `$env:GRAPH_PASSWORD`；`GRAPH_HTTP_URL` 默认 `http://127.0.0.1:7475`。

```powershell
docker compose -f graph/docker-compose.yml --env-file graph/.env up -d
$env:GRAPH_PASSWORD = '与你在 graph/.env 中设置的密码相同'
```

不要在共享日志或截图中展示密码。

## 人工样本验收

在仓库根目录执行；以下 `python` 可替换为本机所用的 Python 3.10+ 命令。

```powershell
python -m unittest discover -s tests -v
python -m etl.pipeline --input tests/fixtures/integration/snap.txt --catalog tests/fixtures/integration/catalog.json --output data/graph-fixture --snapshot-id graph-fixture
python -m graph verify data/graph-fixture
python -m graph import data/graph-fixture
python -m graph import data/graph-fixture
python -m graph query Q09 graph-fixture --param min_score=3
python -m graph query Q14 graph-fixture --param genre_id=action
python -m graph query Q17 graph-fixture
python -m graph query Q19 graph-fixture --param series_id=series_demo
python -m graph query Q20 graph-fixture --param movie_id=m1
python -m graph detail graph-fixture m1
python -m graph source graph-fixture snap:B000000005
python -m graph serve graph-fixture
```

如 `data/graph-fixture` 已存在，复用该目录，不要直接让 ETL 覆盖。浏览器打开 `http://127.0.0.1:8765/`。样本期望见 [expected.json](../tests/fixtures/integration/expected.json)：电影 2、版本 3、来源 6、评论 3；Q14 Action `(a,b)=3`，Q17 非电影/unknown 各为 1 来源和 1 原始记录。由于 ETL 每次执行的时间戳不同，重新生成同一 snapshot_id 会产生不同 manifest，导入器会拒绝覆盖；新一轮测试使用新 snapshot_id。

## 正式快照复查

若数据负责人明确确认当前快照完整、内部关系一致，可在 `import` 命令中显式增加 `--trust-snapshot`，跳过导入前的文件内容哈希及逐行字段、主键、引用检查。此模式仍核对清单结构、文件存在性、清单哈希与数据库快照身份，并保留导入后的数量核对；回执标记 `validation_mode=user_attested`，不能当作本轮全量校验通过的证据。默认仍执行完整校验。正在进行的导入不会因代码增加此选项而改变模式。

组长应提供同一目录中的 manifest 和 13 个 JSONL 文件，再运行：

```powershell
python -m graph verify data/snapshots/snap-full-v4
python -m graph import data/snapshots/snap-full-v4 --batch-size 1000
python -m graph query Q18 snap-full-v4 --param series_id=harry_potter
python -m graph query Q20 snap-full-v4 --param movie_id=tt0241527
python -m graph detail snap-full-v4 tt0241527
python -m graph benchmark Q11 snap-full-v4 --param min_movies=2 --param top_k=20
```

正式 `series_id` 请先在快照作品行核对，不以上述示例值作为事实。现有[组长报告](../docs/09-组长模块实测结果.md)提供预期案例，不代替图端装载实测。

## 模型和口径

节点类型：Movie、Version、SourceItem、Person、Genre、User、Review、SourceRecord、LineageEvent、Batch、Snapshot。每种实体使用原始 ID 加 snapshot_id 构成 `gid`，并建立唯一约束。Person 同时表示演员和导演；ACTED_IN 关系上的 `is_lead` 允许不存在，表示 unknown。非电影与 unknown 来源保留 SourceItem 和 SourceRecord，不制造 Movie。

主要关系：VERSION_OF、SOURCE_OF、ACTED_IN、DIRECTED、HAS_GENRE、REVIEWS_SOURCE、FROM_RECORD、RECORD_OF、WROTE、IN_BATCH、LINEAGE_INPUT、LINEAGE_OUTPUT。credit、movie_genre、lineage_link 是边，其他十类实体是节点。导入前校验 manifest SHA、行数、字段、主键和引用；导入后核对节点与关键关系数量，状态变为 ready 才允许查询。相同 manifest 可重跑，其他内容不得复用同一 snapshot_id。浏览器的“过滤/待判定来源”入口和 `source` 命令可核对没有 Movie 的来源分类依据、处理事件及原始行号。

Q01–Q20 均在 Cypher 中计算。Q01/Q16 年份范围为左闭右开 `[year_start,year_end)`；Q04 UTC 时间范围采用 `[start,end)`。Q09 均分严格大于阈值，Q10 正面评分定义为 >=4。Q11/Q14/Q15 演员组合使用稳定人物 ID 排序，电影和评论分别按唯一节点去重。Q19 `source_page_count` 为来源商品/页面标识数，有 URL 的来源可在详情中核对，公共 Q19 不增加 URL 计数列；`fetched_page_count` 才是有成功抓取时间的数量。Q20 返回真实来源到版本映射事件；详情页补充原始记录定位和其他事件。

`execute(query_id, params, snapshot_id, limit)` 返回统一 QueryResult；`execution_ms` 只计提交 Cypher 到结果完整读取的耗时，包含coverage读取，不含状态检查与页面渲染。默认最多返回 100 行，limit遵循公共正整数范围；演员组合的 `top_k` 默认 100。`top_k` 定义排行结果集合，仅limit截掉该集合时 `truncated=true`，算法本身不裁剪演员或电影。服务端 HTTP 超时默认 60 秒。错误结果不提供成功耗时。

Q09 省略 `min_score` 时默认 3；Q16 省略或传入 null 时不设置评分门槛，低分和无评论作品仍会返回。`query` 命令会在 QueryResult 的 `status` 非 `ok` 时返回非零退出码，便于脚本验收。

Q09/Q16 按规范化的 1–5 整数评分求和后除以评论数，再执行严格大于阈值的比较，避免增量浮点平均将恰好等于阈值的作品误纳入。分页导出使用同一查询，不添加 epsilon 或对均分取整；无评论作品的均分为 null。

## 已知限制

## 分页、覆盖信息与导出

独立血缘页面 `/` 和 `/sources` 现在每页最多200条，提供上一页/下一页；标题相同时按作品ID稳定排序。`?page=2` 访问第二页，页面条数不是总量。作品详情明确提示版本条目和抓取状态的含义。

Q01、Q02/Q03、Q07、Q09 的 `coverage` 分别提供未知年份、日期精度不足、主演身份未知和无评论作品计数，字段名沿用既有Spark实现。覆盖统计来自图数据库，不根据截断结果推算；`execution_ms` 包含主查询及coverage完整读取时间。历史证据不会自动重写。

统一 `execute` 接口和默认返回上限保持不变。需要完整文件时使用独立CLI命令（先配置GRAPH_PASSWORD）：

```powershell
python -m graph export Q09 snap-full-v4 data/exports/q09.jsonl --param min_score=3
python -m graph export Q11 snap-full-v4 data/exports/q11-top20.jsonl --param min_movies=2 --param top_k=20
python -m graph export Q11 snap-full-v4 data/exports/q11-all.jsonl --param min_movies=2 --all-combinations
```

JSONL每行是按查询列名组织的对象，保留数字/null类型。附带 `.manifest.json` 记录快照、实际参数、列、范围、行数、coverage、状态和成功文件SHA-256。非排行查询不再受接口1000行总上限限制；排行默认仍保留top_k，明确指定 `--all-combinations` 才导出所有符合其余条件的组合。每批默认1000行，可通过 `--page-size` 调整为1–1000。

只有清单 `status=complete` 才表示完整导出。失败保留 `.partial` 和failed清单，不发布最终文件；已有目标、清单或partial文件时拒绝覆盖，请使用新的文件名。完整导出会多次执行固定排序查询，可能比单次查询慢；超时按原客户端策略报错，不会悄悄裁剪结果。应在冻结且ready的快照上导出，避免同时重导同一快照。

Windows 上进度文件被其他程序占用时，原子替换会有限重试；仍失败则写入同目录的 `member-c-full-progress.warnings.log`（名称跟随进度文件），继续数据库导入。进度显示可能暂时滞后；确认成功必须同时查看当前运行的导入回执和进程退出结果，不能只凭进度文件。没有证据确定具体是哪个程序占用了文件。

正式导入建议加 `--progress-file docs/evidence/member-c-full-progress.json`。该文件原子更新，`phase` 为 `validating`、`importing`、`retrying`、`failed` 或 `ready`；导入期间提供已成功执行的请求数量及最近批次大小，不把请求数当作实体完成百分比。校验阶段可能持续较久，更新时间不代表周期心跳。仅 `ready` 和成功回执才证明导入完成。TEMP/TMP 应指向 F 盘项目的 `data/tmp`。

导入器对可安全重放的 MERGE/SET 等导入语句，在连接不可用或超时时最多重试三次（等待 1、2、4 秒）；永久错误直接失败。普通查询不自动重试。中断后使用同一原始快照重新导入会重新校验并幂等重放，尚未实现跳过已完成批次的断点续传。持续断网仍会失败，需要先恢复连接。

人工数据只是接口和规则测试。真实快照含约 791 万原始记录和 866 万血缘事件，导入时间、磁盘与内存使用需实测。Neo4j 本地样本集成和全量性能记录见[组员 C 验收回执](../docs/验收-组员C.md)。A 组公共参数契约尚未发布时，参数规则由本模块定义，集成时必须核对。当前无批量预计算组合边，优化记录只提供索引和查询计划检查入口。
