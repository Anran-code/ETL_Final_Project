# C 正式图环境联测交接

快照：`snap-full-v4`，Schema：`v1.1`。源 manifest SHA-256：
`b1571067dbc5cc71a1865b7a140fbc1ed736d1790dfda5b77cc4378b50ad52d3`。

## 连接与启动

仓库根目录运行。Neo4j Community 5.26.0，HTTP `http://127.0.0.1:7475`，Bolt `bolt://127.0.0.1:7688`，数据库/用户名均为 `neo4j`。密码由 C 单独交接，保存在被 Git 忽略的 `graph/.env`，不放入报告。以上回环地址仅适用于同一台主机；异机联测需实际部署主机地址和可达性验证。

```powershell
docker compose -f graph/docker-compose.yml --env-file graph/.env up -d
# 从本地配置读取密码，不打印配置内容
$line = Get-Content -Encoding utf8 graph/.env | Where-Object { $_ -match '^GRAPH_PASSWORD=' } | Select-Object -First 1
if (-not $line) { throw 'graph/.env 缺少 GRAPH_PASSWORD' }
$env:GRAPH_PASSWORD = $line.Substring('GRAPH_PASSWORD='.Length).Trim().Trim('"').Trim("'")
$env:GRAPH_HTTP_URL = 'http://127.0.0.1:7475'
python -m graph query Q20 snap-full-v4 --param movie_id=tt0241527
```

Q20 正式参数应返回 2 行、`status=ok`。首次在新机器部署时，必须先导入完整快照；空容器不能提供正式查询。原部署使用持久卷 `member-c-neo4j-data`，勿删除卷。容器内存配置及原机器资源见 `evidence/member-c-integration-environment.json`。

## 查询与血缘入口

A 使用 `APP_GRAPH_FACTORY=graph.query:create_adapter`。配置 `APP_SNAPSHOT_ID=snap-full-v4`、`APP_DATASET_KIND=snapshot`、`APP_GRAPH_BROWSER_URL=http://127.0.0.1:8765`、`APP_TIMEOUT_S=180`；启动 `python -m app.server`，查询页为 `http://127.0.0.1:8000`。保留 A/B 各自的真实引擎配置。仅单独检查 C 时可设置 `APP_RELATIONAL_ENABLED=0`、`APP_SPARK_WAREHOUSE=''`。

在另一个已配置 GRAPH_* 的终端执行 `python -m graph serve snap-full-v4`，血缘页为 `http://127.0.0.1:8765`。统一页执行 Q20 后，从图数据库结果底部进入血缘详情。命令行也可执行 `python -m graph detail snap-full-v4 tt0241527`，核查来源、规则及原始定位。

## 完整第二次导入验收

使用已成功导入且 ready 的库，在独占维护时段运行；重导入期间快照状态变为 loading，暂停联测。需要原 manifest 和全部 13 个 JSONL。临时校验数据库应放在有足够空间的项目磁盘。此命令不使用 trust 模式：

```powershell
New-Item -ItemType Directory -Force data/reimport-tmp | Out-Null
$env:TEMP = (Resolve-Path data/reimport-tmp).Path
$env:TMP = $env:TEMP
python -m graph.reimport --source 'ETL正式数据交接-snap-full-v4/data/snapshots/snap-full-v4' --output docs/evidence/member-c-second-import.json --batch-size 1000
```

只有进程退出码为 0 且回执 `status=passed` 才算完成。回执保存源哈希、代码哈希、完整导入回执、导入前后 13 类实体计数及全部关系类型计数。身份、计数或 ready 状态不符时拒绝执行；中途失败写失败回执，不得当作通过。已有回执不覆盖，复测需换输出文件名；进度文件是辅助记录。长任务异常终止可能留下空报告，这也不代表成功。

二次导入计数一致并不代替查询正确性。重导入成功后，按 `graph/README.md` 生成独立答案并运行 `graph.acceptance`，再交 A/B 做同快照、同参数、同 top_k 和 limit 的联合核对。

## 已有证据及签收边界

2026-12-10 的 `evidence/member-c-integration-benchmark.json` 保存 20 项完整独立答案核对及 120 次预热/测量，`passed=true`；独立源文件校验和答案哈希见 `member-c-integration-reference.json`。页面证据见 `member-c-app-browser.json` 及配套截图。这些是历史 C 端结果，不代表本次服务已恢复，也不代表 A/B 已签收。

接收方记录：执行人、实际主机地址、代码提交、源哈希、启动结果、Q20/血缘入口结果、独立答案报告路径、日期。三引擎对比仍需 A/B 实际环境与结果。

## 2026-12-13 本机续验

Docker Desktop 位于 `C:\Users\Lenovo\AppData\Local\Programs\DockerDesktop`。已启动原容器 `member-c-neo4j`，实测正式快照为 ready 且源哈希一致。本轮真实 Neo4j 图模块 56 项测试全部通过、零跳过，记录在 `evidence/member-c-20261213-tests.txt`。

新增验收工具在独立人工快照上实际完成首次及完整第二次导入，成功回执为 `evidence/member-c-second-import-fixture-verified.json`。旧样本缺少 ready 快照时被正确拒绝，过程失败记录仅保留本地。

正式二次导入已完成：北京时间 2026-12-13 23:40:14 启动，2026-12-14 01:38:37 完成，含完整校验及前后计数核对共耗时 7103.346 秒（约 1 小时 58 分钟）。批大小 10000，`validation_mode=full`，回执 `evidence/member-c-second-import.json` 的 `status=passed`。导入前后 13 类实体计数和 12 种关系类型计数全部一致，最终快照状态为 ready，源 manifest 哈希一致。

随后完成 Q01–Q20 全部独立答案核对，以及每项一次预热、五次测量，共 120 次调用，全部 `status=ok`。报告 `evidence/member-c-second-import-queries.json` 为 `passed=true`、`aborted=false`，源哈希与导入回执一致，代码哈希也一致；整条执行链退出码为 0。Q09 完整核对 12,789 行，Q10 为 14,482 行，Q20 为 2 行；排行榜的完整答案仍指各自 top_k 定义的集合。

2026-12-14 已核对最终回执和退出结果。截图要求的“正式快照完整二次导入验证”已完成；本轮为 C 端验收，A/B 实际联测、三引擎一致性及共同性能实验仍需接收方参与。

## 提交前同步 main（2026-12-14）

已核实远端 main 为 `db3a71990c1ec2046ee378aca98bbf4d3e7445b2`，当前分支快进同步其 8 个提交。同步后全项目回归发现 125 项，109 项通过，16 项因本机缺少 Spark/关系型测试环境跳过；其中图模块真实 Neo4j 测试 56 项全部通过、零跳过。证据为 `evidence/member-c-main-sync-tests.txt`，不替代完整 CI。

按 main 更新后的基准测试框架重新运行正式 Q01–Q20：20 项完整独立答案核对通过，120 次预热/测量均为 ok，进程退出码 0。新回执 `evidence/member-c-main-sync-queries.json` 为 `passed=true`、`aborted=false`。本次不重复导入；图导入器代码与二次导入回执中的哈希一致，正式重复导入证据继续有效。

按 main 更新后的基准测试框架重新运行正式 Q01–Q20：20 项完整独立答案核对通过，120 次预热/测量均为 ok，进程退出码 0。新回执 `evidence/member-c-main-sync-queries.json` 为 `passed=true`、`aborted=false`。本次不重复导入；图导入器代码与二次导入回执中的哈希一致，正式重复导入证据继续有效。
