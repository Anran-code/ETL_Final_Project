# 查询和统计程序

在本目录执行命令。业务查询为 Q01 至 Q16，溯源为 Q17 至 Q20。参数及结果列见 `contracts/queries.json`，实现见 `relational/query_sql.py`、`spark/query_sql.py`、`graph/queries.py`。查询服务在 `app/`，计时及统计程序在 `benchmarks/`。

## 无需数据库的复核

使用 Python 3.11 或 3.12。以下命令用人工样本检查 20 组独立答案，再从报告所附的正式计时明细重新统计 87 组中位数。复核统计不会连接或运行三库。

```sh
python -B -m unittest discover -s tests -p test_reference.py -v
python -B -m benchmarks.summarize --report ../04_项目报告/实验数据/timing.json --output data/recheck/summary.json --chart data/recheck/latency.svg
```

## 人工样本三库实验

需要 Docker Compose v2 和 Linux 容器。在本机启动独立的 PostgreSQL、Neo4j、Spark master 以及两个 worker。首次运行需要下载镜像和安装依赖。测试服务位于内部网络，示例口令只用于隔离的临时库。

```sh
docker compose -p etl-course-demo -f spark/standalone/compose.yaml build master
docker compose -p etl-course-demo -f spark/standalone/compose.yaml up -d --wait master worker1 worker2 relational graphdb
docker compose -p etl-course-demo -f spark/standalone/compose.yaml run --rm --no-deps driver
docker compose -p etl-course-demo -f spark/standalone/compose.yaml down
```

输出在 `data/b-standalone/fixture.<随机后缀>/`。查看 `workers.json`、`baseline.json`、`materialized.json` 和 `summary.json`。人工样本的 20 个用例与正式数据的 29 组请求分别统计。

## 已有正式快照时启动页面

下列命令使用 PowerShell 7。原实验使用 PostgreSQL 16、Neo4j 5.26 和 Spark 3.5.5。为 Spark 准备 JDK 17。请使用专用测试库，在各终端设置 `RELATIONAL_DSN`、`GRAPH_HTTP_URL`、`GRAPH_USER`、`GRAPH_PASSWORD`。先将正式快照置于 `data/snapshots/snap-full-v4/`，该目录需直接包含 13 份 JSONL 和清单。数据文件与个人连接信息不随作业分发。

```powershell
python -m pip install -r relational/requirements.txt -r spark/requirements.txt -r app/requirements.txt
$src = 'data/snapshots/snap-full-v4'
$out = 'data/reports/' + (Get-Date -Format 'yyyyMMdd-HHmmss')
New-Item -ItemType Directory -Path $out -ErrorAction Stop | Out-Null
if ((Get-FileHash "$src/manifest.json").Hash -ne (Get-FileHash cases/manifest.json).Hash) { throw '清单与正式快照不一致' }
python -m etl.audit $src --output "$out/audit.json"
```

审计通过后再装载。以下使用常规导入入口，适用于空库。图库在线分批导入正式数据可能耗时较长。已有对应仓库可跳过装载。若新建快照，请更换快照编号、源目录和受信任的清单。

```powershell
python -m relational.load --source $src --receipt "$out/relational.json" --method copy
python -m relational.optimize --snapshot-id snap-full-v4 --layout optimized --output "$out/optimized.json"
python -m spark.load --source $src --warehouse data/spark --expected-manifest cases/manifest.json --master 'local[2]'
python -m spark.optimize --warehouse data/spark --snapshot-id snap-full-v4 --master 'local[2]'
python -m graph import $src
```

在一个终端运行 `python -m graph serve snap-full-v4 --port 18765`。在另一个终端设置相同的数据库连接信息，并执行以下命令。

```powershell
$env:APP_SNAPSHOT_ID = 'snap-full-v4'
$env:APP_DATASET_KIND = 'snapshot'
$env:APP_RELATIONAL_ENABLED = '1'
$env:APP_SPARK_WAREHOUSE = (Resolve-Path data/spark).Path
$env:APP_SPARK_MASTER = 'local[2]'
$env:APP_SPARK_LAYOUT = 'materialized'
$env:APP_GRAPH_FACTORY = 'graph.query:create_adapter'
$env:APP_GRAPH_BROWSER_URL = 'http://127.0.0.1:18765'
$env:APP_BENCHMARK_REPORT = (Resolve-Path ../04_项目报告/实验数据/timing.json).Path
$env:APP_TIMEOUT_S = '300'
python -m app.server --host 127.0.0.1 --port 18000
```

访问[本地查询页面](http://127.0.0.1:18000)。用 Q09 比较作品均分，Q19 输入 `harry_potter` 查看 8 部电影，Q20 输入 `tt0241527` 追溯首部电影的两个来源。页面当前耗时来自实时请求，历史统计取自报告附带的明细。

## 重新测量正式快照

回到设置了 `$src`、`$out` 和数据库连接的终端。开始前停止其他查询。先校验独立参考答案，再预热、轮换执行五轮。每条命令成功后再执行下一条。

```powershell
python -m benchmarks.reference --source $src --requests cases/requests.json --output "$out/answers.json" --receipt "$out/reference.json"
python -m benchmarks.three_engines --verify-before-timing --warehouse data/spark --master 'local[2]' --spark-layout materialized --snapshot-id snap-full-v4 --dataset-kind snapshot --cases "$out/answers.json" --reference-receipt "$out/reference.json" --limit 100 --timeout-s 600 --repeats 5 --output "$out/timing.json"
python -m benchmarks.summarize --report "$out/timing.json" --output "$out/summary.json" --chart "$out/latency.svg"
```

原实验使用 20 项主查询和 9 组补充参数，三库合计 87 次完整检查、87 次预热和 435 次实测。每轮必须使用本机的实际资源和同一批次的答案。只在 `complete` 为真时使用汇总结果。
