# 组员 C 图模块验收回执

## C 端接入与交付验收（2026-12-10）

本轮从已合并的 main 创建 feat/member-c-integration。按用户确认，先完成 C 端交付；没有 A/B 正式环境，因此不标记三引擎联合验收通过。PPT 按最新要求暂不制作。

| 任务 | 当前交付与验证 | 后续接收方 |
| --- | --- | --- |
| C01 模型与环境 | 真实 Neo4j 5.26、约束、环境回执和启动说明 | 非作者按说明复现 |
| C02 装载 | 正式快照 ready；样本重跑和失败恢复有回归 | 正式完整二次导入未执行，不宣称完成 |
| C03/C04 查询 | Q01–Q20 按冻结参数完整核对独立答案；排行榜完整指 top_k 定义的范围 | B 在三引擎同参数核对时接收 |
| C05/C06 血缘 | 正式 Q17–Q20、作品来源规则及原始定位已核对；页面截图已检查 | 组长/A 人工演示确认 |
| C07 接入 | graph.query:create_adapter 提供 execute/receipt/cancel/close；统一页面真实调用及血缘入口通过 | A 实际部署签收、B 联合测时 |
| C07 优化 | 使用 B 的 runner 保存 120 次预热/测量；Q11 当前口径两方案交错比较 | 图端结果不能冒充三库性能比较 |
| C08 材料 | 报告章节、优化记录、运行和验收证据已更新 | PPT 暂缓；组长最终整合 |

### 本轮证据

- `evidence/member-c-integration-reference.json`：20 项独立答案回执、源文件校验及答案哈希。
- `evidence/member-c-integration-benchmark.json`：先完整核对，再每项一次预热和五次实测，共120次；保留源 manifest、代码哈希、逐次结果与耗时。
- `evidence/member-c-integration-optimization.json`：Q11 两种写法、当前 top_k、独立答案哈希、执行计划及各五次实测。
- `evidence/member-c-integration-environment.json`：本机 CPU、内存、Docker 镜像及 Neo4j 内存设置白名单。
- `evidence/member-c-app-browser.json` 及对应 desktop/mobile/lineage PNG：真实正式页面、2 行 Q20、源哈希、跳转、快照不一致拒绝及原始定位。
- `evidence/member-c-integration-tests.txt`：99 项中83项通过，16项缺少关系型/Spark环境跳过；图模块51项通过、零跳过。新分支CI尚待提交后执行。

### 接收方复现与签收

A 按 `graph/README.md` 的接入命令启用工厂，保留自己的真实关系型/Spark配置；检查 Q20 的2行、源哈希、独立血缘入口与停机/超时状态。工厂未连接时不得以模拟结果替代。

B 使用同一 snap-full-v4、相同源 manifest、query_id/params/limit、top_k 和计时边界；先比结果（含 coverage、truncated），再比性能。复现本轮 C 冻结请求及独立答案：

```powershell
python -c "import json,pathlib; d=json.loads(pathlib.Path('docs/evidence/member-c-query-cases.json').read_text(encoding='utf-8')); pathlib.Path('data/c-requests.json').write_text(json.dumps([{'query_id':q,'params':p} for q,p in d['cases'].items()]),encoding='utf-8')"
python -m benchmarks.reference --source "ETL正式数据交接-snap-full-v4/data/snapshots/snap-full-v4" --requests data/c-requests.json --output data/c-answers.json --receipt data/c-reference.json
python -m graph.acceptance --cases data/c-answers.json --reference-receipt data/c-reference.json --output data/c-benchmark.json --limit 1000 --repeats 5
python -m graph.optimization --cases data/c-answers.json --reference-receipt data/c-reference.json --snapshot-id snap-full-v4 --output data/c-optimization.json
```

运行前确保 data 目录存在，并配置 GRAPH_*。页面复现使用 `scripts/check_graph_ui.py`，需 Playwright 与 Edge。本轮已通过本机脚本及浏览器验证；未代替他人签收。接收方完成后填写执行人、代码提交、快照哈希、实际结果与日期。

以下为历史阶段记录。涉及当前行为和指标时，以本节及本轮证据为准。

## PR #4 评分边界修正（2026-12-10）

Q09/Q16 不再直接使用 Neo4j 的增量浮点 avg 判断阈值，改为对规范化的 1–5 整数评分求和后除以评论数，仍采用严格大于比较，不增加 epsilon。Q16 无评论作品仍返回 null 均分及 0 条评论。共用查询的 JSONL 分页导出同步修正。

真实 Neo4j 回归先复现了均分恰好为 3、3.125 时错误入选及导出多行，再验证修复。新增用例覆盖阈值相等、上下两侧、3 的相邻浮点阈值、原序/逆序/排序输入、无评论及分页导出。图模块 42 项测试通过、0 跳过；扩大到全项目发现 90 项，74 项通过，16 项因本机缺少 Spark/关系型环境跳过，0 失败、0 错误。记录见 `evidence/member-c-score-review-tests.txt`，该记录不能代替完整 CI。

正式快照逐行核对使用独立 `benchmarks.reference.Reference`，并校验其读取的 JSONL 文件哈希及行数。Q09 默认条件和 Q16 的 min_score=3 均为 12,789 行；Q16 原交接参数为 9 行，无筛选为 15,961 行。四组均完整返回、无截断，columns/rows/coverage 与独立答案一致，并通过统一应用响应校验。作品 tt0013367 的总分为 21、评论数为 7，在严格大于 3 的结果中已排除。

本轮正式结果摘要、完整行集哈希及耗时见 `evidence/member-c-score-review-results.json`；只读复现脚本为 `evidence/member-c-score-review.py`：

```powershell
python docs/evidence/member-c-score-review.py --source "ETL正式数据交接-snap-full-v4/data/snapshots/snap-full-v4" --output data/score-review-results.json
```

运行前配置 GRAPH_* 连接环境变量。旧 `member-c-contract-review-results.json` 中的 Q09 和旧 `member-c-full-queries.json` 中的 Q09/Q16 是修正前历史结果，不再作为评分阈值正确性依据。本轮完整 CI 结果以 PR #4 中本次提交对应的运行记录为准；上述本地测试不代表完整 CI 已通过。

## PR #4 公共契约修正

已同步包含PR #3的main，并在CI中同时保留PostgreSQL、Neo4j与Spark验证。图参数校验复用 `contracts.queries.validate_params`；年份采用左闭右开区间；排行默认top_k=100，top_k定义结果集合，limit才触发truncated。Q06–Q08无匹配时返回请求人物ID和0。

公共Q19为movie_id、version_count、source_page_count、fetched_page_count四列；URL和完整来源信息保留在详情中。公共Q20仅返回source_to_version事件，version_to_movie仍通过详情查看。带coverage的execution_ms包含主查询及coverage完整读取。

修正后的正式Q01/Q02/Q03/Q07/Q09/Q19/Q20结果与新耗时见 `evidence/member-c-contract-review-results.json`，均通过统一服务checked_reply校验；Q19/Q20与已有来源证据逐行核对一致。正式Q20现在是2行。测试使用共享20项样例和B的独立Reference，补充空筛选、空标题、年份上界相等、无人物/无主演及大阈值边界，并经统一服务校验。

下方及旧 `member-c-full-queries.json`、旧性能记录是修正前历史证据，不能作为当前Q19列定义、Q20行数、top_k默认值、truncated或coverage耗时的契约依据。图端使用B的参考实现进行验证，不等于B已签收，也不表示正式三引擎实验已经完成。完整合并CI仍需提交推送后实际运行。

## 最新状态（2026-12-09）

正式快照已于 2026-12-08 23:08（北京时间）导入完成，导入与自动后续验收退出码均为 0。清单 SHA-256 为 `b1571067dbc5cc71a1865b7a140fbc1ed736d1790dfda5b77cc4378b50ad52d3`。本次运行使用完整校验路径，后来新增的 trust 选项没有影响已启动进程。

| 项目 | 当前结论 | 证据 |
| --- | --- | --- |
| 全量导入及节点/关键关系数量核对 | ready；15,961 作品，466,228 有效评论，7,911,684 原始记录，8,666,475 血缘事件 | evidence/member-c-full-import.json |
| Q01–Q20 执行 | 全部 ok；执行成功不等于所有结果独立核对 | evidence/member-c-full-queries.json |
| Q17 分类统计 | 23,574 非电影来源、295,906 对应原始记录；211,733 unknown 来源、7,149,261 对应原始记录 | evidence/member-c-full-followup-checks.json |
| Q18–Q20 | 8 部哈利波特，第一部 2 个来源；来源/规则/原始定位详情已保存 | evidence/member-c-full-harry-potter-detail.json |
| 独立 JSONL 核对 | Q11 前20演员对、Q19 全8部作品的版本和页面数量一致 | evidence/member-c-independent-review.json |
| 正式性能对比 | Q11 两方案各5次、结果一致、计划已保存 | evidence/member-c-q11-comparison.json |
| 交接参数 | 20 项参数、快照和返回上限已冻结 | evidence/member-c-query-cases.json |

Q09、Q10 仅返回前 1000 行；Q11、Q12、Q14、Q15 返回 top_k=20，truncated=true。其余查询本次没有返回截断。不得将这些展示行数写成全库总量。Q04 本次星期一参数返回空集，需要结合首次发现时间口径解释，不能据此声称没有电影。

仍未完成：A/B 三库对比（缺对方执行接口或结果）；成功全量导入后的完整第二次重跑（此前失败重跑和人工样本重跑不替代此项）；全部查询的独立答案核对；正式演示文稿文件与页面视觉验收。

## 测试证据与复现边界

- `evidence/member-c-progress-fix-tests.txt`：38项测试全部通过，包含真实Neo4j测试及文件锁回归测试。
- `evidence/member-c-trust-option-tests.txt`：后续增加显式信任快照选项后运行40项测试，36项通过、4项实机测试跳过。不能称为40项实机测试全部通过。
- 人工样本的重跑、多身份、重复credit、未知主演、Q16空条件、分类来源详情等覆盖由 `tests/test_graph_*.py` 提供；样本重跑不等于正式快照完整二次重跑。
- `evidence/member-c-review.py` 可复现JSONL独立核对和Q11交错测时，需本地正式快照及Neo4j连接。数据包和密码不随代码提交。

开发计划、失败堆栈、实时进度、空校验输出及重复过程日志仅保存在本地，不作为提交证据。历史故障的最终处理已体现在代码与回归测试中。正式验收以本文件引用的成功证据为准。
