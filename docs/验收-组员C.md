# 组员 C 图模块验收回执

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
