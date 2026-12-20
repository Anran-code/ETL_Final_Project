# 组员 A 接收与联调记录

本页保留模块实验的原始结论。全组正式快照的复测进度和证据以[交接记录](交接记录.md)和[正式联测与复现](17-正式联测与复现.md)为准。

负责人：徐之涵（2351428）。本轮负责接收 B/C 适配器、验证统一服务和页面，收集 A08 数据与交接证据；不制作 PPT。

## 已有关系型交付

正式快照为 `snap-full-v4`，源 manifest SHA-256 为 `b1571067dbc5cc71a1865b7a140fbc1ed736d1790dfda5b77cc4378b50ad52d3`。

- 13 个实体的来源接收、数据库计数、基线与优化布局、完整 SQL 20/20 和 HTTP 20/20 见[关系型报告](13-关系型仓库与查询应用报告.md)及 `evidence/a02-full-*.json`、`evidence/a03-full-*.json`。
- 优化前后逐次测量、执行计划、存储和构建代价见 `evidence/a04-full-*.json`，适用于原记录的参数与代码版本。
- 上轮审查修复与正式答案复验见 `evidence/a09-review-fixes.json`。这些历史记录不冒充本轮新执行的实验。

## 本轮接收范围

C 在 PR #5 提供 `graph.query:create_adapter`，包含 `execute/receipt/cancel/close`。A 复用该工厂及 B 的 `SparkAdapter`，通过应用的 `configured_service()` 验证真实调用；不修改其他成员的查询和存储实现。

新增 `scripts/check_three_engines.py`：独立答案必须带相符的快照、答案文件 SHA-256 和源 manifest，且覆盖 Q01–Q20。每次 HTTP 请求对三引擎使用相同参数、快照和上限，核对答案、顺序、coverage、truncated 和来源。额外检查截断前缀、空结果、非法参数、错误快照、图端真实断连及恢复。

新增 `scripts/check_three_engine_ui.py`：在真实浏览器检查全部查询、三份结果页签、三张耗时卡和三条图表、来源哈希、空结果、清空条件后的默认值、血缘入口、原始记录定位、快照拒绝和桌面/移动布局。截图需与结果一起保留。

CI 在原来的严格无跳过回归后，装载同一人工输入到关系型与图数据库，复用 Spark Parquet，重新生成独立答案，再执行三引擎 HTTP 验收。CI 的 PostgreSQL 是兼容性测试；本机 openGauss 实测另外记录。

## 执行结果

执行日期：2026-12-11；代码基于 `08ac3fd`，具体源码指纹保存在实测回执。接收人为组员 A 徐之涵，测试由其工作区自动执行。

人工快照为 `fixture-a-v1`、Schema v1.1，源 manifest SHA-256 为 `bf0e4423d630f8b2e8502e8858ecff43285db476de72333c423d919475c6fa34`。同一份输入包含 2 部作品、3 个版本、6 个来源、3 条有效评论和 7 条原始记录；13 个实体的输入计数、Parquet 回执及实际环境在下列环境文件保留。

| 检查 | 结果 | 证据 |
| --- | --- | --- |
| 三引擎 Q01–Q20 HTTP | 20/20，均为三引擎 match；对独立答案逐项核对 | [实际接收](evidence/a10-three-engine-fixture.json)、[独立答案回执](evidence/a10-three-engine-reference.json) |
| 边界与故障 | 6/6：截断前缀、空集、非法参数、错误快照、图端断连及恢复 | 同一 HTTP 回执中的 probes |
| 真实浏览器 | 22/22 次实际请求，0 浏览器错误；三个结果页签与三个耗时均显示 | [Edge 记录](evidence/a10-three-engine-browser.json) |
| 血缘与视觉 | 跳转到同一快照；错误快照返回 409；3 个来源及其原始定位可回查；桌面/移动无页面横向溢出，截图已核看 | [桌面](evidence/a10-three-engine-browser-desktop.png)、[移动](evidence/a10-three-engine-browser-mobile.png)、[血缘](evidence/a10-three-engine-browser-lineage.png) |
| 环境与资源 | 本机真实 openGauss 7.0.0-RC3、Spark 3.5.5/Java 17、Neo4j 5.26.0；单机 Docker | [白名单环境记录](evidence/a10-three-engine-environment.json) |
| 完整严格回归 | 101/101，通过；0 跳过、0 失败、0 错误、0 缺失必测项；包含真实三引擎测试 | [本机回归](evidence/a10-three-engine-regression.json) |

Q20 的人工结果为 3 条来源到版本映射；它与正式哈利波特第一部的 2 个来源属于不同输入。上述耗时是单次实时查询记录，未用于比较引擎性能优劣。完整回归另行记录，不与这 20 项查询或 22 次浏览器请求混为同一统计单位。

本机回归不是远程 GitHub Actions 运行；远程检查由后续 PR 实际触发。当前结论：B/C 人工数据适配器接收和统一页面联调通过，正式联合验收尚待三方正式仓库可访问后执行。

## 正式交接边界

人工样本通过只证明接入与功能，不证明正式数据三引擎一致或性能优劣。正式签收还需要 B 发布正式 Spark 仓库、C 提供可连接的正式图仓库，三方使用同一份 `snap-full-v4` 和同参数独立答案共同执行。B 主导跨引擎性能实验；A 提供现有关系型入口和优化记录，并检查正式页面展示。正式哈利波特仍使用真实作品 ID，不能以人工系列替代。

A08 本轮保留查询与联调数据、截图、环境记录及运行说明供组长汇总；PPT 按当前安排不制作。
