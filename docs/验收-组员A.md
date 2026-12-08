# 组员 A 接收回执：A01–A03

验收日期：2026-12-07（Asia/Singapore）。接收组长的 v1.1 字段契约与 `tests/fixtures/integration/` 人工样本，在分支 `member-a/a01-a03-relational` 实现并验证。实现文件 SHA-256 见[环境证据](evidence/a01-relational-environment.json)，提交记录由该分支的 Git 历史追踪。

后续记录：A01–A03 已提交为 `4110e92`。2026-12-08 分支重命名为 `member-a/relational-and-query-app`，后续服务、界面与基准入口进展见[文档 14](14-组员A-统一服务与查询工作台.md)。本回执保留原阶段验收范围。

- 快照：`fixture-a-v1`，Schema `v1.1`，规则 `snap-imdb-v3`。
- manifest SHA-256：`bf0e4423d630f8b2e8502e8858ecff43285db476de72333c423d919475c6fa34`。
- 运行环境：Windows 主机、Docker Linux 容器；openGauss 7.0.0-RC3 build 01b7e318，PG 兼容模式、UTF8、UTC；Python 3.10 / psycopg2 2.9.9。完整版本与镜像摘要见环境证据。
- 输入文件逐条验证字段类型、SHA-256、行数；数据库主外键、评论与 retained 原始记录对应、五类状态守恒、多态血缘引用检查通过。
- 全新卷的 Compose 启动和自动创建数据库已实测，重跑不重复插入；坏包整批回滚，旧快照继续可查。

| 实体 | 导入行数 |
| --- | ---: |
| movie | 2 |
| version | 3 |
| source_item | 6 |
| person | 4 |
| credit | 7 |
| genre | 2 |
| movie_genre | 3 |
| user | 3 |
| review | 3 |
| source_record | 7 |
| lineage_event | 23 |
| lineage_link | 33 |
| batch | 1 |

人工样本 Q01–Q20 的实际列、结果行和覆盖信息全部与共享 `query_cases.json` 一致；[查询与装载证据](evidence/a01-a03-relational-fixture.json)保留逐项结果。7 个关系型测试全部通过；[回归记录](evidence/a01-a03-relational-tests.json)另记录现有 Spark 测试因本机缺 pyspark 而跳过，未称为完整 CI 通过。

结论：A01–A03 人工集阶段通过。正式冻结快照未在本工作区交付，真实数据与哈利波特专项、三系统联合验收待执行。A04–A08 的优化、服务、页面、联调及最终材料尚未完成；运行入口与设计见[模块文档](13-组员A-关系型仓库A01-A03.md)。
