"""Render measured ETL results as a course-report and handoff chapter."""
import argparse
import json
from pathlib import Path


def render(audit_path, output):
    data = json.loads(Path(audit_path).read_text(encoding='utf-8'))
    def table(mapping):
        return '| 指标 | 实测数量 |\n| --- | ---: |\n' + ''.join(f'| {k} | {v:,} |\n' for k, v in mapping.items())
    hp_rows = ''.join(f"| {r['movie_id']} | {r['title']} | {r['version_count']} | {r['source_page_count']} | {r['fetched_page_count']} | {r['review_count']} |\n" for r in data['harry_potter'])
    first = data['harry_potter'][0] if data['harry_potter'] else None
    first_sources = '\n'.join(f"- `{s['source_key']}` → `{s['version_id']}`；{s['source_url']}" for s in first['sources']) if first else '本快照未识别到系列电影。'
    content = f'''# 组长模块实测结果与交接记录

快照：`{data['snapshot_id']}`。本章由 `python -m etl.report` 根据审计 JSON 生成，数字来自实际运行，不使用人工样本预期值代替。结构/完整性审计：**{'通过' if data['passed'] else '失败'}**。

## 1. 数据处理与质量

{table(data['final_status_counts'])}

最终状态互斥，原始记录数应等于上表五类之和。待判定记录占原始记录的 **{data['final_status_counts'].get('unknown', 0) / max(data['counts'].get('source_record', 0), 1):.2%}**，因此有效电影评论只是已识别子集，不能当作整个原始数据集的完整电影覆盖。以下按来源商品的分类统计原始记录，包括被判重复或非法的记录，不能与最终状态数量混用。

{table(data['raw_record_classification'])}

## 2. 来源与存储交接规模

{table(data['source_classification'])}

{table(data['counts'])}

文件位于 `data/snapshots/{data['snapshot_id']}/`。A/B/C 分别接收同一目录的 manifest 和各实体 JSONL；校验值与字段契约见 manifest 及 `contracts/entities.json`。当前只有组长端审计结果，尚未收到 A/B/C 的数据库装载验收回执。

## 3. 电影字段覆盖

{table(data['coverage'])}

覆盖率分母为 movie_total。演员字段来自主要演职员集合，不保证完整演员表。八部哈利波特的日期与 Daniel Radcliffe 主演身份通过 `contracts/verified_enrichment.json` 中的逐项来源补充；日期采用来源的 Original 院线上映口径，未统一国家/地区，也不代表全球最早首映。其他未知主演、上映月日保持 null；这些缺口必须在相关查询中展示，不能把无覆盖解释为事实为零。

## 4. 哈利波特专项溯源

本快照实际识别到 **{len(data['harry_potter'])} 部**系列作品。版本使用“每 ASIN 一个待核实发行条目”的当前口径；不同 ASIN 是否对应同一个物理发行版本仍需复核。来源页数为商品标识数，成功抓取网页数另列。

| 作品 ID | 名称 | 版本条目 | 来源页面标识 | 已抓取页面 | 有效评论 |
| --- | --- | ---: | ---: | ---: | ---: |
{hp_rows}

按上映年排序的首部已识别作品：**{first['title'] if first else '无'}**。以下各来源归并到该作品层；这是作品归一，不表示它们已被证明属于同一物理版本。

{first_sources}

完整映射依据见本地审计 JSON 的 harry_potter.sources，以及快照中的 lineage_event/link。凭输入文件 SHA 与 source_record.record_locator 可回查评论原值；凭目录证据中的元数据 SHA 与行号可回查商品标题。

## 5. 结论与尚未验收项目

上述审计验证文件未损坏、行数和状态计数一致、关键关联可用；它不能证明所有自动标题匹配都正确。unknown 仍需人工或额外来源判定，推断匹配仍需抽检。上映月日、主演身份、完整演员表和物理发行版本去重尚未形成完整覆盖。组员装载与跨引擎联调尚待接收方执行。

复现方法、数据来源、算法及局限见 [组长模块设计与复现](08-组长模块设计与复现.md)。
'''
    Path(output).write_text(content, encoding='utf-8')


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('audit')
    parser.add_argument('output')
    args = parser.parse_args()
    render(args.audit, args.output)
