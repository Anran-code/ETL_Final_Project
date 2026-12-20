"""用七条人工记录离线复测 ETL 输出。只依赖 Python 标准库。"""
import json
import sys
from collections import Counter, defaultdict
from pathlib import Path
from tempfile import TemporaryDirectory


SCRIPT = Path(__file__).resolve()
ROOT = SCRIPT.parents[2]
PACKAGE = ROOT / "01_ETL脚本"
PROJECT = PACKAGE if (PACKAGE / "etl" / "pipeline.py").is_file() else ROOT
FIXTURE = (SCRIPT.parent if PROJECT == PACKAGE else ROOT / "tests") / "fixtures" / "integration"
COUNTS = dict(movie=2, version=3, source_item=6, person=4, credit=7, genre=2, movie_genre=3,
              user=3, review=3, source_record=7, lineage_event=23, lineage_link=33, batch=1)
# 子表字段与被引用表的单列主键同名。血缘实体的多态引用单独检查。
REFERENCES = {
    "version": ("movie",), "source_item": ("version",), "credit": ("movie", "person"),
    "movie_genre": ("movie", "genre"), "source_record": ("source_item",),
    "review": ("source_record", "source_item", "user"), "lineage_event": ("batch",),
    "lineage_link": ("lineage_event",),
}


def equal(test, actual, expected):
    if actual != expected:
        raise ValueError(f"{test}，实际为 {actual!r}，预期为 {expected!r}")


def check_keys(tables, entities):
    index = {}
    for name, rows in tables.items():
        fields = entities[name]["fields"]
        keys = entities[name]["primary_key"]
        seen = set()
        for row in rows:
            equal(f"{name} 字段", set(row), set(fields))
            key = tuple(row[k] for k in keys)
            equal(f"{name} 主键非空", all(v not in (None, "") for v in key), True)
            seen.add(key)
        equal(f"{name} 主键唯一", len(seen), len(rows))
        if len(keys) == 1:
            index[name] = {row[keys[0]]: row for row in rows}
    for child, parents in REFERENCES.items():
        for parent in parents:
            field, = entities[parent]["primary_key"]
            for row in tables[child]:
                if row[field] is None and entities[child]["fields"][field].endswith("|null"):
                    continue
                equal(f"{child}.{field} 外键 {row[field]}", row[field] in index[parent], True)
    return index


def check_lineage(tables, index):
    # 6 次来源分类、7 次记录判定各只有一条输入。其余 4+3+3 次各有一条输入和一条输出。
    links = defaultdict(list)
    for link in tables["lineage_link"]:
        kind, target = link["entity_type"], link["entity_id"]
        equal(f"血缘目标 {kind}/{target}", target in index.get(kind, {}), True)
        links[link["event_id"]].append((link["direction"], kind, target))
    actual = Counter((event["operation"], tuple(sorted(links[event["event_id"]])))
                     for event in tables["lineage_event"])
    expected = Counter()
    for op, child, parent in [("classification", "source_item", None),
                              ("review_decision", "source_record", None),
                              ("source_to_version", "source_item", "version"),
                              ("version_to_movie", "version", "movie")]:
        for key, row in index[child].items():
            edge = [("input", child, key)]
            if parent:
                target = row[parent + "_id"]
                if target is None:
                    continue
                edge.append(("output", parent, target))
            expected[op, tuple(edge)] += 1
    for key, row in index["review"].items():
        expected["record_to_review", (("input", "source_record", row["source_record_id"]),
                                      ("output", "review", key))] += 1
    equal("缺少的血缘关联", expected - actual, Counter())
    equal("多余的血缘关联", actual - expected, Counter())


def main():
    sys.dont_write_bytecode = True
    sys.path.insert(0, str(PROJECT))
    from etl.pipeline import build_snapshot

    expected = json.loads((FIXTURE / "expected.json").read_bytes())
    contract = json.loads((PROJECT / "contracts" / "entities.json").read_bytes())
    with TemporaryDirectory() as tmp:
        out = Path(tmp) / "snapshot"
        build_snapshot(FIXTURE / "snap.txt", FIXTURE / "catalog.json", out, "fixture-table-check")
        manifest = json.loads((out / "manifest.json").read_bytes())
        tables = {name: [json.loads(line) for line in (out / f"{name}.jsonl").read_bytes().splitlines()]
                  for name in contract["entities"]}
    equal("清单计数", manifest["counts"], COUNTS)
    equal("实体行数", {name: len(rows) for name, rows in tables.items()}, COUNTS)
    equal("批次状态", tables["batch"][0]["status"], "complete")
    print("通过  13 张表共 97 行，实际行数与清单、人工预期一致")
    index = check_keys(tables, contract["entities"])
    print("通过  全部主键唯一且非空，12 组普通外键均有效")

    records = tables["source_record"]
    statuses = Counter(r["final_status"] for r in records)
    equal("状态守恒", sum(statuses.values()), expected["records"])
    equal("最终状态", statuses, expected["statuses"])
    equal("清单状态", manifest["final_status_counts"], expected["statuses"])
    kept = [r["source_record_id"] for r in records if r["final_status"] == "retained"]
    equal("保留记录与评论一一对应", Counter(r["source_record_id"] for r in tables["review"]), Counter(kept))
    print("通过  7 条原始记录中保留 3 条，非电影、未判定、重复、无效各 1 条")

    sources = index["source_item"]
    equal("来源与版本", {s["source_key"]: s["version_id"] for s in sources.values()},
          {f"B{i:09d}": v for i, v in enumerate(["v1", "v1", "v2", "v3", None, None], 1)})
    scores = defaultdict(list)
    for review in tables["review"]:
        record = index["source_record"][review["source_record_id"]]
        equal("评论与原始记录来源", review["source_item_id"], record["source_item_id"])
        source = sources[review["source_item_id"]]
        equal("保留评论来源分类", source["classification"], "movie")
        movie = index["version"][source["version_id"]]["movie_id"]
        scores[movie].append(review["score"])
    equal("各作品评分", {m: sorted(v) for m, v in scores.items()}, {"m1": [3, 5], "m2": [4]})
    equal("跨版本均分", {m: sum(v) / len(v) for m, v in scores.items()}, expected["movie_average_score"])
    print("通过  6 个来源关联 3 个版本，m1 均分为 (5+3)/2=4，m2 均分为 4")
    check_lineage(tables, index)
    print("通过  23 个血缘事件、33 条输入输出关联均匹配，临时结果已清理")


if __name__ == "__main__":
    try:
        main()
    except (ValueError, KeyError, OSError, ImportError) as error:
        sys.exit(f"测试失败  {error}")
