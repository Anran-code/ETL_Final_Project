"""Build the five course deliverables from an allowlist, without archiving the repository."""
import argparse
import hashlib
import json
import sys
from pathlib import Path
from zipfile import ZIP_DEFLATED, ZipFile

ROOT = Path(__file__).resolve().parents[2]
HERE = Path(__file__).resolve().parent
DOCS = ROOT / "docs"
EVIDENCE = DOCS / "evidence"
ETL = "01_ETL脚本"
DESIGN = "02_数据存储设计说明"
APP = "03_查询和统计程序"
REPORT = "04_项目报告"
DECK = "05_答辩PPT"
FIXTURE = "tests/fixtures/integration"
SAMPLES = ("snap.txt", "catalog.json", "expected.json", "query_cases.json")

# Keep the execution roots self-contained. The query demo also builds its own small snapshot.
MODULES = {
    "etl": "pipeline audit",
    "contracts": "queries dates",
    "app": "engines history people server service",
    "relational": "load optimize params query query_sql runtime source benchmark",
    "spark": "compare_layouts environment load optimize query query_sql runtime snapshot_schema summary",
    "graph": "__main__ adapter benchmark browser client coverage exporter importer optimization "
             "progress queries query snapshot",
    "benchmarks": "answers compare_relational output reference results run runner summarize "
                  "summary_chart three_engines verification",
}


def graph_schema():
    sys.path.insert(0, str(ROOT))
    try:
        from graph.importer import LABELS
    finally:
        sys.path.pop(0)
    lines = ["// Neo4j 5.26", "CREATE CONSTRAINT snapshot_id IF NOT EXISTS FOR (s:Snapshot) "
             "REQUIRE s.snapshot_id IS UNIQUE;"]
    for label in LABELS.values():
        lines.append(f"CREATE CONSTRAINT {label.lower()}_gid IF NOT EXISTS "
                     f"FOR (n:{label}) REQUIRE n.gid IS UNIQUE;")
    lines.append("CREATE INDEX movie_snapshot IF NOT EXISTS FOR (n:Movie) ON (n.snapshot_id);")
    return ("\n".join(lines) + "\n").encode()


def entries():
    for name in "__init__ run download parallel_download catalog inventory pipeline audit enrich series".split():
        yield ETL + f"/etl/{name}.py", ROOT / "etl" / (name + ".py")
    for name in ("harry_potter", "verified_enrichment", "entities"):
        yield ETL + f"/contracts/{name}.json", ROOT / "contracts" / (name + ".json")
    yield ETL + "/数据来源.json", EVIDENCE / "source_receipts.json"
    yield ETL + "/运行说明.md", HERE / "etl.md"

    for filename in ("数据存储设计说明.pdf", "16-数据存储设计说明.tex"):
        yield DESIGN + "/" + filename.removeprefix("16-"), DOCS / filename
    for path in ("relational/schema.sql", "contracts/entities.json", "spark/snapshot_schema.py"):
        yield DESIGN + "/" + path, ROOT / path
    yield DESIGN + "/graph/schema.cypher", graph_schema()
    test_dir = DESIGN + "/数据表测试用例/"
    yield test_dir + "check_tables.py", HERE / "check_tables.py"
    for filename in SAMPLES:
        yield test_dir + "fixtures/integration/" + filename, ROOT / FIXTURE / filename

    yield APP + "/运行说明.md", HERE / "queries.md"
    for module, names in MODULES.items():
        for name in ["__init__", *names.split()]:
            path = f"{module}/{name}.py"
            yield APP + "/" + path, ROOT / path
    for path in (
        "contracts/entities.json", "contracts/queries.json", "contracts/query-result.schema.json",
        "relational/schema.sql", "relational/requirements.txt", "spark/requirements.txt",
        "app/requirements.txt", "app/requirements-qa.txt", "app/static/app.js", "app/static/app.css",
        "app/static/docs.html", "app/static/docs.js", "app/static/favicon.svg", "app/static/index.html",
        "scripts/check_three_engine_ui.py", "scripts/check_three_engines.py", "scripts/verify_spark_workers.py",
        "spark/standalone/Dockerfile", "spark/standalone/compose.yaml", "spark/standalone/score_fixture.py",
        "tests/test_reference.py",
    ):
        yield APP + "/" + path, ROOT / path
    for filename in SAMPLES:
        yield APP + f"/{FIXTURE}/{filename}", ROOT / FIXTURE / filename
    yield APP + "/cases/requests.json", EVIDENCE / "b-handoff-requests.json"
    yield APP + "/cases/manifest.json", EVIDENCE / "snap-full-v4-manifest.json"
    # The optional 29-case demonstration uses the frozen request set directly.
    driver = "spark/standalone/run_fixture.sh"
    command = 'python -m benchmarks.handoff --requests > "$out/requests.json"'
    script = (ROOT / driver).read_text(encoding="utf-8")
    if script.count(command) != 1:
        raise ValueError("Unexpected fixture driver. Check the request source.")
    yield APP + "/" + driver, script.replace(command, 'cp cases/requests.json "$out/requests.json"').encode()

    for filename in ("项目报告.pdf", "15-项目报告.tex"):
        yield REPORT + "/" + filename.removeprefix("15-"), DOCS / filename
    for target, source in (
        ("关系库优化", "a04-full-comparison"), ("Spark优化", "b-snap-full-v4/summary"),
        ("图数据库优化", "member-c-integration-optimization"),
        ("timing", "joint/timing"), ("summary", "joint/summary"),
        ("http", "joint/http"), ("browser", "joint/browser"),
    ):
        yield REPORT + "/实验数据/" + target + ".json", EVIDENCE / (source + ".json")
    yield DECK + "/全组答辩.pptx", DOCS / "全组答辩.pptx"


def build(output):
    receipt = json.loads((EVIDENCE / "joint/delivery.json").read_bytes())
    payload = {}
    for target, src in entries():
        if target in payload:
            raise ValueError(f"Duplicate archive entry: {target}")
        data = src if isinstance(src, bytes) else src.read_bytes()
        if isinstance(src, Path) and src.parent == DOCS:
            if hashlib.sha256(data).hexdigest() != receipt["files"][src.name]["sha256"]:
                raise ValueError(f"Review changed deliverable before packaging: {src.name}")
        if target.endswith(".py"):
            compile(data, target, "exec")
        if target.endswith(".json"):
            json.loads(data)
        payload[target] = data
    output.parent.mkdir(parents=True, exist_ok=True)
    with ZipFile(output, "x", compression=ZIP_DEFLATED, compresslevel=6) as archive:
        for path in sorted(payload):
            archive.writestr(path, payload[path])
    with ZipFile(output) as archive:
        if archive.testzip() or any(archive.read(p) != data for p, data in payload.items()):
            raise ValueError("Invalid archive")
    print(output, len(payload), "files", hashlib.sha256(output.read_bytes()).hexdigest())


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path, help="Path for a new course submission ZIP")
    build(parser.parse_args().output)
