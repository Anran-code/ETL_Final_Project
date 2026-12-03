"""Compare the two Spark layouts against independent fixture answers."""
import argparse
import json
from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4

from spark.query import SparkAdapter, validate_params
from spark.query_sql import COVERAGE, QUERIES
from spark.runtime import open_session
from spark.summary import build_summary
from etl.pipeline import file_hash


CASES = Path(__file__).resolve().parents[1] / "tests/fixtures/integration/query_cases.json"
AFFECTED = {"Q09", "Q10", "Q14", "Q15", "Q16"}
MEASURED = ("Q09", "Q14")
LIMIT = 100


def checked_run(adapter, case):
    response = adapter.execute(case["query_id"], case["params"], adapter.snapshot_id, LIMIT)
    if response["status"] != "ok":
        raise ValueError(f'{case["query_id"]} failed: {response["error"]}')
    if (response["truncated"] or response["row_count"] != len(case["rows"])
            or any(response[field] != case[field] for field in ("rows", "columns", "coverage"))):
        raise ValueError(f'{adapter.layout} {case["query_id"]} differs from the fixture answer')
    return response


def physical_plans(adapter, case):
    """Capture pre-action physical plans, including the timed coverage action."""
    query_id = case["query_id"]
    params = validate_params(query_id, case["params"], adapter.snapshot_id)
    main = adapter.session.sql(QUERIES[query_id], args=params).limit(LIMIT + 1)
    frames = {"rows": main}
    if query_id in COVERAGE:
        frames["coverage"] = adapter.session.sql(COVERAGE[query_id], args=params).limit(1)
    return {name: frame._jdf.queryExecution().executedPlan().toString().splitlines()
            for name, frame in frames.items()}


def compare_fixture(session, warehouse, snapshot_id):
    cases = {case["query_id"]: case for case in json.loads(CASES.read_text(encoding="utf-8"))}
    baseline = SparkAdapter(session, warehouse, snapshot_id)
    receipt = build_summary(baseline)
    materialized = SparkAdapter(session, warehouse, snapshot_id, layout="materialized")
    materialized.prepare()
    layouts = (baseline, materialized)
    report = {
        "run_id": uuid4().hex, "started_at": datetime.now(timezone.utc).isoformat(),
        "code_sha256": {name: file_hash(Path(__file__).with_name(name)) for name in (
            "query.py", "query_sql.py", "summary.py", "compare_layouts.py")},
        "snapshot_id": snapshot_id, "source_manifest_sha256": receipt["source_manifest_sha256"],
        "definition_sha256": receipt["definition_sha256"], "spark_version": session.version,
        "master": session.sparkContext.master, "limit": LIMIT,
        "shuffle_partitions": materialized.session.conf.get("spark.sql.shuffle.partitions"),
        "cache_state": "warmed session; no explicit Spark cache; OS cache not cleared",
        "correctness_queries": sorted(AFFECTED), "measured_queries": list(MEASURED),
        "params": {q: cases[q]["params"] for q in sorted(AFFECTED)},
        "baseline_parquet_bytes": sum(f["bytes"] for f in baseline.receipt["files"]),
        "baseline_parquet_files": len(baseline.receipt["files"]),
        "aggregate_parquet_bytes": sum(f["bytes"] for f in receipt["files"]),
        "aggregate_parquet_files": len(receipt["files"]), "aggregate_rows": receipt["movie_rows"],
        "build_and_check_ms": receipt["build_and_check_ms"], "runs": [], "plans": {},
    }

    def run(adapter, query_id, phase, repeat):
        result = checked_run(adapter, cases[query_id])
        report["runs"].append({"layout": adapter.layout, "query_id": query_id,
                               "phase": phase, "repeat": repeat, "status": result["status"],
                               "row_count": result["row_count"], "execution_ms": result["execution_ms"]})

    for adapter in layouts:
        for query_id in sorted(AFFECTED):
            run(adapter, query_id, "warmup", 0)
        report["plans"][adapter.layout] = {
            q: physical_plans(adapter, cases[q]) for q in MEASURED
        }
    for repeat in range(1, 6):
        for query_id in MEASURED:
            for adapter in (layouts if repeat % 2 else reversed(layouts)):
                run(adapter, query_id, "measurement", repeat)
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--warehouse", required=True)
    parser.add_argument("--snapshot-id", required=True)
    parser.add_argument("--master")
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()
    with open_session(args.master, "compare-movie-review-layouts") as session:
        report = compare_fixture(session, args.warehouse, args.snapshot_id)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()
