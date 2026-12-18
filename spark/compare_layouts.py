"""Verify full Spark layout results, then measure a fixed return limit on both layouts."""
import argparse
import json
from datetime import datetime, timezone
from pathlib import Path
from time import perf_counter
from uuid import uuid4

from benchmarks.answers import FIXTURE, dataset_kind, load_answers
from benchmarks.output import validate_report_output
from benchmarks.results import assess
from spark.query_sql import COVERAGE, QUERIES
from etl.pipeline import file_hash


AFFECTED = {"Q09", "Q10", "Q14", "Q15", "Q16"}
MEASURED = ("Q09", "Q14")
LIMIT = 100


def checked_run(adapter, case, limit):
    response = adapter.execute(case["query_id"], case["params"], adapter.snapshot_id, limit)
    check = assess(response, case, adapter.snapshot_id, "spark", adapter.receipt["schema_version"], limit,
                   ordered=True)
    return {**check, "limit": limit, "truncated": response["truncated"]}


def physical_plans(adapter, case, limit):
    """Capture pre-action physical plans, including the timed coverage action."""
    from spark.query import validate_params

    query_id = case["query_id"]
    params = validate_params(query_id, case["params"], adapter.snapshot_id)
    main = adapter.session.sql(QUERIES[query_id], args=params).limit(limit + 1)
    frames = {"rows": main}
    if query_id in COVERAGE:
        frames["coverage"] = adapter.session.sql(COVERAGE[query_id], args=params).limit(1)
    return {name: frame._jdf.queryExecution().executedPlan().toString().splitlines()
            for name, frame in frames.items()}


def compare_layouts(session, warehouse, snapshot_id, *, cases_path=None, receipt_path=None, limit=LIMIT,
                    kind="unverified"):
    from spark.query import INT_MAX, SparkAdapter
    from spark.summary import build_summary

    if type(limit) is not int or not 1 <= limit < INT_MAX:
        raise ValueError("limit must be a positive integer below 2147483647")
    kind = dataset_kind(snapshot_id, kind)
    started_at = datetime.now(timezone.utc).isoformat()
    baseline = SparkAdapter(session, warehouse, snapshot_id)
    baseline.prepare()
    cases, reference = load_answers(cases_path, receipt_path, snapshot_id,
                                    manifest_sha256=baseline.receipt["source_manifest_sha256"],
                                    required_query_ids=AFFECTED)
    start = perf_counter()
    receipt = build_summary(baseline)
    summary_prepare_ms = (perf_counter() - start) * 1000
    materialized = SparkAdapter(session, warehouse, snapshot_id, layout="materialized")
    materialized.prepare()
    layouts = (baseline, materialized)
    root = Path(__file__).resolve().parents[1]
    code = {name: file_hash(root / name) for name in (
        "spark/query.py", "spark/query_sql.py", "spark/summary.py", "spark/load.py",
        "spark/runtime.py", "spark/compare_layouts.py", "benchmarks/answers.py",
        "benchmarks/results.py", "benchmarks/output.py", "contracts/queries.py", "contracts/queries.json")}
    report = {
        "run_id": uuid4().hex, "started_at": started_at, "code_sha256": code,
        "schema_version": baseline.receipt["schema_version"],
        "snapshot_id": snapshot_id, "source_manifest_sha256": receipt["source_manifest_sha256"],
        "definition_sha256": receipt["definition_sha256"], "spark_version": session.version,
        "master": session.sparkContext.master, "limit": limit,
        "answer_sha256": reference["answer_sha256"], "reference_receipt": reference, "dataset_kind": kind,
        "passed": True,
        "shuffle_partitions": materialized.session.conf.get("spark.sql.shuffle.partitions"),
        "cache_state": "warmed session; no explicit Spark cache; OS cache not cleared",
        "correctness_queries": sorted(AFFECTED), "measured_queries": list(MEASURED),
        "baseline_parquet_bytes": sum(f["bytes"] for f in baseline.receipt["files"]),
        "baseline_parquet_files": len(baseline.receipt["files"]),
        "aggregate_parquet_bytes": sum(f["bytes"] for f in receipt["files"]),
        "aggregate_parquet_files": len(receipt["files"]), "aggregate_rows": receipt["movie_rows"],
        "build_and_check_ms": receipt["build_and_check_ms"],
        "build_time_source": "Original build recorded in the immutable aggregate receipt",
        "summary_prepare_ms": summary_prepare_ms,
        "plan_stage": "Pre-action physical plan for the measured limit", "runs": [], "plans": [],
    }

    return run_comparison(report, layouts, cases, limit)


def run_comparison(report, layouts, cases, limit):
    affected = list(enumerate(case for case in cases if case["query_id"] in AFFECTED))
    report["cases"] = [{"case_index": i, "query_id": c["query_id"], "params": c["params"],
                        "expected_rows": len(c["rows"])} for i, c in affected]
    measured = [(i, c) for i, c in affected if c["query_id"] in MEASURED]

    def run(adapter, index, case, phase, repeat, return_limit):
        check = checked_run(adapter, case, return_limit)
        report["runs"].append({"layout": adapter.layout, "query_id": case["query_id"],
                               "case_index": index, "phase": phase, "repeat": repeat, **check})
        if check["status"] != "ok":
            report["passed"] = False

    for adapter in layouts:
        for index, case in affected:
            run(adapter, index, case, "full_validation", 0, max(1, len(case["rows"])))
    if not report["passed"]:
        return report
    for adapter in layouts:
        for index, case in measured:
            run(adapter, index, case, "warmup", 0, limit)
            report["plans"].append({"layout": adapter.layout, "case_index": index, "query_id": case["query_id"],
                                    "limit": limit, "plans": physical_plans(adapter, case, limit)})
    if not report["passed"]:
        return report
    for repeat in range(1, 6):
        for index, case in measured:
            for adapter in (layouts if repeat % 2 else reversed(layouts)):
                run(adapter, index, case, "measurement", repeat, limit)
                if not report["passed"]:
                    return report
    return report


compare_fixture = compare_layouts


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--warehouse", required=True)
    parser.add_argument("--snapshot-id", required=True)
    parser.add_argument("--master")
    parser.add_argument("--cases", type=Path, help="complete independent answers for this snapshot")
    parser.add_argument("--reference-receipt", type=Path, help="receipt from benchmarks.reference for --cases")
    parser.add_argument("--dataset-kind", choices=("artificial", "snapshot", "unverified"), default="unverified")
    parser.add_argument("--limit", type=int, default=LIMIT, help="rows returned in each timed measurement")
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args(argv)
    try:
        validate_report_output(args.output, args.warehouse, args.cases or FIXTURE, args.reference_receipt)
    except ValueError as error:
        parser.error(str(error))

    from spark.runtime import open_session

    with open_session(args.master, "compare-movie-review-layouts") as session:
        report = compare_layouts(session, args.warehouse, args.snapshot_id, cases_path=args.cases,
                                 receipt_path=args.reference_receipt, limit=args.limit, kind=args.dataset_kind)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(report, indent=2, allow_nan=False) + "\n", encoding="utf-8")
    return 0 if report["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
