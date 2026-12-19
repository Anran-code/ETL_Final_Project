"""Verify Spark through the query application's HTTP endpoints and validate its historical timings."""
import argparse
import hashlib
import json
import os
import sys
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from benchmarks.answers import load_answers
from benchmarks.handoff import EVIDENCE
from benchmarks.output import validate_report_output
from benchmarks.results import assess, canonical
from benchmarks.summarize import read_report
from benchmarks.three_engines import write_report
from contracts.queries import QUERIES, validate_params
from scripts.check_three_engines import environment

SNAPSHOT = "snap-full-v4"
LIMIT = 100
LAYOUTS = {"baseline", "materialized"}


def digest(value):
    return hashlib.sha256(canonical(value).encode("utf-8")).hexdigest()


def load_history(report_path, summary_path, cases, receipt):
    report = read_report(report_path)
    summary = json.loads(summary_path.read_bytes())
    # The path recorded by the producing container may differ from this checkout.
    archived, = summary["reports"]
    if (summary["complete"] is not True or summary["dataset_kind"] != "snapshot"
            or canonical(dict(archived, report_path=None)) != canonical(dict(report, report_path=None))):
        raise ValueError("Archived summary differs from the original timing report")
    targets = report["targets"]
    expected_cases = [dict(query_id=c["query_id"], params=c["params"], answer_sha256=digest(c)) for c in cases]
    if (not report["complete"] or report["dataset_kind"] != "snapshot" or report["snapshot_id"] != SNAPSHOT
            or report["source_manifest_sha256"] != receipt["source_manifest_sha256"]
            or report["answer_sha256"] != receipt["answer_sha256"] or report["schema_version"] != "v1.1"
            or canonical(report["cases"]) != canonical(expected_cases) or report["limit"] != LIMIT
            or report["repeats"] != 5 or set(targets) != LAYOUTS
            or any(targets[name]["engine"] != "spark" or targets[name]["layout"] != name for name in targets)):
        raise ValueError("Timing report does not describe both Spark layouts and the supplied workload")
    return report


def history_matches(body, report):
    groups = [{k: row[k] for k in ("target", "case_index", "query_id", "params", "median_ms")}
              | {"samples": len(row["measurements"])} for row in report["rows"]]
    fields = ("snapshot_id", "source_manifest_sha256", "started_at", "cache_state", "repeats", "dataset_kind", "passed")
    # Compare the multiset, retaining duplicate entries, parameter cases and target labels.
    return (body.get("status") == "ok" and all(canonical(body.get(k)) == canonical(report[k]) for k in fields)
            and sorted(map(canonical, body.get("summary", []))) == sorted(map(canonical, groups)))


def check_live(body, case, index, source):
    items = body["results"]
    if [r.get("engine") for r in items] != ["relational", "spark", "graph"]:
        raise ValueError("Unexpected HTTP engine response list")
    relational, spark, graph = items
    checked = assess(spark, case, SNAPSHOT, "spark", "v1.1", LIMIT, ordered=True)
    disabled = all(r["status"] == "error" and (r["error"] or {}).get("code") == "ENGINE_NOT_CONFIGURED"
                   and r["execution_ms"] is None and not r["rows"] for r in (relational, graph))
    passed = (checked["status"] == "ok" and spark["source_manifest_sha256"] == source and disabled
              and body["comparison"]["status"] == "insufficient" and body["limit"] == LIMIT
              and body["dataset_kind"] == "snapshot" and body["snapshot_id"] == SNAPSHOT
              and body["query_id"] == case["query_id"]
              and canonical(body["params"]) == canonical(validate_params(case["query_id"], case["params"], SNAPSHOT)))
    return dict(case_index=index, query_id=case["query_id"], params_sha256=digest(case["params"]), passed=passed,
                expected_total_rows=len(case["rows"]), returned_rows=checked["row_count"],
                truncated=spark["truncated"], live_execution_ms=checked["execution_ms"],
                result_sha256=checked["result_sha256"])


def run(args):
    warehouse = os.getenv("APP_SPARK_WAREHOUSE")
    if not warehouse:
        raise ValueError("Set APP_SPARK_WAREHOUSE to the published Spark warehouse")
    manifest = EVIDENCE / "snap-full-v4-manifest.json"
    workload = EVIDENCE / "b-handoff-requests.json"
    validate_report_output(args.output, warehouse, args.cases, args.reference_receipt, args.report, args.summary,
                           manifest, workload)
    source = hashlib.sha256(manifest.read_bytes()).hexdigest()
    cases, reference = load_answers(args.cases, args.reference_receipt, SNAPSHOT, manifest_sha256=source,
                                    required_query_ids=QUERIES)
    if canonical([{"query_id": c["query_id"], "params": c["params"]} for c in cases]) != canonical(
            json.loads(workload.read_bytes())):
        raise ValueError("Expected the frozen 29 candidate requests in their recorded order")
    report = load_history(args.report, args.summary, cases, reference)
    from fastapi.testclient import TestClient
    from app.server import create_app

    with environment(APP_SNAPSHOT_ID=SNAPSHOT, APP_DATASET_KIND="snapshot", APP_RELATIONAL_ENABLED="0",
                     APP_GRAPH_FACTORY="", APP_BENCHMARK_REPORT=str(args.report.resolve()),
                     APP_TIMEOUT_S=os.getenv("APP_TIMEOUT_S", "120")):
        with TestClient(create_app()) as client:
            config = client.get("/api/config").json()
            if (config["snapshot_id"] != SNAPSHOT or config["dataset_kind"] != "snapshot"
                    or [e["engine"] for e in config["engines"] if e["configured"]] != ["spark"]):
                raise ValueError("Expected only the Spark adapter in the live configuration")
            results = []
            for index, case in enumerate(cases):
                request = dict(query_id=case["query_id"], params=case["params"], snapshot_id=SNAPSHOT, limit=LIMIT)
                response = client.post("/api/query", json=request)
                response.raise_for_status()
                results.append(check_live(response.json(), case, index, source))
            bad = client.post("/api/query", json=dict(query_id="Q09", params={"min_score": "invalid"},
                                                      snapshot_id=SNAPSHOT, limit=LIMIT))
            invalid_rejected = bad.status_code == 400 and bad.json().get("error", {}).get("code") == "INVALID_PARAMS"
            history = client.get("/api/benchmark")
            history.raise_for_status()
            matched = history_matches(history.json(), report)
    prefix = any(r["passed"] and r["query_id"] == "Q09" and r["truncated"] for r in results)
    empty = any(r["passed"] and r["query_id"] == "Q04" and r["expected_total_rows"] == 0 for r in results)
    return dict(checked_at=datetime.now(timezone.utc).isoformat(), scope="Spark-only FastAPI TestClient",
                snapshot_id=SNAPSHOT, source_manifest_sha256=source, answer_sha256=reference["answer_sha256"],
                live=dict(layout=os.getenv("APP_SPARK_LAYOUT", "baseline"), limit=LIMIT, cases=results,
                          comparison="insufficient", q09_prefix=prefix, q04_empty=empty, invalid_rejected=invalid_rejected),
                historical=dict(report_sha256=report["report_sha256"], run_id=report["run_id"],
                                expected_groups=len(report["rows"]), matched=matched, repeats=report["repeats"],
                                targets={name: {"engine": "spark", "layout": name} for name in sorted(LAYOUTS)}),
                passed=all(r["passed"] for r in results) and prefix and empty and invalid_rejected and matched)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for flag in ("--cases", "--reference-receipt", "--report", "--summary", "--output"):
        parser.add_argument(flag, required=True, type=Path)
    args = parser.parse_args()
    result = run(args)
    write_report(args.output, result)
    print(json.dumps(dict(passed=result["passed"], live_cases=len(result["live"]["cases"]),
                          history_groups=result["historical"]["expected_groups"])))
    raise SystemExit(0 if result["passed"] else 1)
