"""Summarize a benchmark runner receipt and optionally compare two three-engine runs."""
import argparse
import hashlib
import json
import math
import re
from collections import defaultdict
from pathlib import Path
from statistics import median

from benchmarks.results import canonical


ENGINES = {"relational", "spark", "graph"}
FIXTURES = {"fixture-v1", "fixture-a-v1"}


def digest(value):
    return isinstance(value, str) and re.fullmatch(r"[0-9a-f]{64}", value) is not None


def source_kind(report):
    kind = report.get("dataset_kind", "unverified")
    if kind not in {"snapshot", "artificial", "unverified"}:
        raise ValueError("Unknown dataset_kind")
    if kind == "snapshot" and report["snapshot_id"].lower().startswith("fixture"):
        raise ValueError("A fixture is labeled as a formal snapshot")
    if report["snapshot_id"] in FIXTURES:
        kind = "artificial"
    receipt = report.get("reference_receipt", report.get("reference"))
    if receipt is not None:
        fixture_answer = (isinstance(receipt, dict) and report["snapshot_id"] == "fixture-v1"
                          and receipt.get("method") == "Repository hand-authored fixture"
                          and receipt.get("source_manifest_sha256") is None)
        if (not isinstance(receipt, dict) or receipt.get("snapshot_id") != report["snapshot_id"]
                or (not fixture_answer and receipt.get("source_manifest_sha256") != report["source_manifest_sha256"])
                or not digest(receipt.get("answer_sha256"))
                or report.get("answer_sha256", receipt["answer_sha256"]) != receipt["answer_sha256"]):
            raise ValueError("Independent answer receipt differs from the report")
    elif kind == "snapshot":
        raise ValueError("A formal snapshot needs an independent answer receipt")
    return kind, receipt["answer_sha256"] if receipt is not None else None


def summarize_group(runs, repeats, limit, manifest, require_run_source, *, legacy_samples=False):
    samples, failures, issues = {}, [], []
    seen = set()
    for run in runs:
        phase, number = run.get("phase"), run.get("repeat")
        if type(number) is not int or not (
            (phase == "warmup" and number == 0) or
            (phase == "measurement" and 1 <= number <= repeats)
        ):
            issues.append("Invalid phase or repeat number")
            continue
        if number in seen:
            issues.append(f"Duplicate {phase} repeat {number}")
            continue
        if phase == "measurement" and 0 not in seen:
            issues.append("Measurement precedes warmup")
        seen.add(number)
        if run["status"] != "ok":
            failures.append(dict(phase=phase, repeat=number, status=run["status"], error=run.get("error")))
            continue
        # A successful record must contain the evidence written by runner.assess.
        # Legacy single-engine records predate per-call source receipts.
        row_count = run.get("row_count")
        if (not legacy_samples and (run.get("error", True) is not None or not digest(run.get("result_sha256"))
                                    or type(row_count) is not int or not 0 <= row_count <= limit)):
            issues.append(f"Missing or invalid success evidence in {phase} repeat {number}")
            continue
        if (require_run_source or "source_manifest_sha256" in run) and run.get("source_manifest_sha256") != manifest:
            issues.append(f"Missing or different source manifest in {phase} repeat {number}")
            continue
        elapsed = run.get("execution_ms")
        if type(elapsed) not in (int, float) or not math.isfinite(elapsed) or elapsed < 0:
            issues.append(f"Invalid execution_ms in {phase} repeat {number}")
        elif phase == "measurement":
            samples[number] = elapsed
    if 0 not in seen:
        issues.append("Missing warmup")
    missing = sorted(set(range(1, repeats + 1)) - seen)
    if missing:
        issues.append(f"Missing measurements {missing}")
    values = list(samples.values())
    return dict(complete=not failures and not issues, issues=issues, failures=failures,
                measurements=[dict(repeat=n, execution_ms=samples[n]) for n in sorted(samples)],
                min_ms=min(values) if values else None, median_ms=median(values) if values else None,
                max_ms=max(values) if values else None)


def has_serial_rotation(runs, case_count, targets, repeats):
    if len(runs) != len(targets) * case_count * (repeats + 1):
        return False
    # JSON objects may have been reordered. The first warmup declares the actual order.
    order = [run["target"] for run in runs[:len(targets)]]
    if set(order) != set(targets):
        return False
    expected = ((n, case_index, order[(n + offset) % len(order)])
                for n in range(repeats + 1) for case_index in range(case_count)
                for offset in range(len(order)))
    return all((row.get("repeat"), row["case_index"], row["target"]) == step
               for row, step in zip(runs, expected))


def summarize(report):
    for key in ("run_id", "snapshot_id", "schema_version", "code_version", "cache_state", "started_at"):
        if not isinstance(report[key], str) or not report[key].strip():
            raise ValueError(f"Missing {key}")
    if not digest(report["source_manifest_sha256"]):
        raise ValueError("Missing source manifest SHA-256")
    if type(report["limit"]) is not int or report["limit"] < 1:
        raise ValueError("Invalid return limit")
    repeats = report["repeats"]
    if type(repeats) is not int or repeats < 5:
        raise ValueError("At least five measured repetitions are required")
    if any(type(report[field]) is not bool for field in ("passed", "aborted")):
        raise ValueError("Invalid report outcome")
    targets, cases = report["targets"], report["cases"]
    if not isinstance(targets, dict) or not targets or not isinstance(cases, list) or not cases:
        raise ValueError("Missing benchmark targets or cases")
    for target in targets.values():
        if (not all(isinstance(target.get(key), str) and target[key] for key in ("engine", "layout", "version"))
                or not isinstance(target.get("resources"), dict)):
            raise ValueError("Missing target identity or resource declaration")
    for case in cases:
        if (not isinstance(case.get("query_id"), str) or not isinstance(case.get("params"), dict)
                or not digest(case.get("answer_sha256"))):
            raise ValueError("Invalid benchmark case")
    groups = defaultdict(list)
    for run in report["runs"]:
        index, target = run["case_index"], run["target"]
        if (type(index) is not int or not 0 <= index < len(cases) or target not in targets
                or run["query_id"] != cases[index]["query_id"]):
            raise ValueError("Run does not match its target and case")
        groups[index, target].append(run)
    require_run_source = ENGINES.issubset({target["engine"] for target in targets.values()})
    rows = [dict(case_index=i, query_id=case["query_id"], params=case["params"], target=label,
                 **summarize_group(groups[i, label], repeats, report["limit"],
                                   report["source_manifest_sha256"], require_run_source))
            for i, case in enumerate(cases) for label in targets]
    fields = ("run_id", "started_at", "snapshot_id", "source_manifest_sha256", "schema_version",
              "code_version", "cache_state", "limit", "repeats", "targets", "cases", "passed", "aborted")
    result = {key: report[key] for key in fields}
    kind, answer_hash = source_kind(report)
    issues = []
    if require_run_source and report["passed"] and not has_serial_rotation(report["runs"], len(cases), targets, repeats):
        issues.append("Three-engine runs do not follow the recorded serial rotation")
    result.update(dataset_kind=kind, answer_sha256=answer_hash,
                  client_platform=report.get("client_platform"), client_python=report.get("client_python"),
                  timeout_s=report.get("timeout_s"), rows=rows, issues=issues,
                  complete=report["passed"] and not report["aborted"] and not issues and all(r["complete"] for r in rows))
    return result


def layout_changes(before, after):
    """Join by engine and case within the same runner protocol; targets may have arbitrary labels."""
    cross_run = before is not after
    if cross_run:
        if before["run_id"] == after["run_id"]:
            raise ValueError("Two distinct run IDs are required")
        for report in (before, after):
            engines = [target["engine"] for target in report["targets"].values()]
            if set(engines) != ENGINES or len(engines) != len(ENGINES) or not report["answer_sha256"]:
                raise ValueError("Paired reports each need one target per engine and an independent answer receipt")
        for field in ("snapshot_id", "source_manifest_sha256", "answer_sha256", "schema_version", "cases",
                      "dataset_kind", "limit", "repeats", "timeout_s", "code_version", "cache_state",
                      "client_platform", "client_python"):
            if canonical(before[field]) != canonical(after[field]):
                raise ValueError(f"Paired reports differ in {field}")
        for engine in ENGINES:
            first, second = [next(t for t in r["targets"].values() if t["engine"] == engine)
                             for r in (before, after)]
            if (not first["resources"] or first["version"] != second["version"]
                    or canonical(first["resources"]) != canonical(second["resources"])):
                raise ValueError(f"Paired targets differ in version or resources for {engine}")
    if not before["complete"] or not after["complete"]:
        return []
    changes = []
    optimized_rows = {(row["case_index"], row["target"]): row for row in after["rows"]}
    for base in before["rows"]:
        original = before["targets"][base["target"]]
        if original["layout"] != "baseline":
            continue
        for label, target in after["targets"].items():
            if target["engine"] != original["engine"] or target["layout"] == "baseline":
                continue
            if (not target["resources"] or target["version"] != original["version"]
                    or canonical(target["resources"]) != canonical(original["resources"])):
                continue
            optimized = optimized_rows[base["case_index"], label]
            first, second = base["median_ms"], optimized["median_ms"]
            changes.append(dict(case_index=base["case_index"], query_id=base["query_id"], params=base["params"],
                                engine=target["engine"], baseline_target=base["target"], optimized_target=label,
                                baseline_layout=original["layout"], optimized_layout=target["layout"],
                                baseline_run_id=before["run_id"], optimized_run_id=after["run_id"],
                                baseline_median_ms=first, optimized_median_ms=second,
                                speedup=first / second if second else None,
                                time_saved_percent=100 * (1 - second / first) if first else None))
    if cross_run and not changes:
        raise ValueError("Supply a baseline layout in --report and its changed layout in --compare-report")
    return changes


def read_report(path):
    raw = path.read_bytes()
    result = summarize(json.loads(raw))
    result.update(report_path=str(path), report_sha256=hashlib.sha256(raw).hexdigest())
    return result


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--report", type=Path, required=True)
    parser.add_argument("--compare-report", type=Path, help="optional second three-engine run with changed layouts")
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--chart", type=Path, help="export median and min/max as standalone SVG")
    args = parser.parse_args(argv)
    inputs = [args.report] + ([args.compare_report] if args.compare_report else [])
    outputs = [args.output] + ([args.chart] if args.chart else [])
    if len({p.resolve() for p in inputs + outputs}) != len(inputs + outputs):
        parser.error("Each input and output must have its own path")
    try:
        reports = [read_report(path) for path in inputs]
        changes = layout_changes(reports[0], reports[-1])
        result = dict(dataset_kind=reports[0]["dataset_kind"], complete=all(r["complete"] for r in reports),
                      reports=reports, layout_changes=changes)
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(json.dumps(result, indent=2, ensure_ascii=False, allow_nan=False) + "\n",
                               encoding="utf-8")
        if args.chart:
            from benchmarks.summary_chart import write_chart
            write_chart(result, args.chart)
    except (KeyError, TypeError, AttributeError, ValueError, OSError) as error:
        parser.exit(2, f"Invalid benchmark input or output: {error}\n")
    print(json.dumps(dict(complete=result["complete"], dataset_kind=result["dataset_kind"], output=str(args.output))))
    return 0 if result["complete"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
