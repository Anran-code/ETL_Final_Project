"""Check every row once per engine, separately from limited timing runs."""
from datetime import datetime, timezone
from itertools import combinations

from benchmarks.results import SCORE_TOLERANCE
from benchmarks.runner import describe_targets, invoke


def score_differences(left, right, column):
    """Rows already match the reference on IDs, ordering, counts and nulls."""
    largest, position, different, outside = 0.0, None, 0, 0
    for index, (a, b) in enumerate(zip(left, right, strict=True), 1):
        if a[column] is None:
            continue
        delta = abs(float(a[column]) - float(b[column]))
        different += delta > 0
        outside += delta > SCORE_TOLERANCE
        if delta > largest:
            largest, position = delta, index
    return dict(different_scores=different, outside_tolerance=outside,
                max_abs_difference=largest, max_difference_row=position)


def verify_full(targets, cases, *, snapshot_id, schema_version, version, manifest_sha256, timeout_s):
    if not targets or not cases or not manifest_sha256 or any(
            t.manifest_sha256 != manifest_sha256 or t.get_receipt is None for t in targets.values()):
        raise ValueError("Full checks require cases and source-bound adapters on one snapshot")
    report = dict(mode="full_verification", started_at=datetime.now(timezone.utc).isoformat(),
                  snapshot_id=snapshot_id, source_manifest_sha256=manifest_sha256,
                  schema_version=schema_version, code_version=version, timeout_s=timeout_s,
                  targets=describe_targets(targets), score_tolerance=SCORE_TOLERANCE,
                  cases=[], passed=True, aborted=False)
    for index, case in enumerate(cases):
        # Ask for one extra row so an unexpected suffix cannot pass as a valid prefix.
        limit = len(case["rows"]) + 1
        entry = dict(case_index=index, query_id=case["query_id"], params=case["params"],
                     expected_rows=len(case["rows"]), limit=limit, checks={}, passed=True)
        report["cases"].append(entry)
        rows = {}
        for label, target in targets.items():
            capture = rows.setdefault(label, []) if "average_score" in case["columns"] else None
            result, expired = invoke(target, case, snapshot_id, schema_version, limit, timeout_s,
                                     ordered=True, aligned_rows=capture)
            entry["checks"][label] = result
            if result["status"] != "ok":
                report["passed"] = entry["passed"] = False
            if expired:
                report["aborted"] = True
                return report
        # A score-only failure still supplies aligned rows from every engine.
        # Empty expected results are comparable only if all checks passed.
        if rows and (entry["passed"] or all(rows.values())):
            # Two values can each be within tolerance of the reference yet be
            # more than one tolerance apart. Check all engine pairs directly.
            column = case["columns"].index("average_score")
            entry["score_comparisons"] = []
            for a, b in combinations(rows, 2):
                stats = score_differences(rows[a], rows[b], column)
                entry["score_comparisons"].append(dict(left=a, right=b, **stats))
                if stats["outside_tolerance"]:
                    report["passed"] = entry["passed"] = False
    return report
