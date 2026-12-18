"""Classify the archived full Q09 fingerprint difference using the frozen A/C receipts."""
import hashlib
import json
import math
import re
from pathlib import Path


EVIDENCE = Path(__file__).resolve().parents[1] / "docs/evidence"
TOLERANCE = 1e-6
COLUMNS = ["movie_id", "average_score", "review_count"]


def q09(cases):
    matches = [case for case in cases if case["query_id"] == "Q09"]
    if len(matches) != 1 or matches[0]["params"] != {}:
        raise ValueError("Expected one Q09 default-parameter case")
    return matches[0]


def digest(value):
    return isinstance(value, str) and re.fullmatch(r"[0-9a-f]{64}", value) is not None


def examine_samples(rows):
    """Infer the unique integer rating sum admitted by each archived check."""
    examples = []
    matching_15_digits = 0
    ids = set()
    for movie_id, mean, count in rows:
        if (not isinstance(movie_id, str) or movie_id in ids or type(count) is not int or count < 1
                or type(mean) not in (float, int) or not math.isfinite(mean)):
            raise ValueError("Malformed relational Q09 sample")
        ids.add(movie_id)
        # ETL admits only integer scores 1..5. Verify uniqueness before inferring a sum.
        lo = max(count, math.ceil((mean - TOLERANCE) * count))
        hi = min(5 * count, math.floor((mean + TOLERANCE) * count))
        if lo != hi:
            raise ValueError("Sample does not identify one integer rating sum within tolerance")
        reference_mean = lo / count
        matching_15_digits += mean == float(format(reference_mean, ".15g"))
        if mean != reference_mean:
            examples.append(dict(movie_id=movie_id, review_count=count, inferred_score_sum=lo,
                                 archived_A_mean=mean, inferred_reference_mean=reference_mean,
                                 absolute_difference=abs(mean - reference_mean)))
    return dict(sample_rows=len(rows), differing_means=len(examples), matching_15_significant_digits=matching_15_digits,
                max_sample_absolute_difference=max((x["absolute_difference"] for x in examples), default=None),
                differences=examples)


def review(root=EVIDENCE):
    manifest_bytes = (root / "snap-full-v4-manifest.json").read_bytes()
    manifest = json.loads(manifest_bytes)
    sid = manifest["snapshot_id"]
    manifest_hash = hashlib.sha256(manifest_bytes).hexdigest()
    files = ("a03-full-baseline.json", "a04-full-baseline.json", "member-c-integration-benchmark.json",
             "member-c-integration-reference.json", "member-c-score-review-results.json")
    acceptance, timings, graph, graph_ref, exact = [json.loads((root / f).read_bytes()) for f in files]
    a_ref = acceptance["reference"]
    for receipt in (acceptance, a_ref, timings, timings["reference_receipt"], graph, graph_ref, exact):
        if receipt["snapshot_id"] != sid or receipt["source_manifest_sha256"] != manifest_hash:
            raise ValueError("Mismatched frozen snapshot or source manifest")
        if receipt.get("schema_version", manifest["schema_version"]) != manifest["schema_version"]:
            raise ValueError("Mismatched schema")
    for entity in ("movie", "version", "source_item", "review"):
        frozen = {k: manifest["files"][entity][k] for k in ("sha256", "rows")}
        if any(inventory[entity] != frozen for inventory in (
                a_ref["verified_files"], graph_ref["verified_files"], exact["checked_files"])):
            raise ValueError(f"Independent Q09 input differs from the frozen {entity} file")
    if (sid != "snap-full-v4" or any(r["passed"] is not True for r in (acceptance, timings, graph))
            or timings["aborted"] is not False or graph["aborted"] is not False):
        raise ValueError("Expected successful formal acceptance and benchmark receipts")
    if (not digest(a_ref["answer_sha256"]) or a_ref["answer_sha256"] != timings["reference_receipt"]["answer_sha256"]
            or not digest(graph_ref["answer_sha256"]) or graph_ref["answer_sha256"] != graph["reference_answer_sha256"]):
        raise ValueError("Independent answer files do not match their acceptance receipts")
    case_hash = q09(timings["cases"])["answer_sha256"]
    if not digest(case_hash) or q09(graph["cases"])["answer_sha256"] != case_hash:
        raise ValueError("The two engines used different full Q09 answer cases")

    a = q09(acceptance["full_result_cases"])
    c = q09(graph["complete_answer_checks"])
    g = q09(exact["cases"])
    expected = q09(a_ref["cases"])
    count, coverage = expected["rows"], expected["coverage"]
    if (type(count) is not int or count < 1 or not isinstance(coverage, dict)
            or q09(graph_ref["cases"]) != expected or q09(timings["reference_receipt"]["cases"]) != expected
            or a["columns"] != COLUMNS or a["passed"] is not True or a["truncated"] is not False
            or a["row_count"] != count or a["coverage"] != coverage):
        raise ValueError("Incomplete or inconsistent full Q09 acceptance")
    for check in (a["check"], c):
        if (check["status"] != "ok" or check["error"] is not None or check["row_count"] != count
                or not digest(check["result_sha256"])):
            raise ValueError("Missing successful full Q09 check")
    if (g["status"] != "ok" or g["all_rows_match_reference"] is not True or g["truncated"] is not False
            or g["columns"] != COLUMNS or g["coverage"] != coverage or g["row_count"] != count
            or not digest(g["rows_sha256"])):
        raise ValueError("Missing post-fix graph equality check")
    a_hash, c_hash = a["check"]["result_sha256"], c["result_sha256"]
    if a_hash == c_hash:
        raise ValueError("Archived Q09 fingerprints no longer differ")
    if not 0 < len(a["sample_rows"]) <= count:
        raise ValueError("Missing relational sample rows")
    return dict(scope="archived_full_Q09_checks", snapshot_id=sid, source_manifest_sha256=manifest_hash,
                inputs=list(files), full_result_rows=count, coverage=coverage,
                reference_file_sha256={"A": a_ref["answer_sha256"], "C": graph_ref["answer_sha256"]},
                shared_case_sha256=case_hash, full_check_sha256={"A": a_hash, "C": c_hash},
                historical_results_git_blob="2edf8ac69796cd65544e87ea0bfb81f3f7d906be",
                classification="exact_average_score_values_differ",
                basis="Both full checks passed against the same case. The archived checker sorts Q09 rows and "
                      "compares IDs, counts, columns, coverage and truncation exactly. Only average_score has tolerance.",
                tolerance_to_reference=TOLERANCE, derived_pairwise_upper_bound=2 * TOLERANCE,
                post_fix_graph_check=dict(exact_rows_match_reference=True, rows_only_sha256=g["rows_sha256"]),
                relational_sample=examine_samples(a["sample_rows"]),
                limits="The full paired rows, count of differing means and observed maximum pairwise difference "
                       "are unavailable. Sample differences compare A with the inferred reference. "
                       "A 15-significant-digit fit does not identify a database or driver setting.")


if __name__ == "__main__":
    print(json.dumps(review(), ensure_ascii=False, indent=2, allow_nan=False))
