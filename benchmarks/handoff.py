"""Review the archived A/C full-answer checks before scheduling a joint run.

This is an offline comparison of receipts. It never opens a database, reads the
private JSONL files, or promotes two independent runs to a three-engine result.
"""
import argparse
import hashlib
import json
import re
from pathlib import Path

from benchmarks.reference import real_requests
from contracts.queries import QUERIES, validate_params


EVIDENCE = Path(__file__).resolve().parents[1] / "docs" / "evidence"


def by_query(cases):
    indexed = {case["query_id"]: case for case in cases}
    if indexed.keys() != QUERIES.keys() or len(indexed) != len(cases):
        raise ValueError("Expected one full answer for each of Q01-Q20")
    return indexed


def compare_cases(relational, graph, snapshot):
    """Only compare full-result digests for the same effective request."""
    a, c = by_query(relational), by_query(graph)
    defaults = by_query(real_requests())
    matched, different_params, review = [], {}, {}
    for qid in sorted(QUERIES):
        left, right = a[qid]["check"], c[qid]
        for check in (left, right):
            if (check["status"] != "ok" or check["error"] is not None
                    or not re.fullmatch(r"[0-9a-f]{64}", check["result_sha256"] or "")
                    or type(check["row_count"]) is not int or check["row_count"] < 0):
                raise ValueError(f"{qid}: invalid full-answer check")
        if (not a[qid]["passed"] or a[qid]["truncated"]
                or a[qid]["row_count"] != left["row_count"]):
            raise ValueError(f"{qid}: incomplete relational answer")
        pa, pb, pc = (validate_params(qid, cases[qid]["params"], snapshot)
                      for cases in (a, defaults, c))
        if pa != pb:
            raise ValueError(f"{qid}: relational parameters differ from B's reference requests")
        if pa != pc:
            different_params[qid] = {k: {"A_B": pa[k], "C": pc[k]} for k in pa if pa[k] != pc[k]}
        elif (left["row_count"], left["result_sha256"]) != (right["row_count"], right["result_sha256"]):
            review[qid] = {label: {k: row[k] for k in ("row_count", "result_sha256")}
                           for label, row in (("A", left), ("C", right))}
        else:
            matched.append(qid)
    return dict(matching_fingerprints=matched, different_parameters=different_params,
                needs_row_comparison=review)


def _validated_handoff(root):
    def read(name):
        return json.loads((root / name).read_bytes())

    raw = (root / "snap-full-v4-manifest.json").read_bytes()
    manifest = json.loads(raw)
    digest = hashlib.sha256(raw).hexdigest()
    snapshot = manifest["snapshot_id"]
    sql = read("a02-full-load.json")
    graph = read("member-c-full-import.json")
    baseline = read("a03-full-baseline.json")
    benchmark = read("member-c-integration-benchmark.json")
    reference = read("member-c-integration-reference.json")
    for receipt in (sql, graph, baseline, baseline["reference"], benchmark, reference):
        recorded = receipt.get("source_manifest_sha256", receipt.get("manifest_sha256"))
        if receipt["snapshot_id"] != snapshot or recorded != digest:
            raise ValueError("Snapshot ID or manifest SHA-256 differs across receipts")
    if sql["rejected_rows"] or graph["status"] != "ready":
        raise ValueError("Incomplete load receipt")
    counts = {entity: info["rows"] for entity, info in manifest["files"].items()}
    for receipt in (manifest, sql, graph):
        if (len(counts) != 13 or receipt["counts"] != counts
                or receipt["schema_version"] != manifest["schema_version"]):
            raise ValueError("Entity counts or schema differ across receipts")
    if not baseline["passed"] or not benchmark["passed"] or benchmark["aborted"]:
        raise ValueError("A failed or aborted run cannot verify full answers")
    if benchmark["reference_answer_sha256"] != reference["answer_sha256"]:
        raise ValueError("Graph results do not use the supplied independent reference")
    # The timed graph runs use limit=1000. Q09 and Q10 exceed it, so only the
    # separate complete checks can be compared with A's full-result checks.
    a, c = baseline["full_result_cases"], benchmark["complete_answer_checks"]
    for checks, source in ((a, baseline["reference"]), (c, reference)):
        expected = by_query(source["cases"])
        for row in checks:
            case = expected[row["query_id"]]
            if row["params"] != case["params"] or row["row_count"] != case["rows"]:
                raise ValueError(f"{row['query_id']}: full answer differs from its reference receipt")
    review = dict(scope="archived_full_answer_checks_only", snapshot_id=snapshot,
                  source_manifest_sha256=digest, schema_version=manifest["schema_version"],
                  verified_entity_counts=counts, **compare_cases(a, c, snapshot))
    return review, a, c


def review_handoff(root=EVIDENCE):
    return _validated_handoff(root)[0]


def candidate_requests(root=EVIDENCE):
    """Keep A/B's request order and append C's distinct effective parameter cases."""
    review, relational, graph = _validated_handoff(root)
    requests = [{"query_id": row["query_id"], "params": row["params"]} for row in relational]
    for row in graph:
        qid = row["query_id"]
        if qid in review["different_parameters"]:
            requests.append({"query_id": qid, "params": validate_params(qid, row["params"], review["snapshot_id"])})
    return requests


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--requests", action="store_true", help="print the candidate request list for benchmarks.reference")
    args = parser.parse_args()
    print(json.dumps(candidate_requests() if args.requests else review_handoff(), ensure_ascii=False, indent=2))
