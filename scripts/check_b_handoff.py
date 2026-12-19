"""Compare B's local answers with archived formal A/C checks. Print aggregate evidence only."""
import argparse
import hashlib
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from benchmarks.answers import load_answers
from benchmarks.handoff import EVIDENCE, by_query, review_handoff
from benchmarks.results import SCORE_TOLERANCE, canonical, normalized_rows
from benchmarks.score_review import review as review_scores
from contracts.queries import QUERIES, validate_params


def sha(text):
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def request_key(case, snapshot):
    q = case["query_id"]
    return q, canonical(validate_params(q, case["params"], snapshot))


def reconstruct(index, receipt):
    # Hash the original request order and parameter spelling, including omitted defaults.
    cases = []
    for entry in receipt["cases"]:
        case = index[request_key(entry, receipt["snapshot_id"])]
        if len(case["rows"]) != entry["rows"] or canonical(case["coverage"]) != canonical(entry["coverage"]):
            raise ValueError("Archived reference counts or coverage differ")
        cases.append(dict(case, params=entry["params"]))
    encoded = json.dumps(cases, ensure_ascii=False, indent=2, allow_nan=False) + "\n"
    return by_query(cases), sha(encoded)


def check_digest(case, rows):
    columns = case["columns"]
    normalized = normalized_rows(case["query_id"], columns, rows)
    return sha(canonical([columns, normalized, case["coverage"], False]))


def rounded_scores(case):
    i = case["columns"].index("average_score")
    rows = []
    for row in case["rows"]:
        copy = row.copy()
        if copy[i] is not None:
            copy[i] = float(format(copy[i], ".15g"))
        rows.append(copy)
    return rows


def relational_match(case, archived, rows):
    return (archived["columns"] == case["columns"] and canonical(archived["coverage"]) == canonical(case["coverage"])
            and sha(canonical(rows)) == archived["ordered_result_sha256"]
            and check_digest(case, rows) == archived["check"]["result_sha256"])


def paired_q09(case, graph_ordered_sha, rounded_match, references_verified):
    rows = case["rows"]
    graph_order = sha(canonical(rows)) == graph_ordered_sha
    result = {"rows": len(rows), "graph_ordered_rows_match": graph_order,
              "relational_15_digit_rows_match": rounded_match}
    if references_verified and graph_order and rounded_match:
        deltas = [abs(old[1] - new[1]) for old, new in zip(rounded_scores(case), rows)]
        result.update(differing_mean_count=sum(d != 0 for d in deltas),
                      max_absolute_difference=max(deltas), tolerance=SCORE_TOLERANCE,
                      over_tolerance_count=sum(d > SCORE_TOLERANCE for d in deltas))
    return result


def check_lineage(cases, root, source, manifest_hash):
    """Verify Q17–Q20 and the first film's record locators without exporting the rows."""
    audit = json.loads((root / "snap-full-v4-audit.json").read_bytes())
    detail = json.loads((root / "member-c-full-harry-potter-detail.json").read_bytes())
    films = json.loads((ROOT / "contracts/harry_potter.json").read_bytes())["films"]
    raw_manifest = (source / "manifest.json").read_bytes()
    manifest = json.loads(raw_manifest)
    if hashlib.sha256(raw_manifest).hexdigest() != manifest_hash or not audit["passed"] or not (
            detail["snapshot_id"] == audit["snapshot_id"] == manifest["snapshot_id"]):
        raise ValueError("Inconsistent lineage snapshot")
    totals = [audit[field][kind] for kind in ("non_movie", "unknown")
              for field in ("source_classification", "raw_record_classification")]
    if cases["Q17"]["rows"] != [totals]:
        raise ValueError("Different source classifications")
    series = audit["harry_potter"]
    identities = sorted((film["id"], film["title"]) for film in films)
    counts = sorted([film["movie_id"], film["version_count"], film["source_page_count"],
                     film["fetched_page_count"]] for film in series)
    if (sorted((row[0], row[1]) for row in cases["Q18"]["rows"]) != identities
            or sorted(cases["Q19"]["rows"]) != counts):
        raise ValueError("Series identity or source counts differ")

    events, expected = [], []
    for page in detail["sources"]:
        for event in page["events"]:
            if event["operation"] == "source_to_version":
                events.append([detail["movie_id"], page["version_id"], page["source_item_id"],
                               page["source_url"], event["event_id"], event["rule_version"], event["reason"]])
        expected.extend((page["source_item_id"], record["source_record_id"], record["input_file_id"],
                         record["record_locator"], record["final_status"]) for record in page["records"])
    if not events or sorted(events) != sorted(cases["Q20"]["rows"]):
        raise ValueError("Source to version mappings differ")
    pages = {event[2] for event in events}
    actual = []
    digest = hashlib.sha256()
    with (source / "source_record.jsonl").open("rb") as stream:
        for raw in stream:
            digest.update(raw)
            row = json.loads(raw)
            if row["source_item_id"] in pages:
                actual.append((row["source_item_id"], row["source_record_id"], row["input_file_id"],
                               row["record_locator"], row["final_status"]))
    if (digest.hexdigest() != manifest["files"]["source_record"]["sha256"]
            or not expected or sorted(actual) != sorted(expected)):
        raise ValueError("Unverified raw record provenance")
    return dict(classification_counts_match=True, series_films=len(series), versions=sum(r[1] for r in counts),
                source_pages=sum(r[2] for r in counts), fetched_pages=sum(r[3] for r in counts),
                retained_reviews=sum(f["review_count"] for f in series), first_film_events=len(events),
                first_film_record_locators_verified=len(actual))


def crosscheck(answers, reference, root=EVIDENCE, *, source=None):
    handoff = review_handoff(root)
    score_review = review_scores(root)
    snapshot = handoff["snapshot_id"]
    manifest = handoff["source_manifest_sha256"]
    cases, local_ref = load_answers(answers, reference, snapshot, manifest_sha256=manifest, required_query_ids=QUERIES)
    index = {request_key(c, snapshot): c for c in cases}

    def read(name):
        return json.loads((root / name).read_bytes())

    a = read("a03-full-baseline.json")
    c = read("member-c-integration-benchmark.json")
    a_ref, c_ref = a["reference"], read("member-c-integration-reference.json")
    required = {request_key(case, snapshot) for receipt in (a_ref, c_ref) for case in receipt["cases"]}
    if len(index) != len(cases) or set(index) != required:
        raise ValueError("Local answers must cover the distinct archived requests exactly once")
    if not (local_ref["verified_files"] == a_ref["verified_files"] == c_ref["verified_files"]):
        raise ValueError("Independent references verified different input files")

    a_cases, a_sha = reconstruct(index, a_ref)
    c_cases, c_sha = reconstruct(index, c_ref)
    files_match = (a_sha == a_ref["answer_sha256"] and c_sha == c_ref["answer_sha256"])
    a_checks, c_checks = by_query(a["full_result_cases"]), by_query(c["complete_answer_checks"])
    rounded, a_bad, c_bad = [], [], []
    for q in sorted(QUERIES):
        a_case, c_case = a_cases[q], c_cases[q]
        if not relational_match(a_case, a_checks[q], a_case["rows"]):
            if "average_score" in a_case["columns"] and relational_match(a_case, a_checks[q], rounded_scores(a_case)):
                rounded.append(q)
            else:
                a_bad.append(q)
        if check_digest(c_case, c_case["rows"]) != c_checks[q]["result_sha256"]:
            c_bad.append(q)

    q09_summary = paired_q09(a_cases["Q09"], score_review["post_fix_graph_check"]["rows_only_sha256"],
                             "Q09" in rounded, files_match and "Q09" not in c_bad)
    report = dict(scope="offline reconstruction of archived relational and graph checks",
                passed=files_match and not a_bad and not c_bad and q09_summary.get("over_tolerance_count") == 0,
                snapshot_id=snapshot, source_manifest_sha256=manifest, local_answer_sha256=local_ref["answer_sha256"],
                distinct_requests=len(index), reconstructed_reference_files_match=files_match,
                rebuilt_reference_sha256={"relational": a_sha, "graph": c_sha},
                relational_exact_matches=len(a_checks) - len(rounded) - len(a_bad),
                relational_15_digit_matches=rounded, relational_unmatched=a_bad,
                graph_exact_matches=len(c_checks) - len(c_bad), graph_unmatched=c_bad, q09=q09_summary)
    if source is not None:
        report["lineage"] = check_lineage(a_cases, root, source, manifest)
    return report


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cases", required=True, type=Path)
    parser.add_argument("--reference-receipt", required=True, type=Path)
    parser.add_argument("--source", type=Path, help="also check Q17–Q20 against audited counts and record locators")
    args = parser.parse_args()
    try:
        report = crosscheck(args.cases, args.reference_receipt, source=args.source)
    except (OSError, ValueError, TypeError, KeyError, OverflowError):
        report = dict(passed=False, error="Missing or inconsistent input or archived evidence")
    print(json.dumps(report, indent=2, allow_nan=False))
    raise SystemExit(0 if report["passed"] else 1)
