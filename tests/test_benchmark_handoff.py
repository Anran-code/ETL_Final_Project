import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from shutil import copyfile

from benchmarks.handoff import EVIDENCE, candidate_requests, compare_cases, review_handoff
from benchmarks.reference import real_requests
from contracts.queries import validate_params
from etl.pipeline import build_snapshot


class HandoffTests(unittest.TestCase):
    def test_archived_counts_and_full_fingerprints_reproduce_the_review(self):
        review = review_handoff()
        archived = json.loads((EVIDENCE / "b-handoff-review.json").read_bytes())
        self.assertEqual(review, archived)
        self.assertEqual(len(review["verified_entity_counts"]), 13)
        self.assertEqual(len(review["matching_fingerprints"]), 10)
        self.assertIn("Q10", review["matching_fingerprints"])  # 14,482 rows, not the timed prefix
        self.assertEqual(review["different_parameters"]["Q11"]["top_k"], {"A_B": 20, "C": 100})
        self.assertEqual(list(review["needs_row_comparison"]), ["Q09"])

    def test_changed_manifest_bytes_are_rejected(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            for name in ("a02-full-load", "member-c-full-import", "a03-full-baseline",
                         "member-c-integration-benchmark", "member-c-integration-reference"):
                copyfile(EVIDENCE / (name + ".json"), root / (name + ".json"))
            frozen = EVIDENCE / "snap-full-v4-manifest.json"
            (root / frozen.name).write_bytes(frozen.read_bytes() + b"\n")
            with self.assertRaisesRegex(ValueError, "manifest SHA-256"):
                review_handoff(root)
            with self.assertRaisesRegex(ValueError, "manifest SHA-256"):
                candidate_requests(root)

    def test_candidate_requests_preserve_defaults_and_distinct_graph_parameters(self):
        requests = candidate_requests()
        self.assertEqual(requests[:20], real_requests())
        extra = requests[20:]
        self.assertEqual([row["query_id"] for row in extra],
                         ["Q01", "Q02", "Q03", "Q04", "Q11", "Q12", "Q14", "Q15", "Q16"])
        graph = json.loads((EVIDENCE / "member-c-integration-benchmark.json").read_bytes())
        raw = {r["query_id"]: r["params"] for r in graph["complete_answer_checks"]}
        for row in extra:
            qid = row["query_id"]
            self.assertEqual(row["params"], validate_params(qid, raw[qid], "snap-full-v4"))
        distinct = {(r["query_id"], tuple(sorted(validate_params(r["query_id"], r["params"], "snap-full-v4").items())))
                    for r in requests}
        self.assertEqual(len(distinct), 29)
        self.assertEqual(requests, json.loads((EVIDENCE / "b-handoff-requests.json").read_bytes()))

    def test_requests_cli_feeds_reference_on_artificial_snapshot(self):
        fixture = Path(__file__).parent / "fixtures/integration"
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            source = root / "snapshot"
            build_snapshot(fixture / "snap.txt", fixture / "catalog.json", source, "fixture-handoff")
            requests_file = root / "requests.json"
            requests_file.write_bytes(subprocess.check_output([sys.executable, "-m", "benchmarks.handoff", "--requests"]))
            answers, receipt = root / "answers.json", root / "receipt.json"
            subprocess.run([sys.executable, "-m", "benchmarks.reference", "--source", str(source),
                            "--requests", str(requests_file), "--output", str(answers), "--receipt", str(receipt)],
                           capture_output=True, check=True)
            cases = json.loads(answers.read_bytes())
            self.assertEqual([{"query_id": c["query_id"], "params": c["params"]} for c in cases], candidate_requests())
            self.assertEqual(json.loads(receipt.read_bytes())["snapshot_id"], "fixture-handoff")

    def test_duplicate_and_partial_checks_are_not_evidence(self):
        a = json.loads((EVIDENCE / "a03-full-baseline.json").read_bytes())["full_result_cases"]
        c = json.loads((EVIDENCE / "member-c-integration-benchmark.json").read_bytes())["complete_answer_checks"]
        with self.assertRaisesRegex(ValueError, "one full answer"):
            compare_cases(a, c + c[:1], "snap-full-v4")
        a[0]["truncated"] = True
        with self.assertRaisesRegex(ValueError, "incomplete"):
            compare_cases(a, c, "snap-full-v4")
