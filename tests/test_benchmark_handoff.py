import json
import tempfile
import unittest
from pathlib import Path
from shutil import copyfile

from benchmarks.handoff import EVIDENCE, compare_cases, review_handoff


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

    def test_duplicate_and_partial_checks_are_not_evidence(self):
        a = json.loads((EVIDENCE / "a03-full-baseline.json").read_bytes())["full_result_cases"]
        c = json.loads((EVIDENCE / "member-c-integration-benchmark.json").read_bytes())["complete_answer_checks"]
        with self.assertRaisesRegex(ValueError, "one full answer"):
            compare_cases(a, c + c[:1], "snap-full-v4")
        a[0]["truncated"] = True
        with self.assertRaisesRegex(ValueError, "incomplete"):
            compare_cases(a, c, "snap-full-v4")
