import json
import tempfile
import unittest
from pathlib import Path

from benchmarks.answers import FIXTURE
from benchmarks.handoff import EVIDENCE
from benchmarks.results import canonical
from scripts.check_b_handoff import (check_digest, check_lineage, paired_q09, reconstruct,
                                     relational_match, request_key, rounded_scores, sha)


class ArchivedCrosscheckTests(unittest.TestCase):
    def test_raw_record_locators_must_match_even_for_self_consistent_input(self):
        # Only the already published four locators are needed for this test.
        detail = json.loads((EVIDENCE / "member-c-full-harry-potter-detail.json").read_bytes())
        baseline = json.loads((EVIDENCE / "a03-full-baseline.json").read_bytes())
        cases = {c["query_id"]: {"rows": c["sample_rows"]} for c in baseline["full_result_cases"]}
        records = [dict(record, source_item_id=page["source_item_id"])
                   for page in detail["sources"] for record in page["records"]]
        with tempfile.TemporaryDirectory() as tmp:
            source = Path(tmp)

            def verify():
                raw = "".join(canonical(r) + "\n" for r in records)
                manifest = canonical(dict(snapshot_id=detail["snapshot_id"],
                                          files={"source_record": {"sha256": sha(raw)}}))
                (source / "source_record.jsonl").write_bytes(raw.encode())
                (source / "manifest.json").write_bytes(manifest.encode())
                return check_lineage(cases, EVIDENCE, source, sha(manifest))

            self.assertEqual(verify()["first_film_record_locators_verified"], 4)
            records[-1]["record_locator"] = "line:1"
            with self.assertRaisesRegex(ValueError, "provenance"):
                verify()

    def test_rebuild_restores_original_parameter_spelling_and_request_order(self):
        cases = json.loads(FIXTURE.read_bytes())
        index = {request_key(c, "test"): c for c in cases}
        original = list(reversed(cases))
        original = [dict(c, params={}) if c["query_id"] == "Q09" else c for c in original]
        receipt = dict(snapshot_id="test", cases=[
            dict(query_id=c["query_id"], params=c["params"], rows=len(c["rows"]), coverage=c["coverage"])
            for c in original])
        _, digest = reconstruct(index, receipt)
        self.assertEqual(digest, sha(json.dumps(original, ensure_ascii=False, indent=2) + "\n"))
        receipt["cases"][0]["rows"] += 1
        with self.assertRaisesRegex(ValueError, "counts or coverage"):
            reconstruct(index, receipt)

    def test_full_ordered_and_normalized_hashes_required_for_score_differences(self):
        case = dict(query_id="Q09", columns=["movie_id", "average_score", "review_count"],
                    rows=[["m1", 33 / 7, 7], ["m2", 4.0, 1]], coverage={})
        rounded = rounded_scores(case)
        archived = dict(columns=case["columns"], coverage={}, ordered_result_sha256=sha(canonical(rounded)),
                        check=dict(result_sha256=check_digest(case, rounded)))
        self.assertFalse(relational_match(case, archived, case["rows"]))
        self.assertTrue(relational_match(case, archived, rounded))
        reversed_rows = list(reversed(rounded))
        self.assertEqual(check_digest(case, reversed_rows), archived["check"]["result_sha256"])
        self.assertFalse(relational_match(case, archived, reversed_rows))
        graph_sha = sha(canonical(case["rows"]))
        valid = paired_q09(case, graph_sha, True, True)
        self.assertEqual((valid["rows"], valid["differing_mean_count"], valid["over_tolerance_count"]), (2, 1, 0))
        self.assertEqual(valid["max_absolute_difference"], abs(33 / 7 - 4.71428571428571))
        for digest, rounded_match, reference_match in [(graph_sha, False, True), (graph_sha, True, False),
                                                       ("0" * 64, True, True)]:
            summary = paired_q09(case, digest, rounded_match, reference_match)
            self.assertNotIn("differing_mean_count", summary)
            self.assertNotIn("max_absolute_difference", summary)
