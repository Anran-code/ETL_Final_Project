import json
import shutil
import tempfile
import unittest
from pathlib import Path

from benchmarks.score_review import EVIDENCE, examine_samples, q09, review
from benchmarks.reference import Reference
from etl.pipeline import build_snapshot
from spark.standalone.score_fixture import score_fixture


class ScoreReviewTests(unittest.TestCase):
    def test_artificial_scores_include_recurring_mean_and_exclude_equal_cutoff(self):
        fixture = Path(__file__).parent / "fixtures/integration"
        with tempfile.TemporaryDirectory() as tmp:
            source = Path(tmp) / "source"
            raw = Path(tmp) / "snap.txt"
            original = (fixture / "snap.txt").read_text(encoding="utf-8")
            raw.write_text("\n\n".join(score_fixture(original)) + "\n", encoding="utf-8")
            build_snapshot(raw, fixture / "catalog.json", source, "fixture-scores")
            case = dict(query_id="Q09", params={})
            reference = Reference(source, [case])
            self.assertEqual(reference.answer(case)["rows"], [["m1", 33 / 7, 7]])
            case["params"] = {"min_score": 2}
            self.assertEqual(reference.answer(case)["rows"], [["m1", 33 / 7, 7], ["m2", 3.0, 7]])

    def test_reproduces_checked_in_classification_and_bounded_sample(self):
        result = review()
        self.assertEqual(result, json.loads((EVIDENCE / "b-handoff-score-review.json").read_bytes()))
        self.assertEqual(result["full_result_rows"], 12789)
        self.assertEqual(result["classification"], "exact_average_score_values_differ")
        self.assertNotEqual(*result["full_check_sha256"].values())
        sample = result["relational_sample"]
        self.assertEqual((sample["sample_rows"], sample["differing_means"], sample["matching_15_significant_digits"]),
                         (20, 7, 20))
        self.assertEqual(sample["max_sample_absolute_difference"], abs(33 / 7 - float("4.71428571428571")))

    def test_no_inference_from_wrong_sources_answers_or_partial_checks(self):
        report = review()
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            for name in ["snap-full-v4-manifest.json", *report["inputs"]]:
                shutil.copyfile(EVIDENCE / name, root / name)
            cases = [
                ("member-c-integration-reference.json", lambda r: r.update(source_manifest_sha256="0" * 64)),
                ("member-c-score-review-results.json", lambda r: r["checked_files"]["review"].update(rows=0)),
                ("a04-full-baseline.json", lambda r: r["reference_receipt"].update(answer_sha256="0" * 64)),
                ("member-c-integration-benchmark.json", lambda r: q09(r["cases"]).update(answer_sha256="0" * 64)),
                ("a03-full-baseline.json", lambda r: q09(r["full_result_cases"]).update(truncated=True)),
                ("member-c-integration-benchmark.json", lambda r: q09(r["complete_answer_checks"]).update(status="error")),
                ("member-c-score-review-results.json", lambda r: q09(r["cases"]).update(all_rows_match_reference=False)),
            ]
            for name, change in cases:
                with self.subTest(name=name):
                    path = root / name
                    original = path.read_bytes()
                    record = json.loads(original)
                    change(record)
                    path.write_text(json.dumps(record), encoding="utf-8")
                    with self.assertRaises(ValueError):
                        review(root)
                    path.write_bytes(original)

    def test_sample_sum_must_be_uniquely_determined(self):
        for row in (["bad", 4.2, 2], ["ambiguous", 4.0, 2_000_000]):
            with self.subTest(row=row), self.assertRaisesRegex(ValueError, "one integer rating sum"):
                examine_samples([row])
