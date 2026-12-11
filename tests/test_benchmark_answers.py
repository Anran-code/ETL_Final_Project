import hashlib
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

from benchmarks.answers import FIXTURE, load_answers
from spark.compare_layouts import checked_run, run_comparison


class BenchmarkAnswerTests(unittest.TestCase):
    def test_reference_binds_answer_bytes_snapshot_and_source_and_preserves_cases(self):
        first = next(c for c in json.loads(FIXTURE.read_bytes()) if c["query_id"] == "Q09")
        second = dict(first, params={"min_score": 5}, rows=[])
        with tempfile.TemporaryDirectory() as tmp:
            path, receipt_path = Path(tmp) / "answers.json", Path(tmp) / "receipt.json"
            path.write_bytes(json.dumps([first, second]).encode())
            receipt = {"snapshot_id": "s", "answer_sha256": hashlib.sha256(path.read_bytes()).hexdigest(),
                       "source_manifest_sha256": "a" * 64}
            receipt_path.write_text(json.dumps(receipt), encoding="utf-8")
            self.assertEqual(load_answers(path, receipt_path, "s", manifest_sha256="a" * 64,
                                          required_query_ids={"Q09"}), ([first, second], receipt))
            for snapshot, source, required in (("other", "a" * 64, {"Q09"}), ("s", "b" * 64, {"Q09"}),
                                                ("s", "a" * 64, {"Q09", "Q14"})):
                with self.subTest(snapshot=snapshot, source=source, required=required), self.assertRaises(ValueError):
                    load_answers(path, receipt_path, snapshot, manifest_sha256=source, required_query_ids=required)
            with self.assertRaises(ValueError):
                load_answers(path, None, "fixture-v1")
            path.write_bytes(path.read_bytes() + b"\n")
            with self.assertRaises(ValueError):
                load_answers(path, receipt_path, "s")

    def test_only_builtin_fixture_can_run_without_an_answer_receipt(self):
        cases, receipt = load_answers(None, None, "fixture-v1")
        self.assertEqual(len(cases), 20)
        self.assertEqual(receipt["answer_sha256"], hashlib.sha256(FIXTURE.read_bytes()).hexdigest())
        self.assertIsNone(receipt["source_manifest_sha256"])
        with self.assertRaises(ValueError):
            load_answers(None, None, "snap-full-v4")

    def test_layouts_validate_order_truncation_coverage_and_float_tolerance(self):
        case = next(c for c in json.loads(FIXTURE.read_bytes()) if c["query_id"] == "Q09")
        adapter = Mock(snapshot_id="s", receipt={"schema_version": "v1.1"})
        response = dict(query_id="Q09", engine="spark", snapshot_id="s", schema_version="v1.1",
                        columns=case["columns"], rows=[["m1", 4.0000001, 2]], coverage=case["coverage"],
                        truncated=True, row_count=1, status="ok", error=None, execution_ms=0.5)
        adapter.execute.return_value = response
        self.assertEqual(checked_run(adapter, case, 1)["status"], "ok")
        adapter.execute.assert_called_once_with("Q09", case["params"], "s", 1)
        for changes in (dict(truncated=False), dict(rows=[case["rows"][1]]), dict(coverage={})):
            adapter.execute.return_value = dict(response, **changes)
            self.assertEqual(checked_run(adapter, case, 1)["status"], "mismatch")
        adapter.execute.return_value = dict(response, rows=list(reversed(case["rows"])), truncated=False, row_count=2)
        self.assertEqual(checked_run(adapter, case, 2)["status"], "mismatch")
        adapter.execute.return_value["rows"] = case["rows"]
        self.assertEqual(checked_run(adapter, case, 2)["status"], "ok")

    def test_comparison_keeps_parameter_cases_and_measures_only_after_full_validation(self):
        first = next(c for c in json.loads(FIXTURE.read_bytes()) if c["query_id"] == "Q09")
        stricter = dict(first, params={"min_score": 4}, rows=[])
        unrelated = json.loads(FIXTURE.read_bytes())[0]
        cases = [unrelated, first, unrelated, stricter]

        def execute(query_id, params, snapshot_id, limit):
            case = first if params == first["params"] else stricter
            rows = case["rows"][:limit]
            return dict(query_id=query_id, engine="spark", snapshot_id=snapshot_id, schema_version="v1.1",
                        columns=case["columns"], rows=rows, coverage=case["coverage"], row_count=len(rows),
                        truncated=len(case["rows"]) > limit, status="ok", execution_ms=1, error=None)

        adapters = [Mock(snapshot_id="s", layout=name, receipt={"schema_version": "v1.1"})
                    for name in ("baseline", "materialized")]
        for adapter in adapters:
            adapter.execute.side_effect = execute
        with patch("spark.compare_layouts.physical_plans", return_value={}) as plan:
            report = run_comparison({"passed": True, "plans": [], "runs": []}, adapters, cases, 1)
            self.assertTrue(report["passed"])
            self.assertEqual([c.args[2] for c in plan.call_args_list], [1] * 4)
        self.assertEqual([(c["case_index"], c["params"]) for c in report["cases"]],
                         [(0, first["params"]), (1, stricter["params"])])
        for record in report["runs"] + report["plans"]:
            case = report["cases"][record["case_index"]]
            self.assertEqual((case["case_index"], case["query_id"]), (record["case_index"], record["query_id"]))
        full = [r for r in report["runs"] if r["phase"] == "full_validation"]
        self.assertEqual([r["row_count"] for r in full], [2, 0, 2, 0])
        self.assertFalse(any(r["truncated"] for r in full))
        measured = [r for r in report["runs"] if r["phase"] == "measurement"]
        self.assertEqual(len(measured), 20)
        self.assertEqual({(r["case_index"], r["limit"], r["truncated"]) for r in measured},
                         {(0, 1, True), (1, 1, False)})
        self.assertEqual([r["layout"] for r in measured if r["case_index"] == 0][:4],
                         ["baseline", "materialized", "materialized", "baseline"])

        def omit_tail(*args):
            result = execute(*args)
            if args[1] == first["params"]:
                result.update(rows=first["rows"][:1], row_count=1, truncated=False)
            return result

        adapters[1].execute.side_effect = omit_tail
        failed = run_comparison({"passed": True, "plans": [], "runs": []}, adapters, cases, 1)
        self.assertFalse(failed["passed"])
        self.assertEqual({r["phase"] for r in failed["runs"]}, {"full_validation"})
        self.assertEqual(failed["plans"], [])
