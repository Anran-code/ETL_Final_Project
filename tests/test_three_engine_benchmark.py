import hashlib
import importlib.util
import json
import tempfile
import threading
import unittest
from contextlib import ExitStack, redirect_stderr, redirect_stdout
from io import StringIO
from pathlib import Path
from unittest.mock import MagicMock, patch

from benchmarks.output import validate_report_output
from benchmarks.run import main as spark_benchmark
from benchmarks.runner import Target
from benchmarks.summarize import layout_changes, summarize
from benchmarks.three_engines import CACHE_STATE, ENGINES, main, release_when_idle
from spark.compare_layouts import main as compare_layouts


class ThreeEngineBenchmarkTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.cases = self.root / "cases.json"
        self.reference = self.root / "reference.json"
        self.output = self.root / "report.json"
        self.digest = "a" * 64
        self.case = {"query_id": "Q01", "params": {}, "columns": ["release_year", "movie_count"],
                     "rows": [[2020, 2]], "coverage": {}}
        self.cases.write_text(json.dumps([self.case]), encoding="utf-8")
        self.reference.write_text(json.dumps({
            "snapshot_id": "fixture-v1", "source_manifest_sha256": self.digest,
            "answer_sha256": hashlib.sha256(self.cases.read_bytes()).hexdigest()}), encoding="utf-8")
        self.options = ["--warehouse", str(self.root / "warehouse"), "--snapshot-id", "fixture-v1",
                        "--cases", str(self.cases), "--reference-receipt", str(self.reference),
                        "--dataset-kind", "artificial", "--output", str(self.output), "--query-id", "Q01"]
        self.receipts = {engine: {"snapshot_id": "fixture-v1", "schema_version": "v1.1",
                                 "source_manifest_sha256": self.digest} for engine in ENGINES}
        self.calls = []
        self.limits = []
        self.closed = []
        self.close_events = {name: threading.Event() for name in ENGINES}
        self.cancel = threading.Event()
        self.finished = threading.Event()
        self.take_action = lambda engine: None
        self.reverse_engine = None
        self.score_offsets = {}

    def open_targets(self, stack, args):
        def target(engine):
            def execute(qid, params, sid, limit):
                self.calls.append(engine)
                self.limits.append(limit)
                self.take_action(engine)
                rows = self.case["rows"][:limit]
                if engine == self.reverse_engine:
                    rows = list(reversed(rows))
                if engine in self.score_offsets:
                    rows = [[mid, score + self.score_offsets[engine], count] for mid, score, count in rows]
                return dict(self.case, snapshot_id=sid, schema_version="v1.1", engine=engine,
                            status="ok", query_id=qid, execution_ms=7.0, rows=rows, row_count=len(rows),
                            truncated=len(self.case["rows"]) > limit, error=None)

            client = stack.enter_context(ExitStack())
            client.callback(self.close_events[engine].set)
            client.callback(lambda: self.closed.append(engine))
            bound = Target(engine, "1.0", "baseline", {}, self.digest, execute, self.cancel.set,
                           lambda: self.receipts[engine])
            stack.callback(release_when_idle, bound, client)
            return bound
        return {name: target(name) for name in ENGINES}, {}, "v1.1"

    def run_cli(self, *extra):
        with patch("benchmarks.three_engines.open_targets", self.open_targets), redirect_stdout(StringIO()):
            return main(self.options + list(extra))

    def test_three_engines_rotate_and_publish_bound_report(self):
        self.assertEqual(self.run_cli("--dataset-kind", "unverified"), 0)
        report = json.loads(self.output.read_bytes())
        self.assertEqual(self.calls[:6], ["relational", "spark", "graph", "spark", "graph", "relational"])
        self.assertEqual(len(report["runs"]), 18)
        self.assertEqual(set(self.closed), set(ENGINES))
        self.assertEqual(report["dataset_kind"], "artificial")
        self.assertEqual(report["answer_sha256"], report["reference_receipt"]["answer_sha256"])
        self.assertTrue(all(run["source_manifest_sha256"] == self.digest for run in report["runs"]))

    def use_score_case(self):
        self.case = dict(query_id="Q09", params={}, columns=["movie_id", "average_score", "review_count"],
                         rows=[[f"m{i:04}", 4.0, 2] for i in range(1001)], coverage={})
        self.cases.write_text(json.dumps([self.case]), encoding="utf-8")
        receipt = json.loads(self.reference.read_bytes())
        receipt["answer_sha256"] = hashlib.sha256(self.cases.read_bytes()).hexdigest()
        self.reference.write_text(json.dumps(receipt), encoding="utf-8")
        self.options[-1] = "Q09"

    def test_full_check_uses_all_rows_once_and_reports_only_score_statistics(self):
        self.use_score_case()
        self.score_offsets["graph"] = 1e-8
        self.assertEqual(self.run_cli("--verify-full"), 0)
        report = json.loads(self.output.read_bytes())
        self.assertEqual(report["mode"], "full_verification")
        self.assertEqual(self.calls, list(ENGINES))
        self.assertNotIn("runs", report)
        self.assertNotIn("m0000", self.output.read_text(encoding="utf-8"))
        case, = report["cases"]
        self.assertTrue(all(r["row_count"] == 1001 for r in case["checks"].values()))
        pair = next(p for p in case["score_comparisons"] if p["right"] == "graph")
        self.assertEqual(pair["different_scores"], 1001)
        self.assertEqual(pair["outside_tolerance"], 0)
        self.assertAlmostEqual(pair["max_abs_difference"], 1e-8, places=12)

    def test_reference_agreement_does_not_mask_a_pairwise_score_mismatch(self):
        self.use_score_case()
        self.score_offsets.update(relational=-7e-7, graph=7e-7)
        self.assertEqual(self.run_cli("--verify-full"), 1)
        report = json.loads(self.output.read_bytes())
        case, = report["cases"]
        self.assertFalse(report["passed"])
        self.assertFalse(case["passed"])
        self.assertTrue(all(r["status"] == "ok" for r in case["checks"].values()))
        mismatch, = [p for p in case["score_comparisons"] if p["outside_tolerance"]]
        self.assertEqual((mismatch["left"], mismatch["right"]), ("relational", "graph"))
        self.assertEqual(mismatch["outside_tolerance"], 1001)

    def test_out_of_tolerance_reference_still_reports_all_aligned_scores(self):
        self.use_score_case()
        self.score_offsets["graph"] = 2e-6
        self.assertEqual(self.run_cli("--verify-full"), 1)
        report = json.loads(self.output.read_bytes())
        case, = report["cases"]
        self.assertFalse(report["passed"])
        self.assertFalse(case["passed"])
        self.assertEqual(case["checks"]["graph"]["status"], "mismatch")
        self.assertEqual(case["checks"]["graph"]["error"]["message"], "row 1, column average_score")
        self.assertNotIn("m0000", self.output.read_text(encoding="utf-8"))
        pairs = case["score_comparisons"]
        self.assertEqual(sorted(p["outside_tolerance"] for p in pairs), [0, 1001, 1001])
        for pair in pairs:
            if "graph" in (pair["left"], pair["right"]):
                self.assertAlmostEqual(pair["max_abs_difference"], 2e-6, places=12)

    def test_later_count_mismatch_invalidates_alignment_after_bad_score(self):
        self.use_score_case()
        self.score_offsets["graph"] = 2e-6

        def change_last_row(engine):
            if engine == "graph":
                self.case["rows"][-1][2] += 1

        self.take_action = change_last_row
        self.assertEqual(self.run_cli("--verify-full"), 1)
        case, = json.loads(self.output.read_bytes())["cases"]
        self.assertNotIn("score_comparisons", case)
        self.assertEqual(case["checks"]["graph"]["error"]["message"], "row 1001, column review_count")

    def test_unverified_rows_do_not_enter_pairwise_statistics(self):
        self.use_score_case()
        self.receipts["spark"]["source_manifest_sha256"] = "b" * 64
        self.assertEqual(self.run_cli("--verify-full"), 1)
        case, = json.loads(self.output.read_bytes())["cases"]
        self.assertNotIn("score_comparisons", case)
        self.assertEqual(case["checks"]["spark"]["error"]["code"], "SOURCE_MISMATCH")

    def test_full_check_aborts_on_deadline_and_keeps_the_partial_receipt(self):
        self.take_action = lambda engine: self.cancel.wait(2)
        self.assertEqual(self.run_cli("--verify-full", "--timeout-s", "0.02"), 1)
        report = json.loads(self.output.read_bytes())
        self.assertTrue(report["aborted"])
        self.assertFalse(report["passed"])
        self.assertEqual(self.calls, ["relational"])
        self.assertEqual(report["cases"][0]["checks"]["relational"]["status"], "timeout")

    def test_full_verification_refuses_timing_options_before_opening_targets(self):
        for option in ("--limit", "--repeats"):
            with self.assertRaises(SystemExit), redirect_stderr(StringIO()):
                self.run_cli("--verify-full", option, "5")
        self.assertFalse(self.calls)

    def test_verify_before_timing_reuses_clients_and_keeps_full_checks_out_of_samples(self):
        self.use_score_case()
        with patch.object(self, "open_targets", wraps=self.open_targets) as opened:
            self.assertEqual(self.run_cli("--verify-before-timing", "--limit", "2", "--repeats", "6"), 0)
        opened.assert_called_once()
        self.assertCountEqual(self.closed, ENGINES)
        report = json.loads(self.output.read_bytes())
        full = report["full_verification"]
        self.assertTrue(report["passed"] and full["passed"])
        self.assertFalse(full["aborted"])
        self.assertEqual(full["targets"], report["targets"])
        self.assertNotEqual(report["cache_state"], CACHE_STATE)
        case, = full["cases"]
        self.assertTrue(all(r["row_count"] == 1001 for r in case["checks"].values()))
        self.assertEqual(len(case["score_comparisons"]), 3)
        self.assertEqual(self.calls[:3], list(ENGINES))
        self.assertEqual(self.limits, [1002] * 3 + [2] * 21)
        self.assertEqual([r["target"] for r in report["runs"]], self.calls[3:])
        self.assertEqual([r["phase"] for r in report["runs"]], ["warmup"] * 3 + ["measurement"] * 18)
        self.assertTrue(all(r["row_count"] == 2 for r in report["runs"]))
        self.assertNotIn("m0000", self.output.read_text(encoding="utf-8"))

    def test_mismatch_beyond_timing_limit_prevents_warmup(self):
        self.use_score_case()
        self.case["rows"][-1][2] += 1
        self.assertEqual(self.run_cli("--verify-before-timing", "--limit", "1000"), 1)
        report = json.loads(self.output.read_bytes())
        self.assertEqual(report["mode"], "full_verification")
        self.assertNotIn("runs", report)
        self.assertEqual(self.calls, list(ENGINES))
        self.assertEqual(report["cases"][0]["checks"]["graph"]["error"]["message"],
                         "row 1001, column review_count")

    def test_summary_excludes_full_checks_and_rejects_different_cache_conditions(self):
        self.assertEqual(self.run_cli("--verify-before-timing"), 0)
        verified = summarize(json.loads(self.output.read_bytes()))
        self.assertTrue(verified["complete"])
        self.assertEqual([len(row["measurements"]) for row in verified["rows"]], [5, 5, 5])
        self.assertEqual(self.run_cli(), 0)
        timing_only = summarize(json.loads(self.output.read_bytes()))
        with self.assertRaisesRegex(ValueError, "cache_state"):
            layout_changes(verified, timing_only)

    def test_pairwise_score_failure_blocks_timing_even_when_all_engines_match_reference(self):
        self.use_score_case()
        self.score_offsets.update(relational=-7e-7, graph=7e-7)
        self.assertEqual(self.run_cli("--verify-before-timing", "--limit", "1"), 1)
        report = json.loads(self.output.read_bytes())
        self.assertFalse(report["passed"])
        self.assertNotIn("runs", report)
        self.assertEqual(self.calls, list(ENGINES))
        case, = report["cases"]
        self.assertTrue(all(r["status"] == "ok" for r in case["checks"].values()))
        self.assertEqual(sorted(p["outside_tolerance"] for p in case["score_comparisons"]), [0, 0, 1001])

    def test_timeout_before_timing_cancels_and_closes_without_dispatching_warmup(self):
        self.take_action = lambda engine: self.cancel.wait(2)
        self.assertEqual(self.run_cli("--verify-before-timing", "--timeout-s", "0.05"), 1)
        report = json.loads(self.output.read_bytes())
        self.assertTrue(report["aborted"])
        self.assertNotIn("runs", report)
        self.assertEqual(report["pending_client_cleanup"], [])
        self.assertTrue(self.cancel.is_set())
        self.assertEqual(self.calls, ["relational"])
        self.assertCountEqual(self.closed, ENGINES)

    def test_verification_modes_are_mutually_exclusive_before_opening_clients(self):
        with self.assertRaises(SystemExit) as raised, redirect_stderr(StringIO()):
            self.run_cli("--verify-full", "--verify-before-timing")
        self.assertEqual(raised.exception.code, 2)
        self.assertFalse(self.calls)
        self.assertFalse(self.closed)

    def test_reordered_truncated_prefix_fails_before_measurement(self):
        self.case["rows"] = [[2020, 2], [2021, 3], [2022, 1]]
        self.cases.write_text(json.dumps([self.case]), encoding="utf-8")
        receipt = json.loads(self.reference.read_bytes())
        receipt["answer_sha256"] = hashlib.sha256(self.cases.read_bytes()).hexdigest()
        self.reference.write_text(json.dumps(receipt), encoding="utf-8")
        self.reverse_engine = "graph"
        self.assertEqual(self.run_cli("--limit", "2"), 1)
        report = json.loads(self.output.read_bytes())
        self.assertEqual(report["row_order"], "ordered")
        self.assertEqual([r["status"] for r in report["runs"]], ["ok", "ok", "mismatch"])
        self.assertTrue(all(r["phase"] == "warmup" for r in report["runs"]))
        self.assertIsNone(report["runs"][-1]["execution_ms"])

    def test_output_inside_warehouse_is_rejected_before_dispatch(self):
        warehouse = self.root / "warehouse"
        receipt = warehouse / "fixture-v1" / "receipt.json"
        receipt.parent.mkdir(parents=True)
        receipt.write_bytes(b"published")
        scratch = self.root / "reports"
        scratch.mkdir()
        alias = scratch / "published.json"
        alias.hardlink_to(receipt)
        outputs = [warehouse, receipt, scratch / ".." / "warehouse" / "results.json", alias]
        try:
            linked = scratch / "warehouse-link"
            linked.symlink_to(warehouse, target_is_directory=True)
            outputs.append(linked / "new.json")
        except OSError as error:
            if getattr(error, "winerror", None) != 1314:  # Windows symlink privilege
                raise
        for cli in (main, spark_benchmark, compare_layouts):
            for output in outputs:
                with self.subTest(cli=cli.__module__, output=output):
                    args = ["--warehouse", str(warehouse), "--snapshot-id", "fixture-v1",
                            "--cases", str(self.cases), "--reference-receipt", str(self.reference),
                            "--dataset-kind", "artificial", "--output", str(output)]
                    errors = StringIO()
                    with self.assertRaises(SystemExit) as raised, redirect_stderr(errors):
                        cli(args)
                    self.assertEqual(raised.exception.code, 2)
                    self.assertIn("outside the Spark warehouse", errors.getvalue())
        self.assertEqual(receipt.read_bytes(), b"published")

    def test_report_directory_with_common_prefix_is_allowed_and_inputs_are_protected(self):
        warehouse = self.root / "warehouse"
        warehouse.mkdir()
        output = self.root / "warehouse-reports" / "result.json"
        validate_report_output(output, warehouse, self.cases, self.reference)
        self.assertEqual(self.run_cli("--output", str(output)), 0)
        self.assertTrue(json.loads(output.read_bytes())["passed"])
        alias = self.root / "linked-input.json"
        alias.hardlink_to(self.cases)
        for path in (alias, self.cases, self.reference):
            with self.subTest(path=path), self.assertRaisesRegex(ValueError, "input files"):
                validate_report_output(path, warehouse, self.cases, self.reference)

    @unittest.skipUnless(importlib.util.find_spec("psycopg2"), "requires relational driver")
    def test_layout_switch_is_rejected_in_the_query_transaction(self):
        from relational.query import RelationalAdapter

        connection = MagicMock()
        cursor = connection.cursor.return_value.__enter__.return_value
        cursor.fetchone.return_value = (1,)
        adapter = RelationalAdapter(connection, "fixture-v1", expected_layout="baseline")
        with (patch("relational.query.read_receipt", return_value=self.receipts["relational"]) as read,
              patch("relational.optimize.current_layout", return_value="optimized") as layout):
            result = adapter.execute("Q01", {}, "fixture-v1", 2)
        read.assert_called_once_with(cursor, "fixture-v1")
        layout.assert_called_once_with(cursor, "fixture-v1")
        self.assertEqual(result["error"]["code"], "LAYOUT_MISMATCH")
        self.assertIsNone(result["execution_ms"])
        self.assertIsNone(adapter.receipt)

    def test_graph_receipt_changes_after_warmup(self):
        def change(engine):
            if engine == "graph" and self.calls.count(engine) == 2:
                self.receipts[engine]["source_manifest_sha256"] = "b" * 64
        self.take_action = change
        self.assertEqual(self.run_cli(), 1)
        report = json.loads(self.output.read_bytes())
        failure, = [run for run in report["runs"] if run["status"] != "ok"]
        self.assertIsNone(failure["execution_ms"])
        self.assertEqual((failure["target"], failure["error"]["code"]), ("graph", "SOURCE_MISMATCH"))
        self.assertEqual(failure["source_manifest_sha256"], "b" * 64)
        self.assertFalse(report["passed"])
        self.assertEqual(set(self.closed), set(ENGINES))

    def test_unresponsive_driver_preserves_timeout_evidence_and_other_clients_close(self):
        release = threading.Event()
        self.addCleanup(release.set)
        self.take_action = lambda engine: release.wait(3)
        with patch("benchmarks.three_engines.CLEANUP_GRACE_S", 0.01):
            self.assertEqual(self.run_cli("--timeout-s", "0.02"), 1)
        report = json.loads(self.output.read_bytes())
        self.assertEqual(report["pending_client_cleanup"], ["relational"])
        self.assertCountEqual(self.closed, ["spark", "graph"])
        release.set()
        self.assertTrue(self.close_events["relational"].wait(1))

    def test_timeout_aborts_and_releases_clients_after_worker_finishes(self):
        def wait_for_cancel(engine):
            if engine == "relational":
                self.cancel.wait(2)
                self.assertFalse(self.closed)
                self.finished.set()
        self.take_action = wait_for_cancel
        self.assertEqual(self.run_cli("--timeout-s", "0.05"), 1)
        report = json.loads(self.output.read_bytes())
        self.assertTrue(self.cancel.is_set() and self.finished.is_set())
        self.assertEqual(self.calls, ["relational"])
        self.assertTrue(report["aborted"])
        self.assertIsNone(report["runs"][0]["execution_ms"])
        self.assertEqual(set(self.closed), set(ENGINES))

    def test_bad_reference_never_calls_engines(self):
        self.cases.write_bytes(self.cases.read_bytes() + b" ")
        with self.assertRaises(SystemExit) as raised, redirect_stderr(StringIO()):
            self.run_cli()
        self.assertEqual(raised.exception.code, 2)
        self.assertFalse(self.calls)
