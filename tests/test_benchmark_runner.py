import threading
import unittest
from contextlib import redirect_stderr
from io import StringIO

from benchmarks.run import main
from benchmarks.runner import Target, run_suite


CASE = {"query_id": "Q01", "params": {}, "columns": ["release_year", "movie_count"],
        "rows": [[2020, 2]], "coverage": {}}


def success(query_id, params, snapshot_id, limit):
    return dict(CASE, engine="spark", schema_version="v1", snapshot_id=snapshot_id,
                status="ok", execution_ms=7.5, truncated=False, row_count=1, error=None)


def target(fn=success, cancel=None):
    return Target("spark", "3.5", "baseline", {}, "source-hash", fn, cancel)


def suite(targets, **options):
    return run_suite(targets, [CASE], version="test", snapshot_id="s", schema_version="v1",
                     cache_state="test", manifest_sha256="source-hash", **options)


class RunnerTests(unittest.TestCase):
    def test_spark_full_check_rejects_timing_flags_before_opening_spark(self):
        args = ["--warehouse", "warehouse", "--snapshot-id", "fixture-v1",
                "--output", "out.json", "--verify-full"]
        for option in ("--limit", "--repeats"):
            with self.subTest(option=option), redirect_stderr(StringIO()) as errors:
                with self.assertRaises(SystemExit):
                    main(args + [option, "5"])
                self.assertIn("cannot be combined", errors.getvalue())

    def test_global_rotation_and_adapter_timing(self):
        report = suite({"A": target(), "B": target(), "C": target()})
        self.assertTrue(report["passed"])
        runs = report["runs"]
        self.assertEqual(len(runs), 18)
        self.assertEqual([r["target"] for r in runs[:9]], list("ABCBCACAB"))
        self.assertEqual([r["phase"] for r in runs[:4]], ["warmup"] * 3 + ["measurement"])
        self.assertEqual({r["execution_ms"] for r in runs}, {7.5})
        self.assertEqual(len({r["result_sha256"] for r in runs}), 1)

    def test_failed_correctness_gate_and_invalid_response(self):
        def wrong(*args):
            return dict(success(*args), rows=[[2020, 3]])
        report = suite({"wrong": target(wrong), "ok": target()})
        self.assertFalse(report["passed"])
        self.assertEqual([r["status"] for r in report["runs"]], ["mismatch", "ok"])
        self.assertIsNone(report["runs"][0]["execution_ms"])
        def raises(*args):
            raise RuntimeError("private details")
        for fn, code in ((raises, "ADAPTER_ERROR"), (lambda *args: {}, "INVALID_RESPONSE")):
            row = suite({"test": target(fn)})["runs"][0]
            self.assertEqual(row["error"]["code"], code)
            self.assertIsNone(row["execution_ms"])
            self.assertNotIn("private details", str(row))

    def test_timeout_requests_cancel_and_stops_subsequent_work(self):
        cancelled = threading.Event()
        def slow(*args):
            cancelled.wait(3)
            return success(*args)
        report = suite({"slow": target(slow, cancelled.set), "second": target()}, timeout_s=0.025)
        self.assertTrue(cancelled.wait(1))
        self.assertFalse(report["passed"])
        self.assertTrue(report["aborted"])
        self.assertEqual(len(report["runs"]), 1)
        row = report["runs"][0]
        self.assertEqual(row["status"], "timeout")
        self.assertEqual(row["error"]["code"], "BENCHMARK_TIMEOUT")
        self.assertIsNone(row["execution_ms"])

    def test_reject_different_data_or_short_run(self):
        other = target()
        other.manifest_sha256 = "another"
        with self.assertRaisesRegex(ValueError, "source manifest"):
            suite({"a": target(), "b": other})
        with self.assertRaisesRegex(ValueError, "five"):
            suite({"a": target()}, repeats=4)
