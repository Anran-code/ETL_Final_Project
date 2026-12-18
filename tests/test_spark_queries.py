"""Run the public Spark adapter against the shared handoff dataset."""
import importlib.util
import json
import os
import tempfile
import unittest
from contextlib import nullcontext
from pathlib import Path
from unittest.mock import patch

from etl.pipeline import build_snapshot


@unittest.skipUnless(importlib.util.find_spec("pyspark"), "requires spark/requirements.txt")
class SparkQueryTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from spark.load import load_snapshot
        from spark.query import SparkAdapter
        from spark.runtime import open_session

        cls.fixture = Path(__file__).parent / "fixtures" / "integration"
        runtime = open_session("local[2]", "test-movie-queries")
        session = runtime.__enter__()
        cls.addClassCleanup(runtime.__exit__, None, None, None)
        session.sparkContext.setLogLevel("ERROR")
        warehouse = os.getenv("SPARK_FIXTURE_WAREHOUSE")
        if not warehouse:
            tmp = tempfile.TemporaryDirectory()
            cls.addClassCleanup(tmp.cleanup)
            root = Path(tmp.name)
            source, warehouse = root / "source", root / "warehouse"
            build_snapshot(cls.fixture / "snap.txt", cls.fixture / "catalog.json", source, "fixture-v1")
            load_snapshot(session, source, warehouse)
        cls.adapter = SparkAdapter(session, warehouse, "fixture-v1")
        cls.session = session

    def test_full_spark_check_binds_receipt_and_returns_only_fingerprints(self):
        from benchmarks.run import main

        with tempfile.TemporaryDirectory() as tmp, patch(
                "spark.runtime.open_session", return_value=nullcontext(self.session)):
            output = Path(tmp) / "full.json"
            args = ["--verify-full", "--warehouse", str(self.adapter.warehouse),
                    "--snapshot-id", "fixture-v1", "--query-id", "Q09", "--output", str(output)]
            self.assertEqual(main(args), 0)
            report = json.loads(output.read_bytes())
            self.assertEqual(report["mode"], "full_verification")
            self.assertNotIn("runs", report)
            case, = report["cases"]
            check = case["checks"]["baseline"]
            self.assertEqual((case["limit"], check["row_count"]), (3, 2))
            self.assertEqual(check["source_manifest_sha256"], report["source_manifest_sha256"])
            self.assertNotIn("rows", check)
            self.assertEqual(len(check["result_sha256"]), 64)

    def test_query_contract(self):
        cases = json.loads((self.fixture / "query_cases.json").read_text(encoding="utf-8"))
        self.assertEqual([c["query_id"] for c in cases], [f"Q{i:02}" for i in range(1, 21)])
        for case in cases:
            with self.subTest(query=case["query_id"]):
                result = self.adapter.execute(case["query_id"], case["params"], "fixture-v1", 100)
                self.assertEqual(result["status"], "ok", result["error"])
                for key in ("columns", "rows", "coverage"):
                    self.assertEqual(result[key], case[key])
                self.assertEqual(result["row_count"], len(case["rows"]))
                self.assertFalse(result["truncated"])
                self.assertGreater(result["execution_ms"], 0)

    def test_limits_threshold_and_failures(self):
        execute = self.adapter.execute
        nullable = execute("Q17", {"snapshot_id": None}, "fixture-v1", 1)
        self.assertEqual(nullable["status"], "ok", nullable["error"])
        self.assertEqual(nullable["rows"], execute("Q17", {}, "fixture-v1", 1)["rows"])
        first = execute("Q05", {"title": "示例电影"}, "fixture-v1", 1)
        self.assertTrue(first["truncated"])
        self.assertEqual(first["row_count"], 1)
        self.assertEqual(first["rows"][0][0], "m1")
        empty = execute("Q09", {"min_score": 4}, "fixture-v1", 3)
        self.assertEqual((empty["status"], empty["rows"], empty["truncated"]), ("ok", [], False))
        for query, params, snapshot_id, code in [
            ("Q05", {"title": 3}, "fixture-v1", "INVALID_PARAMS"),
            ("Q05", {"title": "a"}, "another", "SNAPSHOT_NOT_FOUND"),
            ("Q17", {"snapshot_id": "another"}, "fixture-v1", "INVALID_PARAMS"),
            ("QXX", {}, "fixture-v1", "INVALID_PARAMS"),
        ]:
            error = execute(query, params, snapshot_id, 5)
            self.assertEqual(error["error"]["code"], code)
            self.assertEqual((error["rows"], error["execution_ms"]), ([], None))
