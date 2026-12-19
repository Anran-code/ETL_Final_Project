import unittest
from copy import deepcopy
from pathlib import Path

from app.history import read_history
from benchmarks.summarize import read_report
from scripts.check_b_page import LIMIT, SNAPSHOT, check_live, history_matches


class SparkPageHandoffTests(unittest.TestCase):
    def test_history_requires_all_parameter_cases_layouts_and_five_historical_measurements(self):
        path = Path(__file__).resolve().parents[1] / "docs/evidence/b-snap-full-v4/timing.json"
        expected, body = read_report(path), read_history(path)
        self.assertTrue(history_matches(body, expected))
        self.assertEqual(len(body["summary"]), 58)
        for field, wrong in (("target", "spark"), ("case_index", 100), ("samples", 6),
                             ("params", {"year": 1990}), ("median_ms", 0)):
            damaged = deepcopy(body)
            damaged["summary"][0][field] = wrong
            self.assertFalse(history_matches(damaged, expected), field)
        truncated = dict(body, summary=body["summary"][1:])
        self.assertFalse(history_matches(truncated, expected))
        self.assertFalse(history_matches(dict(body, source_manifest_sha256="0" * 64), expected))

    def test_only_spark_can_supply_live_ordered_rows_and_time(self):
        case = dict(query_id="Q09", params={}, columns=["movie_id", "average_score", "review_count"],
                    rows=[[str(i), 4.0, 1] for i in range(LIMIT + 1)], coverage={"excluded_movies_without_reviews": 0})
        source = "a" * 64
        spark = dict(query_id="Q09", engine="spark", status="ok", error=None, snapshot_id=SNAPSHOT,
                     schema_version="v1.1", source_manifest_sha256=source, coverage=case["coverage"],
                     row_count=LIMIT, columns=case["columns"], rows=case["rows"][:LIMIT], truncated=True, execution_ms=7)
        offline = dict(status="error", rows=[], execution_ms=None, error={"code": "ENGINE_NOT_CONFIGURED"})
        body = dict(results=[dict(offline, engine="relational"), spark, dict(offline, engine="graph")],
                    snapshot_id=SNAPSHOT, dataset_kind="snapshot", query_id="Q09", params={"min_score": 3.0},
                    comparison={"status": "insufficient"}, limit=LIMIT)
        checked = check_live(body, case, 0, source)
        self.assertTrue(checked["passed"])
        self.assertNotIn("rows", checked)
        self.assertEqual((checked["returned_rows"], checked["live_execution_ms"]), (LIMIT, 7))
        self.assertFalse(check_live(body, case, 0, "b" * 64)["passed"])
        for changes in (dict(truncated=False), dict(rows=list(reversed(spark["rows"])))):
            damaged = deepcopy(body)
            damaged["results"][1].update(changes)
            self.assertFalse(check_live(damaged, case, 0, source)["passed"])
        body["results"][0]["execution_ms"] = 0
        self.assertFalse(check_live(body, case, 0, source)["passed"])
