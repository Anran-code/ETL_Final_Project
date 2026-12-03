import unittest
from copy import deepcopy

from benchmarks.results import assess


class ComparisonTests(unittest.TestCase):
    def test_scores_are_tolerant_but_counts_and_coverage_are_exact(self):
        case = dict(query_id="Q09", columns=["movie_id", "average_score", "review_count"],
                    rows=[["a", 4, 2], ["b", 4, 1]], coverage={"excluded": 0})
        response = dict(engine="spark", query_id="Q09", snapshot_id="s", schema_version="v1",
                        status="ok", error=None, execution_ms=3.2, row_count=2, truncated=False,
                        columns=case["columns"], rows=[["b", "4", 1], ["a", 4.0000001, 2]],
                        coverage={"excluded": 0})
        def check(r):
            return assess(r, case, "s", "spark", "v1", 2)
        self.assertEqual(check(response)["status"], "ok")
        for field, value in (("rows", [["b", 4, True], ["a", 4, 2]]),
                             ("rows", [["a", 4, 2], ["a", 4, 2]]),
                             ("rows", [["a", 4.001, 2], ["b", 4, 1]]),
                             ("coverage", {"excluded": False})):
            result = check(dict(response, **{field: value}))
            self.assertEqual(result["status"], "mismatch")
            self.assertIsNone(result["execution_ms"])
        cut = deepcopy(response)
        cut.update(rows=[["a", 4.0, 2]], row_count=1, truncated=True)
        self.assertEqual(assess(cut, case, "s", "spark", "v1", 1)["status"], "ok")

    def test_preserves_rank_and_failure_semantics(self):
        case = dict(query_id="Q14", columns=["actor_a", "actor_b", "review_count"],
                    rows=[["a", "b", 2], ["a", "c", 2]], coverage={})
        response = dict(case, rows=list(reversed(case["rows"])), engine="graph", snapshot_id="s",
                        schema_version="v1", status="ok", execution_ms=4.2, row_count=2,
                        truncated=False, error=None)
        self.assertEqual(assess(response, case, "s", "graph", "v1", 10)["status"], "mismatch")
        response.update(rows=[], status="timeout", execution_ms=None, row_count=0,
                        error={"code": "QUERY_TIMEOUT", "message": "deadline"})
        self.assertIsNone(assess(response, case, "s", "graph", "v1", 10)["execution_ms"])
        response.update(rows=[], status="ok", execution_ms=2.1, error=None)
        self.assertEqual(assess(response, dict(case, rows=[]), "s", "graph", "v1", 10)["status"], "ok")
