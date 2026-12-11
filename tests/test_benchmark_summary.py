import copy
import json
import tempfile
import unittest
from pathlib import Path
from xml.etree import ElementTree as ET

from benchmarks.summarize import layout_changes, main, summarize
from benchmarks.compare_relational import compare


ROOT = Path(__file__).resolve().parents[1]
FIXTURE = ROOT / "docs/evidence/b05-spark-fixture-benchmark.json"


def benchmark(layouts, *, snapshot="snapshot-1"):
    source = json.loads(FIXTURE.read_bytes())
    source.update(run_id="one", snapshot_id=snapshot, dataset_kind="snapshot",
                  reference_receipt=dict(snapshot_id=snapshot, answer_sha256="b" * 64,
                                         source_manifest_sha256=source["source_manifest_sha256"]))
    runs = source["runs"]
    source["targets"] = {}
    source["runs"] = []
    for engine, layout, values in layouts:
        label = engine + "-" + layout
        source["targets"][label] = dict(engine=engine, layout=layout, version="1", resources={"cores": 2})
        source["runs"].extend(dict(r, target=label, execution_ms=ms,
                                   source_manifest_sha256=source["source_manifest_sha256"])
                              for r, ms in zip(runs, [999, *values]))
    return source


def three_engine(spark_layout):
    report = benchmark([("relational", "optimized", [2] * 5), ("spark", spark_layout, [10] * 5),
                        ("graph", "current", [3] * 5)])
    labels = list(report["targets"])
    report["runs"].sort(key=lambda row: (row["repeat"], (labels.index(row["target"]) - row["repeat"]) % 3))
    return report


class SummaryTests(unittest.TestCase):
    def test_old_fixture_cli_outputs_traceable_summary_and_svg(self):
        with tempfile.TemporaryDirectory() as tmp:
            output, chart = Path(tmp) / "report.json", Path(tmp) / "chart.svg"
            self.assertEqual(main(["--report", str(FIXTURE), "--output", str(output), "--chart", str(chart)]), 0)
            result = json.loads(output.read_bytes())
            self.assertEqual(result["dataset_kind"], "artificial")
            self.assertEqual(len(result["reports"][0]["report_sha256"]), 64)
            row = result["reports"][0]["rows"][0]
            self.assertEqual((row["min_ms"], row["median_ms"], row["max_ms"]),
                             (587.9540799996903, 678.5287669999889, 786.6828010000972))
            self.assertIn("Artificial sample", "".join(ET.parse(chart).getroot().itertext()))

    def test_params_cases_and_regression_percent(self):
        report = benchmark([("spark", "baseline", [1, 2, 3, 4, 5]), ("spark", "materialized", [6] * 5)])
        report["cases"].append(dict(report["cases"][0], params={"min_score": 4}, answer_sha256="c" * 64))
        report["runs"] += [dict(run, case_index=1, execution_ms=0) for run in report["runs"]]
        result = summarize(report)
        pairs = layout_changes(result, result)
        self.assertEqual([(p["speedup"], p["time_saved_percent"]) for p in pairs], [(0.5, -100), (None, None)])
        self.assertNotEqual(pairs[0]["params"], pairs[1]["params"])
        self.assertEqual(result["rows"][0]["min_ms"], 1)
        self.assertEqual(result["rows"][0]["max_ms"], 5)

    def test_incomplete_runs_are_diagnostic_only(self):
        for mutation in ("duplicate", "missing_warmup", "duplicate_warmup", "timeout", "aborted", "bad_ms"):
            with self.subTest(mutation=mutation):
                report = benchmark([("spark", "baseline", [2] * 5), ("spark", "materialized", [1] * 5)])
                runs = report["runs"]
                if mutation == "duplicate":
                    runs[4]["repeat"] = 3
                elif mutation == "missing_warmup":
                    del runs[0]
                elif mutation == "duplicate_warmup":
                    runs.append(dict(runs[0]))
                elif mutation == "timeout":
                    runs[3].update(status="timeout", error={"code": "BENCHMARK_TIMEOUT"}, execution_ms=None)
                elif mutation == "aborted":
                    report["aborted"] = True
                else:
                    runs[3]["execution_ms"] = float("nan")
                result = summarize(report)
                self.assertFalse(result["complete"])
                self.assertEqual(layout_changes(result, result), [])
                self.assertEqual(result["rows"][0]["median_ms"], 2)

    def test_snapshot_provenance(self):
        report = three_engine("baseline")
        for change in ({"snapshot_id": "fixture-v1"}, {"reference_receipt": None},
                       {"source_manifest_sha256": "0" * 64}, {"answer_sha256": "a" * 64}):
            with self.subTest(change=change), self.assertRaises(ValueError):
                summarize(dict(report, **change))
        report["runs"][0]["source_manifest_sha256"] = "d" * 64
        result = summarize(report)
        self.assertFalse(result["complete"])
        self.assertIn("source manifest", result["rows"][0]["issues"][0])

    def test_missing_or_contradictory_evidence_excludes_a_success(self):
        first = summarize(three_engine("baseline"))
        for field, replacement in (("row_count", None), ("row_count", True), ("row_count", 999999),
                                   ("result_sha256", None), ("result_sha256", "invalid"),
                                   ("source_manifest_sha256", None), ("source_manifest_sha256", "d" * 64),
                                   ("execution_ms", None), ("execution_ms", float("inf")),
                                   ("error", None), ("error", {"code": "SOURCE_MISMATCH"})):
            with self.subTest(field=field, replacement=replacement):
                report = dict(three_engine("materialized"), run_id="two")
                row = next(r for r in report["runs"] if r["target"] == "relational-optimized" and r["repeat"] == 1)
                if replacement is None:
                    del row[field]
                else:
                    row[field] = replacement
                second = summarize(report)
                self.assertFalse(second["complete"])
                self.assertEqual(len(second["rows"][0]["measurements"]), 4)
                self.assertEqual(layout_changes(first, second), [])

    def test_serial_rotation_and_relational_original_entry_point(self):
        report = three_engine("baseline")
        report["runs"][3], report["runs"][4] = report["runs"][4], report["runs"][3]
        result = summarize(report)
        self.assertFalse(result["complete"])
        self.assertIn("serial rotation", result["issues"][0])
        docs = ROOT / "docs/evidence"
        before, after = [json.loads((docs / f"a04-full-{layout}.json").read_bytes())
                         for layout in ("baseline", "optimized")]
        self.assertTrue(compare(before, after)["passed"])
        measured = next(r for r in before["runs"] if r["phase"] == "measurement" and r["repeat"] == 2)
        measured["repeat"] = 1
        with self.assertRaisesRegex(ValueError, "Duplicate measurement repeat 1"):
            compare(before, after)

    def test_pairing_requires_two_matched_three_engine_runs(self):
        baseline = summarize(three_engine("baseline"))
        optimized = summarize(dict(three_engine("materialized"), run_id="two"))
        self.assertEqual([p["engine"] for p in layout_changes(baseline, optimized)], ["spark"])
        for field in ("source_manifest_sha256", "cache_state", "code_version", "limit", "cases", "answer_sha256"):
            with self.subTest(field=field), self.assertRaisesRegex(ValueError, field):
                layout_changes(baseline, dict(optimized, **{field: "changed"}))
        alternate = copy.deepcopy(optimized)
        alternate["targets"]["spark-materialized"]["resources"]["cores"] = 4
        with self.assertRaisesRegex(ValueError, "resources"):
            layout_changes(baseline, alternate)
        single = summarize(benchmark([("graph", "current", [3] * 5)]))
        with self.assertRaisesRegex(ValueError, "one target per engine"):
            layout_changes(single, optimized)
