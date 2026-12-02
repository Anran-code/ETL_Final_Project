import json
import tempfile
import unittest
from pathlib import Path

from etl.pipeline import build_snapshot, load_catalog, read_records


ROOT = Path(__file__).resolve().parent / "fixtures"


class PipelineTests(unittest.TestCase):
    def test_streaming_snapshot_and_lineage(self):
        with tempfile.TemporaryDirectory() as directory:
            out = Path(directory) / "snapshot"
            manifest = build_snapshot(ROOT / "snap_sample.txt", ROOT / "reviewed_catalog.json", out, "fixture-v1")
            self.assertEqual(manifest["final_status_counts"], {
                "retained": 2, "non_movie": 1, "unknown": 1, "duplicate": 1, "invalid": 1
            })
            self.assertEqual(manifest["counts"]["movie"], 1)
            self.assertEqual(manifest["counts"]["version"], 2)
            self.assertEqual(manifest["counts"]["source_record"], 6)
            reviews = [json.loads(line) for line in (out / "review.jsonl").read_text(encoding="utf-8").splitlines()]
            self.assertEqual(len(reviews), 2)
            self.assertIn("second line of review", reviews[0]["text"])
            links = [json.loads(line) for line in (out / "lineage_link.jsonl").read_text(encoding="utf-8").splitlines()]
            self.assertTrue(any(x["entity_type"] == "source_item" and x["entity_id"] == "snap:B000000001" for x in links))
            self.assertTrue(any(x["entity_type"] == "movie" and x["entity_id"] == "m1" for x in links))
            with self.assertRaises(FileExistsError):
                build_snapshot(ROOT / "snap_sample.txt", ROOT / "reviewed_catalog.json", out, "fixture-v1")

    def test_record_boundaries(self):
        records = list(read_records(ROOT / "snap_sample.txt"))
        self.assertEqual(len(records), 6)
        self.assertEqual(records[0][0], 1)
        self.assertEqual(records[0][1]["review/text"], "First line\nsecond line of review")

    def test_conflicting_catalog_mapping_is_rejected(self):
        with tempfile.TemporaryDirectory() as directory:
            catalog = json.loads((ROOT / "reviewed_catalog.json").read_text(encoding="utf-8"))
            catalog["sources"][1]["title"] = "Conflicting title for m1"
            path = Path(directory) / "catalog.json"
            path.write_text(json.dumps(catalog), encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "Conflicting movie metadata"):
                load_catalog(path)


if __name__ == "__main__":
    unittest.main()
