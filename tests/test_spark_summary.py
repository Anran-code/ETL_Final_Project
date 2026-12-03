import importlib.util
import json
import tempfile
import unittest
from pathlib import Path


@unittest.skipUnless(importlib.util.find_spec("pyspark"), "requires spark/requirements.txt")
class SummaryPublicationTests(unittest.TestCase):
    def test_incomplete_stale_and_damaged_summary_are_rejected(self):
        from spark.load import parquet_inventory
        from spark.summary import read_summary, summary_directory

        source = {"snapshot_id": "fixture-v1", "source_manifest_sha256": "a" * 64}
        with tempfile.TemporaryDirectory() as tmp:
            root = summary_directory(tmp, source)
            data = root / "movie_reviews"
            data.mkdir(parents=True)
            part = data / "part-00000.parquet"
            part.write_bytes(b"sample bytes for inventory check")
            with self.assertRaisesRegex(ValueError, "Build"):
                read_summary(tmp, source)
            receipt = {**source, "definition_sha256": root.name, "files": parquet_inventory(root)}
            (root / "receipt.json").write_text(json.dumps(receipt), encoding="utf-8")
            self.assertEqual(read_summary(tmp, source), receipt)
            with self.assertRaisesRegex(ValueError, "Build"):
                read_summary(tmp, {**source, "source_manifest_sha256": "b" * 64})
            with self.assertRaisesRegex(ValueError, "SHA-256"):
                read_summary(tmp, {**source, "source_manifest_sha256": "../outside"})
            part.write_bytes(b"changed")
            with self.assertRaisesRegex(ValueError, "verification"):
                read_summary(tmp, source)
