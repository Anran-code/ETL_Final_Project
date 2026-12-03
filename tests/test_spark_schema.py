import hashlib
import importlib.util
import json
import tempfile
import unittest
from pathlib import Path


@unittest.skipUnless(importlib.util.find_spec("pyspark"), "requires spark/requirements.txt")
class SparkInputTests(unittest.TestCase):
    def test_field_types_and_empty_entity(self):
        from spark.snapshot_schema import CONTRACT_PATH, entity_schema, verify_input

        definition = json.loads(CONTRACT_PATH.read_text())["entities"]["movie"]
        schema = entity_schema(definition)
        self.assertEqual(schema["first_seen_at"].dataType.simpleString(), "timestamp")
        self.assertEqual(schema["release_date"].dataType.simpleString(), "date")
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "movie.jsonl"
            path.write_bytes(b"")
            verify_input(path, {"rows": 0, "sha256": hashlib.sha256(b"").hexdigest()}, definition)
            row = dict.fromkeys(definition["fields"])
            row.update(movie_id=1, canonical_title="Test", first_seen_at="2026-01-01T00:00:00Z",
                       evidence_ref="fixture")
            raw = json.dumps(row).encode() + b"\n"
            path.write_bytes(raw)
            with self.assertRaisesRegex(ValueError, "movie_id"):
                verify_input(path, {"rows": 1, "sha256": hashlib.sha256(raw).hexdigest()}, definition)
