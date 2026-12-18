import hashlib
import importlib.util
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch


@unittest.skipUnless(importlib.util.find_spec("pyspark"), "requires spark/requirements.txt")
class SparkInputTests(unittest.TestCase):
    def test_frozen_manifest_mismatch_precedes_jsonl_validation(self):
        from etl.pipeline import build_snapshot
        from spark.snapshot_schema import inspect_source

        fixture = Path(__file__).parent / "fixtures/integration"
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            source = root / "source"
            manifest = build_snapshot(fixture / "snap.txt", fixture / "catalog.json", source, "fixture-v1")
            source_manifest = source / "manifest.json"
            frozen = root / "frozen-manifest.json"
            frozen.write_bytes(source_manifest.read_bytes())
            raw = frozen.read_bytes()
            # Change only line endings, then change content while retaining the same snapshot ID.
            changed_lines = raw.replace(b"\r\n", b"\n")
            if changed_lines == raw:
                changed_lines = raw.replace(b"\n", b"\r\n")
            changed_content = json.dumps(dict(manifest, created_at="2000-01-01T00:00:00Z")).encode()
            self.assertEqual(json.loads(changed_lines), manifest)
            for incoming in (changed_lines, changed_content):
                with self.subTest(digest=hashlib.sha256(incoming).hexdigest()):
                    source_manifest.write_bytes(incoming)
                    with patch("spark.snapshot_schema.verify_input") as verify:
                        with self.assertRaisesRegex(ValueError, "manifest SHA-256 mismatch"):
                            inspect_source(source, expected_manifest=frozen)
                        verify.assert_not_called()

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
