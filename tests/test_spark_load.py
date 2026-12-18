import hashlib
import importlib.util
import json
import tempfile
import unittest
from pathlib import Path

from etl.pipeline import build_snapshot


@unittest.skipUnless(importlib.util.find_spec("pyspark"), "requires spark/requirements.txt")
class ParquetLoadTests(unittest.TestCase):
    def test_publish_empty_entities_replay_and_isolate_failure(self):
        from spark.load import load_snapshot
        from spark.runtime import open_session

        fixtures = Path(__file__).parent / "fixtures"
        with tempfile.TemporaryDirectory() as tmp, open_session("local[2]", "load-test") as session:
            root = Path(tmp)
            source, warehouse = root / "source", root / "warehouse"
            catalog = root / "catalog.json"
            catalog.write_text('{"sources": []}', encoding="utf-8")
            manifest = build_snapshot(fixtures / "snap_sample.txt", catalog, source, "empty-films")
            frozen = root / "frozen-manifest.json"
            frozen.write_bytes((source / "manifest.json").read_bytes())
            receipt = load_snapshot(session, source, warehouse, expected_manifest=frozen)
            self.assertEqual(receipt["source_manifest_sha256"], hashlib.sha256(frozen.read_bytes()).hexdigest())
            self.assertEqual(len(receipt["counts"]), 13)
            self.assertEqual(receipt["counts"]["movie"], 0)
            movies = session.read.parquet((warehouse / "empty-films" / "movie").as_uri())
            self.assertEqual(movies.schema["release_date"].dataType.simpleString(), "date")
            self.assertEqual(receipt, load_snapshot(session, source, warehouse))
            frozen.write_bytes(frozen.read_bytes() + b"\n")
            with self.assertRaisesRegex(ValueError, "manifest SHA-256 mismatch"):
                load_snapshot(session, source, warehouse, expected_manifest=frozen)

            part = warehouse / "empty-films" / receipt["files"][0]["path"]
            with part.open("ab") as stream:
                stream.write(b"broken")
            with self.assertRaisesRegex(ValueError, "inventory mismatch"):
                load_snapshot(session, source, warehouse)

            # A duplicate primary key in a hash-consistent input fails after staging begins.
            manifest["snapshot_id"] = "duplicate-movies"
            movie = source / "movie.jsonl"
            row = {"movie_id": "001", "canonical_title": "A", "first_seen_at": "2026-01-01T00:00:00Z",
                   "release_year": None, "release_date": None, "release_precision": None,
                   "series_id": None, "evidence_ref": "fixture"}
            raw = ((json.dumps(row) + "\n") * 2).encode()
            movie.write_bytes(raw)
            manifest["files"]["movie"].update(rows=2, sha256=hashlib.sha256(raw).hexdigest())
            manifest["counts"]["movie"] = 2
            (source / "manifest.json").write_text(json.dumps(manifest), encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "movie: Parquet row or primary key"):
                load_snapshot(session, source, warehouse)
            self.assertFalse((warehouse / "duplicate-movies").exists())
            self.assertEqual(list(warehouse.glob(".building-*")), [])
            movie.write_bytes(b"")
            with self.assertRaisesRegex(ValueError, "source hash or row count"):
                load_snapshot(session, source, warehouse)
