import json
import tempfile
import unittest
from pathlib import Path

from etl.pipeline import build_snapshot
from graph.snapshot import SnapshotError, validate_snapshot


FIXTURE = Path(__file__).parent / 'fixtures' / 'integration'


class SnapshotValidationTests(unittest.TestCase):
    def test_fixture_validates_all_entities(self):
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp) / 'snapshot'
            build_snapshot(FIXTURE / 'snap.txt', FIXTURE / 'catalog.json', out, 'graph-test')
            manifest = validate_snapshot(out)
            self.assertEqual(manifest['counts']['movie'], 2)
            self.assertEqual(manifest['counts']['lineage_link'], 33)

    def test_corrupt_file_is_rejected(self):
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp) / 'snapshot'
            build_snapshot(FIXTURE / 'snap.txt', FIXTURE / 'catalog.json', out, 'graph-test')
            with (out / 'movie.jsonl').open('ab') as stream:
                stream.write(b'\n')
            with self.assertRaisesRegex(SnapshotError, 'SHA-256'):
                validate_snapshot(out)

    def test_unknown_lineage_endpoint_is_rejected(self):
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp) / 'snapshot'
            build_snapshot(FIXTURE / 'snap.txt', FIXTURE / 'catalog.json', out, 'graph-test')
            path = out / 'lineage_link.jsonl'
            rows = [json.loads(line) for line in path.read_text(encoding='utf-8').splitlines()]
            rows[0]['entity_id'] = 'missing'
            path.write_text(''.join(json.dumps(row) + '\n' for row in rows), encoding='utf-8')
            import hashlib
            manifest_path = out / 'manifest.json'
            manifest = json.loads(manifest_path.read_text(encoding='utf-8'))
            manifest['files']['lineage_link']['sha256'] = hashlib.sha256(path.read_bytes()).hexdigest()
            manifest_path.write_text(json.dumps(manifest), encoding='utf-8')
            with self.assertRaisesRegex(SnapshotError, 'missing endpoint'):
                validate_snapshot(out)

    def test_manifest_status_counts_must_match_records(self):
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp) / 'snapshot'
            build_snapshot(FIXTURE / 'snap.txt', FIXTURE / 'catalog.json', out, 'graph-test')
            path = out / 'manifest.json'
            manifest = json.loads(path.read_text(encoding='utf-8'))
            manifest['final_status_counts']['retained'] = 4
            path.write_text(json.dumps(manifest), encoding='utf-8')
            with self.assertRaisesRegex(SnapshotError, 'status counts'):
                validate_snapshot(out)
