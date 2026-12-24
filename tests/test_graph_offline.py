import csv
import hashlib
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock

from etl.pipeline import build_snapshot
from graph.importer import graph_id
from graph.snapshot import SnapshotError
from scripts.joint.graph.publish import publish
from scripts.joint.graph.stage import csv_line, stage


FIXTURE = Path(__file__).parent / 'fixtures' / 'integration'


class GraphOfflineTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        root = Path(tmp.name)
        self.work = root / 'dedicated'
        self.source = root / 'snapshot'
        self.expected = root / 'frozen.json'
        self.manifest = build_snapshot(FIXTURE / 'snap.txt', FIXTURE / 'catalog.json',
                                       self.source, 'fixture-offline')
        self.expected.write_bytes((self.source / 'manifest.json').read_bytes())

    def test_csv_preserves_null_empty_string_multiline_and_quotes(self):
        self.assertEqual(csv_line([None, '', 'a"b', 'c\r\nd', True, False]),
                         ',"","a""b","c\r\nd","true","false"\n')

    def test_staging_maps_nodes_and_edges_and_refuses_reuse(self):
        files, meta = stage(self.source, self.expected, self.work, 2)
        self.assertEqual(meta['counts'], self.manifest['counts'])
        self.assertEqual(sum(meta['relations'].values()), 89)
        self.assertEqual(meta['relations']['LINEAGE_INPUT'] + meta['relations']['LINEAGE_OUTPUT'], 33)
        self.assertEqual(meta['relations']['ACTED_IN'] + meta['relations']['DIRECTED'], 7)
        labels = {label for kind, label, path in files if kind == 'nodes' and path.is_file()}
        self.assertEqual(len(labels), 11)
        with (self.work / 'csv' / 'n_movie.csv').open(encoding='utf-8', newline='') as stream:
            movie = next(csv.DictReader(stream))
        self.assertEqual(movie['gid:string'], graph_id('fixture-offline', movie['movie_id:ID(movie)']))
        with self.assertRaises(FileExistsError):
            stage(self.source, self.expected, self.work, 1)

    def test_changed_manifest_or_data_cannot_reach_import(self):
        self.expected.write_bytes(b'{}')
        with self.assertRaisesRegex(SnapshotError, 'Frozen manifest'):
            stage(self.source, self.expected, self.work, 1)
        self.assertFalse(self.work.exists())
        self.expected.write_bytes((self.source / 'manifest.json').read_bytes())
        with (self.source / 'credit.jsonl').open('ab') as stream:
            stream.write(b'\n')
        with self.assertRaisesRegex(SnapshotError, 'SHA-256'):
            stage(self.source, self.expected, self.work, 1)
        self.assertFalse((self.work / 'csv').exists())

    def test_missing_reference_rejected_even_when_declared_digest_matches(self):
        path = self.source / 'credit.jsonl'
        rows = path.read_text(encoding='utf-8').splitlines()
        rows[0] = json.dumps({**json.loads(rows[0]), 'movie_id': 'missing'})
        path.write_text('\n'.join(rows) + '\n', encoding='utf-8')
        self.manifest['files']['credit']['sha256'] = hashlib.sha256(path.read_bytes()).hexdigest()
        self.expected.write_text(json.dumps(self.manifest), encoding='utf-8')
        (self.source / 'manifest.json').write_bytes(self.expected.read_bytes())
        with self.assertRaisesRegex(SnapshotError, 'missing endpoint'):
            stage(self.source, self.expected, self.work, 1)

    def test_wrong_database_marker_blocks_writes(self):
        self.work.mkdir()
        meta = dict(load_id='new-load', snapshot_id=self.manifest['snapshot_id'],
                    schema_version=self.manifest['schema_version'], counts=self.manifest['counts'],
                    manifest_sha256=hashlib.sha256(self.expected.read_bytes()).hexdigest())
        (self.work / 'import.json').write_text(json.dumps(meta), encoding='utf-8')
        client = Mock()
        client.run.return_value = [{'props': {'status': 'ready'}}]
        with self.assertRaisesRegex(SnapshotError, 'unaccepted snapshot'):
            publish(client, self.work, self.source)
        client.run.assert_called_once_with('MATCH (s:Snapshot) RETURN properties(s) AS props')
        self.assertFalse((self.work / 'ready.json').exists())
