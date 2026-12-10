import tempfile
import unittest
from unittest.mock import patch
from pathlib import Path

from etl.pipeline import build_snapshot
from graph.importer import import_snapshot
from graph.client import GraphError


FIXTURE = Path(__file__).parent / 'fixtures' / 'integration'


class RecordingClient:
    def __init__(self):
        self.calls = []

    def run(self, statement, params=None):
        self.calls.append((statement, params or {}))
        if 'RETURN s.manifest_sha256 AS manifest_sha256' in statement:
            return []
        if 'RETURN count(n) AS count' in statement:
            return [{'count': len((params or {}).get('rows', []))}]
        return []


class ImportTests(unittest.TestCase):
    def test_explicit_trust_skips_full_validation_and_records_receipt(self):
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp) / 'snapshot'
            build_snapshot(FIXTURE / 'snap.txt', FIXTURE / 'catalog.json', out, 'trusted')
            with patch('graph.importer.validate_snapshot', side_effect=AssertionError('must skip')):
                receipt = import_snapshot(out, RecordingClient(), verify_counts=False, trust_snapshot=True)
            self.assertEqual(receipt['validation_mode'], 'user_attested')
            self.assertEqual(receipt['status'], 'ready')

    def test_trusted_import_still_rejects_changed_manifest_identity(self):
        from graph.snapshot import SnapshotError
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp) / 'snapshot'
            build_snapshot(FIXTURE / 'snap.txt', FIXTURE / 'catalog.json', out, 'trusted')
            class ExistingClient(RecordingClient):
                def run(self, statement, params=None):
                    if 'RETURN s.manifest_sha256' in statement:
                        return [{'manifest_sha256': 'different', 'status': 'failed'}]
                    raise AssertionError('must not mutate database')
            with self.assertRaises(SnapshotError):
                import_snapshot(out, ExistingClient(), trust_snapshot=True)

    def test_locked_progress_file_does_not_fail_import(self):
        from graph.progress import write_progress
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp) / 'snapshot'
            build_snapshot(FIXTURE / 'snap.txt', FIXTURE / 'catalog.json', out, 'locked-progress')
            with patch.object(Path, 'replace', side_effect=PermissionError('locked')), patch('graph.progress.time.sleep'):
                receipt = import_snapshot(out, RecordingClient(), verify_counts=False,
                                          progress=lambda event: write_progress(Path(tmp) / 'progress.json', event))
            self.assertEqual(receipt['status'], 'ready')

    def test_retries_are_bounded(self):
        from graph.importer import _ImportClient
        from unittest.mock import Mock
        raw = Mock()
        raw.run.side_effect = GraphError('offline', 'ENGINE_UNAVAILABLE')
        with patch('graph.importer.time.sleep') as sleep:
            with self.assertRaises(GraphError):
                _ImportClient(raw, None).run('RETURN 1')
        self.assertEqual(raw.run.call_count, 4)
        self.assertEqual(sleep.call_count, 3)

    def test_transient_failure_replays_same_batch_and_records_progress(self):
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp) / 'snapshot'
            build_snapshot(FIXTURE / 'snap.txt', FIXTURE / 'catalog.json', out, 'retry-test')
            class FlakyClient(RecordingClient):
                failed = False
                def run(self, statement, params=None):
                    if 'MERGE (n:Movie' in statement and not self.failed:
                        self.failed = True
                        raise GraphError('connection timed out', 'QUERY_TIMEOUT')
                    return super().run(statement, params)
            events = []
            with patch('graph.importer.time.sleep') as sleep:
                receipt = import_snapshot(out, FlakyClient(), verify_counts=False, progress=events.append)
            self.assertEqual(receipt['status'], 'ready')
            sleep.assert_called_once()
            self.assertTrue(any(e['phase'] == 'retrying' for e in events))
            self.assertEqual(events[-1]['phase'], 'ready')

    def test_permanent_error_is_not_retried_and_original_is_preserved(self):
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp) / 'snapshot'
            build_snapshot(FIXTURE / 'snap.txt', FIXTURE / 'catalog.json', out, 'failure-test')
            original = GraphError('bad statement', 'INTERNAL_ERROR')
            class BrokenClient(RecordingClient):
                def run(self, statement, params=None):
                    if 'MERGE (n:Movie' in statement:
                        raise original
                    if "SET s.status = 'failed'" in statement:
                        raise GraphError('cleanup failed')
                    return super().run(statement, params)
            events = []
            with patch('graph.importer.time.sleep') as sleep:
                with self.assertRaises(GraphError) as caught:
                    import_snapshot(out, BrokenClient(), verify_counts=False, progress=events.append)
            self.assertIs(caught.exception, original)
            self.assertEqual(events[-1]['phase'], 'failed')

    def test_import_batches_all_entities_and_marks_ready_last(self):
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp) / 'snapshot'
            build_snapshot(FIXTURE / 'snap.txt', FIXTURE / 'catalog.json', out, 'graph-test')
            client = RecordingClient()
            receipt = import_snapshot(out, client, batch_size=2, verify_counts=False)
            self.assertEqual(receipt['counts']['movie'], 2)
            self.assertEqual(receipt['counts']['lineage_link'], 33)
            statements = [statement for statement, _ in client.calls]
            self.assertTrue(any('MERGE (n:Movie' in s for s in statements))
            self.assertTrue(any('MERGE (a)-[r:ACTED_IN]->(b)' in s for s in statements))
            self.assertTrue(any('MERGE (a)-[r:LINEAGE_INPUT]->(b)' in s for s in statements))
            self.assertIn("SET s.status = 'ready'", statements[-1])
