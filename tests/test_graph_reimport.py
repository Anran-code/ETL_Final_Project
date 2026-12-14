import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, patch

from graph.reimport import run


class ReimportTests(unittest.TestCase):
    def execute_case(self, before, after=None, import_error=None):
        manifest = {'snapshot_id': 'fixture', '_manifest_sha256': 'sha',
                    'schema_version': 'v1.1', 'counts': {'movie': 2}}
        with tempfile.TemporaryDirectory() as tmp:
            output = Path(tmp) / 'result.json'
            with patch('graph.reimport.read_attested_manifest', return_value=manifest), \
                 patch('graph.reimport.inventory', side_effect=[before, after]), \
                 patch('graph.reimport.import_snapshot', return_value={'status': 'ready'},
                       side_effect=import_error) as importer:
                try:
                    run(Path(tmp), output, Mock())
                except (ValueError, RuntimeError):
                    pass
                report = json.loads(output.read_text(encoding='utf-8'))
                return report, importer

    def state(self):
        return {'status': 'ready', 'manifest_sha256': 'sha', 'schema_version': 'v1.1',
                'counts': {'movie': 2}, 'relations': [{'relation': 'VERSION_OF', 'count': 3}]}

    def test_identity_mismatch_never_imports(self):
        before = self.state()
        before['manifest_sha256'] = 'wrong'
        report, importer = self.execute_case(before)
        self.assertEqual(report['status'], 'failed')
        importer.assert_not_called()

    def test_full_replay_required_and_inventories_preserved(self):
        report, importer = self.execute_case(self.state(), self.state())
        self.assertEqual(report['status'], 'passed')
        self.assertEqual(report['before'], report['after'])
        importer.assert_called_once()
        self.assertNotIn('trust_snapshot', importer.call_args.kwargs)
        self.assertNotIn('verify_counts', importer.call_args.kwargs)

    def test_auxiliary_relationship_growth_fails(self):
        after = self.state()
        after['relations'][0]['count'] += 1
        report, _ = self.execute_case(self.state(), after)
        self.assertEqual(report['status'], 'failed')

    def test_import_failure_retains_before_and_error(self):
        report, _ = self.execute_case(self.state(), import_error=RuntimeError('offline'))
        self.assertEqual(report['status'], 'failed')
        self.assertIn('before', report)
        self.assertNotIn('after', report)
        self.assertEqual(report['error'], 'offline')

    def test_existing_evidence_not_overwritten(self):
        with tempfile.TemporaryDirectory() as tmp:
            output = Path(tmp) / 'result.json'
            output.write_text('original', encoding='utf-8')
            with self.assertRaises(FileExistsError):
                run(tmp, output, Mock())
            self.assertEqual(output.read_text(encoding='utf-8'), 'original')
