import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from graph.progress import write_progress


class ProgressTests(unittest.TestCase):
    def test_windows_sharing_failure_retries_and_recovers(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / 'progress.json'
            original = Path.replace
            attempts = []
            def replace(source, target):
                attempts.append(1)
                if len(attempts) == 1:
                    raise PermissionError('file is in use')
                return original(source, target)
            with patch.object(Path, 'replace', replace), patch('graph.progress.time.sleep'):
                self.assertTrue(write_progress(path, {'phase': 'ready'}))
            self.assertEqual(json.loads(path.read_text())['phase'], 'ready')

    def test_persistent_lock_does_not_abort_import_and_records_warning(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / 'progress.json'
            with patch.object(Path, 'replace', side_effect=PermissionError('locked')), patch('graph.progress.time.sleep'):
                self.assertFalse(write_progress(path, {'phase': 'importing'}))
            self.assertIn('locked', path.with_suffix('.warnings.log').read_text())
            self.assertTrue(write_progress(path, {'phase': 'ready'}))

    def test_unwritable_directory_does_not_raise(self):
        with patch.object(Path, 'mkdir', side_effect=PermissionError('denied')):
            self.assertFalse(write_progress(Path('missing/progress.json'), {'phase': 'failed'}))
