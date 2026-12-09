"""Malformed handoff metadata must use the normal rejected-receipt path."""
import json
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import MagicMock, patch

from etl.pipeline import build_snapshot
from relational.load import main


class ManifestTests(unittest.TestCase):
    def test_missing_or_invalid_checksum_produces_rejected_receipt(self):
        fixture = Path('tests/fixtures/integration')
        with tempfile.TemporaryDirectory() as root:
            root = Path(root)
            source = root / 'source'
            build_snapshot(fixture / 'snap.txt', fixture / 'catalog.json', source, 'bad-manifest')
            path = source / 'manifest.json'
            original = json.loads(path.read_bytes())
            for value in (None, '', 'not-a-checksum', 123):
                with self.subTest(checksum=value):
                    manifest = json.loads(json.dumps(original))
                    if value is None:
                        del manifest['files']['review']['sha256']
                    else:
                        manifest['files']['review']['sha256'] = value
                    path.write_text(json.dumps(manifest), encoding='utf-8')
                    connection = MagicMock()
                    args = ['load', '--source', str(source), '--receipt', str(root / 'rejected.json')]
                    with patch.object(sys, 'argv', args), patch('relational.load.connect', return_value=connection), patch('builtins.print'):
                        self.assertEqual(main(), 1)
                    receipt = json.loads((root / 'rejected.json').read_text(encoding='utf-8'))
                    self.assertEqual(receipt['status'], 'rejected')
                    self.assertEqual(receipt['imported_rows'], 0)
                    self.assertEqual(receipt['error']['code'], 'ValueError')
                    connection.cursor.assert_not_called()
