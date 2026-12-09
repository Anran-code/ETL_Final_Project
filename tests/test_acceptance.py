"""A complete acceptance must fail closed before connecting when workload coverage is missing."""
import hashlib
import json
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from relational.acceptance import main, validate_complete_cases


class AcceptanceTests(unittest.TestCase):
    def test_incomplete_or_empty_answers_cannot_pass_full_acceptance(self):
        cases = json.loads(Path('tests/fixtures/integration/query_cases.json').read_text(encoding='utf-8'))
        validate_complete_cases(cases)
        with tempfile.TemporaryDirectory() as root:
            root = Path(root)
            for selected in (cases[:-1], [], cases[:-1] + [cases[0]], cases + [dict(query_id='Q99')]):
                with self.subTest(ids=[c['query_id'] for c in selected]):
                    raw = json.dumps(selected).encode()
                    (root / 'cases.json').write_bytes(raw)
                    (root / 'reference.json').write_text(json.dumps(dict(snapshot_id='fixture-a-v1',
                        answer_sha256=hashlib.sha256(raw).hexdigest())), encoding='utf-8')
                    args = ['acceptance', '--snapshot-id', 'fixture-a-v1', '--cases', str(root / 'cases.json'),
                            '--reference-receipt', str(root / 'reference.json'), '--http', '--output', str(root / 'result.json')]
                    with patch.object(sys, 'argv', args), patch('relational.acceptance.connect') as connect:
                        with self.assertRaisesRegex(ValueError, 'Q01-Q20'):
                            main()
                        connect.assert_not_called()
                    self.assertFalse((root / 'result.json').exists())
