"""The independent streaming reference must reproduce the shared, hand-authored fixture."""
import json
import tempfile
import unittest
from pathlib import Path

from benchmarks.reference import Reference
from etl.pipeline import build_snapshot


class ReferenceTests(unittest.TestCase):
    def test_independent_answers_match_twenty_hand_authored_cases(self):
        fixture = Path(__file__).parent / 'fixtures/integration'
        cases = json.loads((fixture / 'query_cases.json').read_text(encoding='utf-8'))
        with tempfile.TemporaryDirectory() as root:
            source = Path(root) / 'source'
            build_snapshot(fixture / 'snap.txt', fixture / 'catalog.json', source, 'reference-test')
            reference = Reference(source, cases)
            self.assertEqual([reference.answer(c) for c in cases], cases)
            self.assertEqual(len(reference.checked), 9)
