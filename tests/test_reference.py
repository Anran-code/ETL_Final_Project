"""The independent streaming reference must reproduce the shared, hand-authored fixture."""
import json
import hashlib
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

    def test_calendar_answers_accept_basic_and_extended_iso_dates(self):
        fixture = Path(__file__).parent / 'fixtures/integration'
        with tempfile.TemporaryDirectory() as root:
            source = Path(root) / 'source'
            build_snapshot(fixture / 'snap.txt', fixture / 'catalog.json', source, 'reference-dates')
            for value in ('20201201', '2020-12-01'):
                with self.subTest(date=value):
                    path = source / 'movie.jsonl'
                    movies = [json.loads(line) for line in path.read_bytes().splitlines()]
                    for movie in movies:
                        if movie['movie_id'] == 'm1':
                            movie['release_date'] = value
                    raw = b''.join((json.dumps(movie) + '\n').encode() for movie in movies)
                    path.write_bytes(raw)
                    manifest_path = source / 'manifest.json'
                    manifest = json.loads(manifest_path.read_bytes())
                    manifest['files']['movie']['sha256'] = hashlib.sha256(raw).hexdigest()
                    manifest_path.write_text(json.dumps(manifest), encoding='utf-8')
                    reference = Reference(source, [])
                    self.assertEqual(reference.answer(dict(query_id='Q02', params={}))['rows'], [[2020, 4, 1], [2020, 12, 1]])
                    self.assertEqual(reference.answer(dict(query_id='Q03', params={}))['rows'], [[2020, 2, 1], [2020, 4, 1]])
