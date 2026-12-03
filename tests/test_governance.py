import gzip
import json
import tempfile
import unittest
from pathlib import Path
from etl.audit import audit
from etl.catalog import normalized, title_key
from etl.pipeline import build_snapshot

FIXTURES = Path(__file__).parent / 'fixtures'


class GovernanceTests(unittest.TestCase):
    def test_sourced_enrichment_does_not_invent_other_leads(self):
        from etl.enrich import enrich
        with tempfile.TemporaryDirectory() as temp:
            source, output = Path(temp) / 'in.json', Path(temp) / 'out.json'
            source.write_text(json.dumps({'sources': [{'movie_id': 'tt0241527', 'release_year': 2001,
                'evidence': 'fixture', 'credits': [{'name': 'Daniel Radcliffe', 'role': 'actor', 'is_lead': None},
                {'name': 'Other cast member', 'role': 'actor', 'is_lead': None}]}]}))
            enrich(source, output)
            row = json.loads(output.read_text())['sources'][0]
            self.assertEqual(row['release_date'], '2001-11-16')
            self.assertTrue(row['credits'][0]['is_lead'])
            self.assertIsNone(row['credits'][1]['is_lead'])

    def test_real_multiline_profile_and_legacy_bytes(self):
        from etl.pipeline import read_records, checked_review
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / 'raw.txt'
            path.write_bytes(b'product/productId: B000000001\nreview/profileName: legacy caf\xe9\n\nsecond profile line\nreview/helpfulness: 0/0\nreview/score: 4.0\nreview/time: 1609459200\nreview/text: body\n\n')
            records = list(read_records(path))
            self.assertEqual(len(records), 1)
            self.assertEqual(records[0][1]['_encoding'], 'latin-1-fallback')
            self.assertIn('second profile line', records[0][1]['review/profileName'])
            self.assertIsNone(checked_review(records[0][1])[1])

    def test_title_rules_preserve_subtitles(self):
        self.assertEqual(title_key('Film: Part 2 (2001) [DVD]'), ('film part 2', 2001))
        self.assertEqual(title_key('Film (Director Cut)'), ('film director cut', None))
        self.assertEqual(normalized('A &amp; B'), 'a and b')

    def test_gzip_repeatability_and_integrity(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            source = root / 'sample.txt.gz'
            with gzip.open(source, 'wb') as stream:
                stream.write((FIXTURES / 'snap_sample.txt').read_bytes())
            a, b = root / 'a', root / 'b'
            for output in (a, b):
                build_snapshot(source, FIXTURES / 'reviewed_catalog.json', output, 'same-input')
            for entity in ('movie', 'version', 'review', 'source_record'):
                self.assertEqual((a / f'{entity}.jsonl').read_bytes(), (b / f'{entity}.jsonl').read_bytes())
            report = audit(a, root / 'report.json')
            self.assertTrue(report['passed'])
            self.assertEqual(report['raw_record_classification']['non_movie'], 1)
            self.assertEqual(report['coverage']['movie_total'], 1)
            with (a / 'review.jsonl').open('a') as stream:
                stream.write('{}\n')
            with self.assertRaises((ValueError, KeyError)):
                audit(a, root / 'bad-report.json')

    def test_absent_catalog_product_is_unknown(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            catalog = root / 'catalog.json'
            catalog.write_text('{"sources": []}', encoding='utf-8')
            manifest = build_snapshot(FIXTURES / 'snap_sample.txt', catalog, root / 'out', 'unknown')
            self.assertEqual(manifest['counts'].get('review', 0), 0)
            self.assertEqual(manifest['final_status_counts']['unknown'], 4)
            self.assertTrue(audit(root / 'out', root / 'report.json')['passed'])

    def test_output_matches_handoff_field_contract(self):
        contract = json.loads((FIXTURES.parent.parent / 'contracts' / 'entities.json').read_text())
        names = {str: 'string', int: 'integer', float: 'number', bool: 'boolean', type(None): 'null'}
        with tempfile.TemporaryDirectory() as temp:
            out = Path(temp) / 'snapshot'
            build_snapshot(FIXTURES / 'snap_sample.txt', FIXTURES / 'reviewed_catalog.json', out, 'contract')
            for entity, definition in contract['entities'].items():
                for line in (out / f'{entity}.jsonl').read_text(encoding='utf-8').splitlines():
                    row = json.loads(line)
                    self.assertEqual(set(row), set(definition['fields']), entity)
                    for key, value in row.items():
                        self.assertIn(names[type(value)], definition['fields'][key].split('|'), f'{entity}.{key}')


if __name__ == '__main__':
    unittest.main()
