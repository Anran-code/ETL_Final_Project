"""Prevent incomplete workloads or unverified identities from passing A's gate."""
import hashlib
import json
import tempfile
import unittest
from copy import deepcopy
from pathlib import Path

from scripts.check_three_engines import read_answers, check_response


class ThreeEngineAcceptanceTests(unittest.TestCase):
    def test_incomplete_workloads_and_mismatched_receipts_are_rejected(self):
        cases = json.loads((Path(__file__).parent / 'fixtures/integration/query_cases.json').read_bytes())
        with tempfile.TemporaryDirectory() as temp:
            path, receipt = Path(temp) / 'cases.json', Path(temp) / 'receipt.json'
            def save(values, **changes):
                path.write_text(json.dumps(values), encoding='utf-8')
                receipt.write_text(json.dumps(dict(snapshot_id='fixture',
                    answer_sha256=hashlib.sha256(path.read_bytes()).hexdigest(),
                    source_manifest_sha256='a' * 64, **changes)), encoding='utf-8')
            for values in ([], cases[:-1], cases + [dict(cases[0], query_id='Q99')]):
                save(values)
                with self.assertRaises(ValueError):
                    read_answers(path, receipt, 'fixture')
            save(cases)
            self.assertEqual(len(read_answers(path, receipt, 'fixture')[0]), 20)
            with self.assertRaises(ValueError):
                read_answers(path, receipt, 'different-snapshot')
            path.write_text(json.dumps(cases) + ' ', encoding='utf-8')
            with self.assertRaises(ValueError):
                read_answers(path, receipt, 'fixture')

    def test_three_engine_gate_checks_answers_order_and_provenance(self):
        case = dict(query_id='Q05', params={}, columns=['movie_id', 'title', 'version_count'],
                    rows=[['m1', 'A', 1], ['m2', 'B', 1]], coverage={})
        def body(limit=100):
            return dict(comparison={'status': 'match' if limit == 100 else 'prefix_match'}, results=[
                dict(engine=engine, query_id='Q05', snapshot_id='fixture', schema_version='v1.1',
                     columns=case['columns'], rows=case['rows'][:limit], coverage={},
                     status='ok', error=None, row_count=min(2, limit), truncated=limit == 1,
                     execution_ms=1, source_manifest_sha256='a' * 64)
                for engine in ('relational', 'spark', 'graph')])
        for limit in (100, 1):
            result = check_response(body(limit), case, 'fixture', 'a' * 64, limit)
            self.assertTrue(result['passed'])
            self.assertTrue(all('sample_rows' not in entry for entry in result['engines']))
        for mutation in ('hash', 'order', 'answer', 'comparison'):
            response = deepcopy(body())
            if mutation == 'hash':
                response['results'][2]['source_manifest_sha256'] = 'b' * 64
            elif mutation == 'order':
                response['results'][2]['rows'].reverse()
            elif mutation == 'answer':
                response['results'][2]['rows'][0][2] = 9
            else:
                response['comparison']['status'] = 'match_partial'
            self.assertFalse(check_response(response, case, 'fixture', 'a' * 64, 100)['passed'], mutation)
        response = body()
        response['results'].pop()
        with self.assertRaises(ValueError):
            check_response(response, case, 'fixture', 'a' * 64, 100)
