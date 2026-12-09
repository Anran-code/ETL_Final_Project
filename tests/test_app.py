"""HTTP contract, bounded dispatch and comparison tests; fake engines never enter production config."""
import asyncio
import json
import tempfile
import unittest
from unittest.mock import patch
from copy import deepcopy
from pathlib import Path
from threading import Event

from fastapi.testclient import TestClient

from app.engines import Reply
from app.history import read_history
from app.server import create_app
from app.service import QueryService
from contracts.queries import CATALOG, QUERIES, validate_params

FIXTURE = Path(__file__).parent / 'fixtures/integration/query_cases.json'
CASES = {c['query_id']: c for c in json.loads(FIXTURE.read_text(encoding='utf-8'))}


class Engine:
    def __init__(self, name, *, digest='a' * 64, change=None):
        self.name, self.digest, self.change = name, digest, change
        self.calls = []

    def execute(self, query_id, params, snapshot_id, limit):
        self.calls.append((query_id, deepcopy(params), snapshot_id, limit))
        case = deepcopy(CASES[query_id])
        rows = case['rows'][:limit]
        result = dict(engine=self.name, query_id=query_id, snapshot_id=snapshot_id, schema_version='v1.1',
                      status='ok', columns=case['columns'], rows=rows, row_count=len(rows), truncated=len(case['rows']) > limit,
                      execution_ms=1.5, coverage=case['coverage'], error=None)
        if self.change:
            self.change(result)
        return Reply(result, dict(snapshot_id=snapshot_id, schema_version='v1.1', source_manifest_sha256=self.digest))

    def cancel(self):
        pass

    def close(self):
        pass


class AppTests(unittest.TestCase):
    def client(self, engines=None, **options):
        return TestClient(create_app(QueryService(engines or {'relational': Engine('relational')}, 'fixture-a-v1',
                                                  dataset_kind='artificial', **options)))

    def request(self, **overrides):
        return dict(query_id='Q09', params={}, snapshot_id='fixture-a-v1', limit=100, **overrides)

    def test_catalog_shared_defaults_and_static_routes(self):
        self.assertEqual(list(QUERIES), [f'Q{i:02}' for i in range(1, 21)])
        for case in CASES.values():
            self.assertEqual(QUERIES[case['query_id']]['columns'], case['columns'])
            validate_params(case['query_id'], case['params'], 'fixture-a-v1')
        self.assertEqual(validate_params('Q09', {}, 'x'), {'min_score': 3.0})
        self.assertIsNone(validate_params('Q16', {}, 'x')['min_score'])
        with self.client() as client:
            self.assertEqual(client.get('/api/catalog').json(), CATALOG)
            config = client.get('/api/config').json()
            self.assertEqual(config['dataset_kind'], 'artificial')
            self.assertEqual([x['configured'] for x in config['engines']], [True, False, False])
            for path in ('/', '/static/app.js', '/static/app.css', '/api/health'):
                self.assertEqual(client.get(path).status_code, 200)
            self.assertEqual(client.get('/api/unknown').status_code, 404)
            self.assertEqual(client.get('/static/../../relational/runtime.py').status_code, 404)

    def test_invalid_requests_rejected_before_dispatch(self):
        engine = Engine('relational')
        with self.client({'relational': engine}) as client:
            requests = [None, [], {}, dict(self.request(), query_id='QXX'),
                        dict(self.request(), params={'min_score': True}),
                        dict(self.request(), params={'sql': 'DROP TABLE review'}),
                        dict(self.request(), limit=True), dict(self.request(), limit=1001),
                        dict(self.request(), snapshot_id='../outside'),
                        dict(self.request(), engines=['relational', 'relational']),
                        dict(self.request(), engines=[{}]),
                        dict(self.request(), query_id='Q17', params={'snapshot_id': 'other'}),
                        dict(self.request(), query_id='Q04', params={'start': 'bad'})]
            for payload in requests:
                with self.subTest(payload=payload):
                    response = client.post('/api/query', json=payload)
                    self.assertEqual(response.status_code, 400, response.text)
                    self.assertEqual(response.json()['error']['code'], 'INVALID_PARAMS')
            self.assertEqual(client.post('/api/query', content='{broken').status_code, 400)
            self.assertEqual(client.post('/api/query', content=' ' * 65537).status_code, 413)
        self.assertEqual(engine.calls, [])

    def test_nullable_snapshot_and_numeric_score_follow_shared_contract(self):
        for value in (None, 'fixture-a-v1'):
            with self.subTest(snapshot_id=value), self.client() as client:
                request = dict(query_id='Q17', params={'snapshot_id': value}, snapshot_id='fixture-a-v1')
                response = client.post('/api/query', json=request)
                self.assertEqual(response.status_code, 200)
                self.assertEqual(response.json()['results'][0]['status'], 'ok')
        for value in ('4', '4.0000001', 'NaN', 'Infinity', 'invalid', True):
            with self.subTest(score=value):
                def change(result):
                    result['rows'][0][1] = value
                with self.client({'relational': Engine('relational'), 'spark': Engine('spark', change=change)}) as client:
                    body = client.post('/api/query', json=self.request()).json()
                actual = body['results'][1]
                if value in ('4', '4.0000001'):
                    self.assertEqual(actual['status'], 'ok')
                    self.assertIs(type(actual['rows'][0][1]), float)
                    self.assertEqual(body['comparison']['status'], 'match_partial')
                else:
                    self.assertEqual(actual['error']['code'], 'INVALID_ENGINE_RESPONSE')

    def test_api_docs_are_local_and_keep_strict_csp(self):
        with self.client() as client:
            response = client.get('/docs')
            self.assertEqual(response.status_code, 200)
            self.assertIn('/static/docs.js', response.text)
            self.assertNotIn('cdn.jsdelivr', response.text)
            self.assertIn("script-src 'self'", response.headers['content-security-policy'])
            self.assertEqual(client.get('/static/docs.js').status_code, 200)
            self.assertEqual(len(client.get('/openapi.json').json()['paths']), 7)

    def test_missing_engines_never_look_like_empty_success(self):
        with self.client() as client:
            response = client.post('/api/query', json=self.request()).json()
            self.assertEqual(response['comparison']['status'], 'insufficient')
            self.assertEqual(response['results'][0]['status'], 'ok')
            for result in response['results'][1:]:
                self.assertEqual(result['error']['code'], 'ENGINE_NOT_CONFIGURED')
                self.assertIsNone(result['execution_ms'])
                self.assertEqual(result['rows'], [])
            wrong = client.post('/api/query', json=dict(self.request(), snapshot_id='other')).json()
            self.assertTrue(all(r['error']['code'] == 'SNAPSHOT_NOT_FOUND' for r in wrong['results']))

    def test_dispatch_same_normalized_params_and_partial_comparison(self):
        a, b = Engine('relational'), Engine('spark')
        with self.client({'relational': a, 'spark': b}) as client:
            result = client.post('/api/query', json=self.request()).json()
            self.assertEqual(result['comparison']['status'], 'match_partial')
            self.assertEqual(a.calls, b.calls)
            self.assertEqual(a.calls[0][1], {'min_score': 3.0})
            result = client.post('/api/query', json=dict(self.request(), engines=['relational', 'spark'])).json()
            self.assertEqual(result['comparison']['status'], 'match')
            limited = client.post('/api/query', json=dict(self.request(), limit=1)).json()
            self.assertEqual(limited['comparison']['status'], 'prefix_match_partial')

    def test_different_snapshots_results_and_float_tolerance(self):
        for digest, change, wanted in [
            ('b' * 64, None, 'snapshot_mismatch'),
            ('a' * 64, lambda r: r['rows'][0].__setitem__(1, 4.0000005), 'match_partial'),
            ('a' * 64, lambda r: r['rows'][0].__setitem__(1, 4.000002), 'mismatch'),
            ('a' * 64, lambda r: r.update(snapshot_id='other'), 'snapshot_mismatch'),
        ]:
            with self.subTest(wanted=wanted), self.client({'relational': Engine('relational'), 'spark': Engine('spark', digest=digest, change=change)}) as client:
                result = client.post('/api/query', json=self.request()).json()
                self.assertEqual(result['comparison']['status'], wanted)

    def test_engine_errors_and_invalid_responses_are_sanitized(self):
        class Bad(Engine):
            def execute(self, *args):
                raise RuntimeError('password=not-for-browser')
        class Offline(Engine):
            def execute(self, *args):
                raise ConnectionError('password=not-for-browser')
        for engine, code in [
            (Bad('relational'), 'INTERNAL_ERROR'),
            (Offline('relational'), 'ENGINE_UNAVAILABLE'),
            (Engine('relational', change=lambda r: r.update(row_count=999)), 'INVALID_ENGINE_RESPONSE'),
            (Engine('relational', digest='bad'), 'INVALID_ENGINE_RESPONSE'),
            (Engine('relational', change=lambda r: r.update(status='error', error=dict(code='INTERNAL_ERROR', message='password=not-for-browser'))), 'INTERNAL_ERROR'),
        ]:
            with self.client({'relational': engine}) as client:
                response = client.post('/api/query', json=self.request())
                self.assertNotIn('not-for-browser', response.text)
                result = response.json()['results'][0]
                self.assertEqual(result['error']['code'], code)
                self.assertIsNone(result['execution_ms'])
                self.assertEqual(result['rows'], [])

    def test_timeout_remains_bounded_and_late_result_does_not_replace_failure(self):
        entered, release, cancelled = Event(), Event(), Event()
        class Slow(Engine):
            def execute(self, *args):
                entered.set()
                release.wait(5)
                return super().execute(*args)
            def cancel(self):
                cancelled.set()
        service = QueryService({'relational': Slow('relational')}, 'fixture-a-v1', timeout_s=0.03)
        async def run():
            result = await service.execute(self.request())
            self.assertTrue(entered.is_set())
            self.assertEqual(result['results'][0]['status'], 'timeout')
            again = await service.execute(self.request())
            self.assertEqual(again['results'][0]['error']['code'], 'ENGINE_BUSY')
            self.assertTrue(await asyncio.to_thread(cancelled.wait, 1))
            release.set()
            self.assertEqual(result['results'][0]['rows'], [])
        try:
            asyncio.run(run())
        finally:
            release.set()
            service.close()

    def test_historical_benchmarks_ignore_warmup_and_failed_timings(self):
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / 'history.json'
            report = dict(passed=False, snapshot_id='old', source_manifest_sha256='a'*64, repeats=5,
                          cases=[dict(query_id='Q09', params={'min_score': 3})],
                          cache_state='warm', started_at='2026-12-08T00:00:00Z', runs=[
                              dict(target='relational',query_id='Q09',phase='warmup',status='ok',execution_ms=999),
                              dict(target='relational',query_id='Q09',phase='measurement',status='ok',execution_ms=2),
                              dict(target='relational',query_id='Q09',phase='measurement',status='ok',execution_ms=4),
                              dict(target='relational',query_id='Q09',phase='measurement',status='error',execution_ms=None)])
            for run in report['runs']:
                run['case_index'] = 0
            path.write_text(json.dumps(report), encoding='utf-8')
            result = read_history(path)
            self.assertEqual(result['summary'][0]['median_ms'], 3)
            self.assertEqual(result['summary'][0]['samples'], 2)
            self.assertEqual(result['summary'][0]['params'], {'min_score': 3})
            self.assertFalse(result['passed'])
            self.assertEqual(read_history(None)['status'], 'not_configured')

    def test_historical_benchmarks_keep_parameter_cases_separate(self):
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / 'history.json'
            report = dict(passed=True, snapshot_id='fixture-a-v1', source_manifest_sha256='a'*64,
                          repeats=5, cache_state='warm', started_at='2026-12-08T00:00:00Z',
                          cases=[dict(query_id='Q09', params={'min_score': 3}),
                                 dict(query_id='Q09', params={'min_score': 4})], runs=[])
            for target, factor in [('relational', 1), ('spark', 2)]:
                for case_index, elapsed in enumerate((10, 1000)):
                    report['runs'].extend(dict(target=target, case_index=case_index, query_id='Q09',
                                              phase='measurement', status='ok', execution_ms=elapsed*factor)
                                          for _ in range(5))
            path.write_text(json.dumps(report), encoding='utf-8')
            expected = [dict(target=target, case_index=i, query_id='Q09', params=report['cases'][i]['params'],
                             samples=5, median_ms=elapsed*factor)
                        for target, factor in [('relational', 1), ('spark', 2)]
                        for i, elapsed in enumerate((10, 1000))]
            with patch.dict('os.environ', APP_BENCHMARK_REPORT=str(path)), self.client() as client:
                response = client.get('/api/benchmark')
                self.assertEqual(response.status_code, 200)
                self.assertEqual(response.json()['summary'], expected)
            for bad_index in (-1, 2, True, '0'):
                with self.subTest(case_index=bad_index):
                    report['runs'][0]['case_index'] = bad_index
                    path.write_text(json.dumps(report), encoding='utf-8')
                    self.assertEqual(read_history(path)['status'], 'unavailable')
