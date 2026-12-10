"""Opt-in Neo4j integration checks: set GRAPH_PASSWORD and GRAPH_LIVE=1."""
import os
import json
import tempfile
import unittest
import uuid

from graph.adapter import execute
from graph.client import Neo4jHTTP
from graph.importer import graph_id, import_snapshot
from graph.browser import movie_detail, source_detail
from pathlib import Path
from etl.pipeline import build_snapshot


@unittest.skipUnless(os.getenv('GRAPH_LIVE') == '1', 'requires running Neo4j')
class LiveGraphTests(unittest.TestCase):
    def test_score_threshold_is_strict_and_independent_of_review_order(self):
        import math
        from graph.exporter import export_query

        snapshot = 'score-boundary-' + uuid.uuid4().hex[:12]
        scores = [4, 3, 2, 3, 1, 3, 5]  # Exactly 21 / 7 = 3.
        groups = {'equal': scores, 'above': scores + [4],
                  'below': scores + [2], 'empty': []}
        try:
            self.client.run('CREATE (:Snapshot {snapshot_id:$s, status:"ready"})', {'s': snapshot})
            for order in ('original', 'reverse', 'sorted'):
                for name, values in groups.items():
                    ordered = values if order == 'original' else (values[::-1] if order == 'reverse' else sorted(values))
                    movie_id = name + '-' + order
                    self.client.run('''CREATE (m:Movie {snapshot_id:$s, movie_id:$id,
                        canonical_title:$id})<-[:VERSION_OF]-(v:Version {snapshot_id:$s})
                        <-[:SOURCE_OF]-(src:SourceItem {snapshot_id:$s})
                        WITH src UNWIND $scores AS score
                        CREATE (:Review {snapshot_id:$s, score:score})-[:REVIEWS_SOURCE]->(src)''',
                        {'s': snapshot, 'id': movie_id, 'scores': [float(v) for v in ordered]})
            for query in ('Q09', 'Q16'):
                for threshold, prefixes in [(3, {'above'}),
                        (math.nextafter(3, -math.inf), {'equal', 'above'}),
                        (math.nextafter(3, math.inf), {'above'}),
                        (2.875, {'equal', 'above'}), (3.125, set())]:
                    with self.subTest(query=query, threshold=threshold):
                        result = execute(query, {'min_score': threshold}, snapshot, 100, self.client)
                        self.assertEqual(result['status'], 'ok', result['error'])
                        self.assertEqual({r[0] for r in result['rows']},
                            {p + '-' + o for p in prefixes for o in ('original', 'reverse', 'sorted')})
                with tempfile.TemporaryDirectory() as tmp:
                    path = Path(tmp) / 'scores.jsonl'
                    receipt = export_query(self.client, query, {'min_score': 3}, snapshot, path, page_size=1)
                    self.assertEqual(receipt['row_count'], 3)
            unfiltered = execute('Q16', {}, snapshot, 100, self.client)
            self.assertEqual(unfiltered['status'], 'ok', unfiltered['error'])
            self.assertEqual(len(unfiltered['rows']), 12)
            for row in unfiltered['rows']:
                self.assertEqual(row[2:], {'equal': [3.0, 7], 'above': [3.125, 8],
                    'below': [2.875, 8], 'empty': [None, 0]}[row[0].split('-')[0]])
        finally:
            self.client.run('MATCH (n {snapshot_id:$s}) DETACH DELETE n', {'s': snapshot})

    def test_public_shared_answers_and_review_boundaries(self):
        from benchmarks.reference import Reference
        from app.service import checked_reply
        from types import SimpleNamespace
        import hashlib
        cases=json.loads((Path(__file__).parent/'fixtures/integration/query_cases.json').read_text(encoding='utf-8'))
        cases += [{'query_id':q,'params':p} for q,p in [
            ('Q01',{}),('Q02',{}),('Q03',{}),('Q04',{}),('Q05',{'title':''}),
            ('Q01',{'year_start':2020,'year_end':2020}),
            ('Q16',{'year_start':2020,'year_end':2020}),
            ('Q06',{'director_id':'missing'}),('Q07',{'actor_id':'b'}),
            ('Q08',{'actor_id':'missing'}),('Q10',{'min_positive_count':1001})]]
        reference=Reference(Path(__file__).resolve().parents[1]/'data/graph-fixture', cases)
        for case in cases:
            with self.subTest(query=case['query_id'],params=case['params']):
                expected=reference.answer(case)
                actual=execute(case['query_id'],case['params'],self.snapshot,1000,self.client)
                digest=hashlib.sha256((Path(__file__).resolve().parents[1]/'data/graph-fixture/manifest.json').read_bytes()).hexdigest()
                checked_reply(SimpleNamespace(result=actual,receipt={'snapshot_id':self.snapshot,
                    'schema_version':'v1.1','source_manifest_sha256':digest}), 'graph',case['query_id'],self.snapshot,1000)
                self.assertEqual(actual['status'],'ok',actual['error'])
                for key in ('columns','rows','coverage'): self.assertEqual(actual[key],expected[key],key)
                self.assertFalse(actual['truncated'])

    def test_coverage_pagination_and_jsonl_export(self):
        from graph.browser import list_page, _list_html
        from graph.exporter import export_query
        result = execute('Q02', {'year': 2020}, self.snapshot, 100, self.client)
        self.assertEqual(result['coverage'], {'excluded_insufficient_date_precision': 0})
        first = list_page(self.client, self.snapshot, 'movies', 1, 1)
        second = list_page(self.client, self.snapshot, 'movies', 2, 1)
        self.assertNotEqual(first['rows'][0]['movie_id'], second['rows'][0]['movie_id'])
        self.assertIn('下一页', _list_html(first, 'movies'))
        self.assertFalse(second['has_next'])
        with tempfile.TemporaryDirectory() as tmp:
            dest = Path(tmp) / 'series.jsonl'
            receipt = export_query(self.client, 'Q19', {'series_id': 'series_demo'},
                                   self.snapshot, dest, page_size=1)
            self.assertEqual(receipt['row_count'], 2)
            self.assertEqual(receipt['status'], 'complete')
            self.assertEqual(len(dest.read_text(encoding='utf-8').splitlines()), 2)

    @classmethod
    def setUpClass(cls):
        cls.client = Neo4jHTTP()
        cls.snapshot = 'graph-fixture'
        directory = Path(__file__).resolve().parents[1] / 'data' / 'graph-fixture'
        import_snapshot(directory, cls.client)
        import_snapshot(directory, cls.client)

    def rows(self, query_id, params):
        result = execute(query_id, params, self.snapshot, 100, self.client)
        self.assertEqual(result['status'], 'ok', result['error'])
        return result['rows']

    def test_all_twenty_queries_execute_and_match_known_answers(self):
        cases = {
            'Q01': ({'year_start': 2020, 'year_end': 2021}, [[2020, 2]]),
            'Q02': ({'year': 2020}, [[2020, 1, 1], [2020, 4, 1]]),
            'Q03': ({'year': 2020}, [[2020, 1, 1], [2020, 2, 1]]),
            'Q04': ({'start': '2026-12-01T00:00:00Z', 'end': '2026-12-03T00:00:00Z', 'weekday': 2}, [[2, 1]]),
            'Q05': ({'title': '示例电影甲'}, [['m1', '示例电影甲', 2]]),
            'Q06': ({'director_id': 'd'}, [['d', 2]]),
            'Q07': ({'actor_id': 'a'}, [['a', 1]]),
            'Q08': ({'actor_id': 'a'}, [['a', 2]]),
            'Q09': ({'min_score': 3}, [['m1', 4.0, 2], ['m2', 4.0, 1]]),
            'Q10': ({}, [['m1', 1], ['m2', 1]]),
            'Q11': ({}, [['a', 'b', 2], ['a', 'c', 1], ['b', 'c', 1]]),
            'Q12': ({}, [['d', 'a', 2], ['d', 'b', 2], ['d', 'c', 1]]),
            'Q13': ({}, [['action', 2], ['adventure', 1]]),
            'Q14': ({'genre_id': 'action'}, [['a', 'b', 3], ['a', 'c', 2], ['b', 'c', 2]]),
            'Q15': ({'genre_id': 'action'}, [['a', 'b', 'c', 2]]),
            'Q16': ({'year_start': 2020, 'year_end': 2021, 'genre_id': 'adventure',
                     'director_id': 'd', 'actor_id': 'b', 'min_score': 3},
                    [['m1', '示例电影甲', 4.0, 2]]),
            'Q17': ({}, [[1, 1, 1, 1]]),
            'Q18': ({'series_id': 'series_demo'}, None),
            'Q19': ({'series_id': 'series_demo'}, [['m1', 2, 3, 2], ['m2', 1, 1, 1]]),
            'Q20': ({'movie_id': 'm1'}, None),
        }
        for query_id, (params, expected) in cases.items():
            with self.subTest(query_id=query_id):
                rows = self.rows(query_id, params)
                if expected is not None:
                    self.assertEqual(rows, expected)
                elif query_id == 'Q18':
                    self.assertEqual([row[0] for row in rows], ['m1', 'm2'])
                else:
                    self.assertEqual({row[2] for row in rows},
                                     {'snap:B000000001', 'snap:B000000002', 'snap:B000000003'})

    def test_movie_detail_has_source_and_raw_evidence(self):
        detail = movie_detail(self.client, self.snapshot, 'm1')
        self.assertEqual(len(detail['sources']), 3)
        self.assertTrue(any(record['record_locator'].startswith('line:')
                            for source in detail['sources'] for record in source['records']))
        self.assertTrue(any(event['operation'] == 'version_to_movie'
                            for source in detail['sources'] for event in source['events']))

    def test_non_movie_source_retains_reason_and_raw_record(self):
        detail = source_detail(self.client, self.snapshot, 'snap:B000000005')
        self.assertEqual(detail['classification'], 'non_movie')
        self.assertEqual(len(detail['records']), 1)
        self.assertEqual(detail['records'][0]['final_status'], 'non_movie')
        self.assertTrue(detail['decision_reason'])

    def test_dual_role_and_duplicate_credit_do_not_inflate_counts(self):
        fixture = Path(__file__).resolve().parent / 'fixtures' / 'integration'
        catalog = json.loads((fixture / 'catalog.json').read_text(encoding='utf-8'))
        for source in catalog['sources']:
            if source['classification'] == 'movie':
                source['credits'].append({'person_id': 'a', 'name': 'A', 'role': 'director',
                                          'is_lead': None})
                source['credits'].append(dict(source['credits'][1]))
        with tempfile.TemporaryDirectory() as tmp:
            snapshot_id = f'graph-boundary-{uuid.uuid4().hex[:12]}'
            edited = Path(tmp) / 'catalog.json'
            edited.write_text(json.dumps(catalog, ensure_ascii=False), encoding='utf-8')
            directory = Path(tmp) / 'snapshot'
            build_snapshot(fixture / 'snap.txt', edited, directory, snapshot_id)
            receipt = import_snapshot(directory, self.client)
            self.assertEqual(receipt['counts']['person'], 4)
            self.assertEqual(receipt['counts']['credit'], 9)
            director_actor = execute('Q12', {}, snapshot_id, 100, self.client)
            self.assertEqual(director_actor['status'], 'ok', director_actor['error'])
            self.assertNotIn(['a', 'a', 2], director_actor['rows'])
            pair = execute('Q11', {}, snapshot_id, 100, self.client)
            self.assertEqual(pair['rows'][0], ['a', 'b', 2])
            unknown = self.client.run('MATCH (p:Person {snapshot_id:$snapshot_id, person_id:"b"})'
                                      '-[c:ACTED_IN]->(m:Movie {movie_id:"m1"}) '
                                      'RETURN c.is_lead AS is_lead', {'snapshot_id': snapshot_id})
            self.assertIsNone(unknown[0]['is_lead'])
            self.client.run('MATCH (m:Movie {snapshot_id:$snapshot_id, movie_id:"m2"})'
                            '<-[:VERSION_OF]-(:Version)<-[:SOURCE_OF]-(:SourceItem)'
                            '<-[:REVIEWS_SOURCE]-(r:Review) SET r.score = 2',
                            {'snapshot_id': snapshot_id})
            self.client.run('CREATE (:Movie {gid:$gid, snapshot_id:$snapshot_id, '
                            'movie_id:"m3", canonical_title:"Unreviewed"})',
                            {'gid': graph_id(snapshot_id, 'm3'), 'snapshot_id': snapshot_id})
            for params in ({}, {'min_score': None}):
                with self.subTest(params=params):
                    result = execute('Q16', params, snapshot_id, 100, self.client)
                    self.assertEqual(result['status'], 'ok', result['error'])
                    self.assertEqual({row[0] for row in result['rows']}, {'m1', 'm2', 'm3'})
                    by_movie = {row[0]: row for row in result['rows']}
                    self.assertEqual(by_movie['m2'][2:], [2.0, 1])
                    self.assertEqual(by_movie['m3'][2:], [None, 0])
