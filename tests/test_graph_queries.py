import unittest

from graph.adapter import execute
from graph.queries import QUERIES


class FakeClient:
    def __init__(self, result=None, ready=True):
        self.result = result or []
        self.ready = ready
        self.calls = []

    def run(self, statement, params=None):
        self.calls.append((statement, params))
        if 'RETURN s.status AS status' in statement:
            return [{'status': 'ready'}] if self.ready else []
        return self.result


class QueryAdapterTests(unittest.TestCase):
    def test_all_twenty_queries_have_fixed_columns(self):
        self.assertEqual(set(QUERIES), {f'Q{i:02}' for i in range(1, 21)})
        for query_id, definition in QUERIES.items():
            self.assertTrue(definition.columns, query_id)
            self.assertIn('$snapshot_id', definition.cypher, query_id)

    def test_invalid_params_do_not_reach_neo4j(self):
        client = FakeClient()
        result = execute('Q11', {'min_movies': -1}, 'fixture', 20, client)
        self.assertEqual(result['status'], 'error')
        self.assertEqual(result['error']['code'], 'INVALID_PARAMS')
        self.assertEqual(client.calls, [])

    def test_result_columns_order_and_truncation(self):
        client = FakeClient([{'movie_id': 'm1', 'average_score': 4.0, 'review_count': 2},
                             {'movie_id': 'm2', 'average_score': 4.0, 'review_count': 1}])
        result = execute('Q09', {'min_score': 3}, 'fixture', 1, client)
        self.assertEqual(result['columns'], ['movie_id', 'average_score', 'review_count'])
        self.assertEqual(result['rows'], [['m1', 4.0, 2]])
        self.assertTrue(result['truncated'])
        self.assertEqual(client.calls[-1][1]['row_limit'], 2)

    def test_unready_snapshot_is_not_queryable(self):
        result = execute('Q13', {}, 'missing', 10, FakeClient(ready=False))
        self.assertEqual(result['error']['code'], 'SNAPSHOT_NOT_FOUND')

    def test_q16_omitted_or_null_score_has_no_threshold(self):
        for params in ({}, {'min_score': None}):
            with self.subTest(params=params):
                client = FakeClient()
                result = execute('Q16', params, 'fixture', 20, client)
                self.assertEqual(result['status'], 'ok', result['error'])
                self.assertIsNone(client.calls[-1][1]['min_score'])

    def test_q09_keeps_default_score_threshold(self):
        client = FakeClient()
        result = execute('Q09', {}, 'fixture', 20, client)
        self.assertEqual(result['status'], 'ok', result['error'])
        self.assertEqual(client.calls[-1][1]['min_score'], 3)
