import unittest

from graph.benchmark import benchmark


class FakeClient:
    def run(self, statement, params=None):
        if 'RETURN s.status AS status' in statement:
            return [{'status': 'ready'}]
        if statement.startswith('EXPLAIN'):
            return []
        return [{'genre_id': 'action', 'movie_count': 2}]


class BenchmarkTests(unittest.TestCase):
    def test_repeated_runs_require_identical_results(self):
        result = benchmark(FakeClient(), 'fixture', 'Q13', {}, repetitions=3)
        self.assertEqual(len(result['execution_ms']), 3)
        self.assertEqual(result['rows'], [['action', 2]])
