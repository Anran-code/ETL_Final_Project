import unittest

from graph.browser import movie_detail, source_detail


class FakeClient:
    def run(self, statement, params):
        if 'RETURN s.status AS status' in statement:
            return [{'status': 'ready'}]
        if 'RETURN m.movie_id AS movie_id' in statement and 'm.canonical_title' in statement:
            return [{'movie_id': 'm1', 'title': 'Test', 'evidence_ref': 'catalog:line:4'}]
        return [{'version_id': 'v1', 'source_item_id': 's1', 'source_url': 'https://example.test/1',
                 'fetched_at': None, 'classification': 'movie', 'decision_reason': 'verified',
                 'event_id': 'e1', 'operation': 'source_to_version', 'rule_version': 'v1',
                 'reason': 'same title', 'source_record_id': 'r1', 'input_file_id': 'file-sha',
                 'record_locator': 'line:7', 'final_status': 'retained'}]


class DetailTests(unittest.TestCase):
    def test_movie_detail_keeps_original_locator_and_unfetched_state(self):
        result = movie_detail(FakeClient(), 'fixture', 'm1')
        self.assertEqual(result['movie_id'], 'm1')
        self.assertEqual(result['sources'][0]['records'][0]['record_locator'], 'line:7')
        self.assertFalse(result['sources'][0]['fetched'])
        self.assertEqual(result['sources'][0]['events'][0]['event_id'], 'e1')

    def test_filtered_source_keeps_classification_reason_and_raw_locator(self):
        class SourceClient:
            def run(self, statement, params):
                if 'RETURN s.status AS status' in statement:
                    return [{'status': 'ready'}]
                return [{'source_item_id': 's5', 'classification': 'non_movie',
                         'decision_reason': 'TV category', 'source_url': None,
                         'event_id': 'e5', 'operation': 'classification',
                         'rule_version': 'v1', 'reason': 'TV category',
                         'source_record_id': 'r5', 'input_file_id': 'sha',
                         'record_locator': 'line:42', 'final_status': 'non_movie'}]
        result = source_detail(SourceClient(), 'fixture', 's5')
        self.assertEqual(result['classification'], 'non_movie')
        self.assertEqual(result['decision_reason'], 'TV category')
        self.assertEqual(result['records'][0]['record_locator'], 'line:42')
