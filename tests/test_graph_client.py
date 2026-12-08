import unittest
from unittest.mock import patch

from graph.client import GraphError, Neo4jHTTP


class TimedOutOpener:
    def open(self, request, timeout):
        raise TimeoutError('timed out')


class ClientTests(unittest.TestCase):
    def test_transport_timeout_has_query_timeout_code(self):
        client = Neo4jHTTP(url='http://127.0.0.1:7475', password='local-test')
        with patch('graph.client.urllib.request.build_opener', return_value=TimedOutOpener()):
            with self.assertRaises(GraphError) as caught:
                client.run('RETURN 1')
        self.assertEqual(caught.exception.code, 'QUERY_TIMEOUT')
