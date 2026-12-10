import os
import unittest
from unittest.mock import patch
from fastapi.testclient import TestClient
from app.server import create_app
from app.service import QueryService


class GraphLinkTests(unittest.TestCase):
    def test_config_exposes_only_safe_snapshot_bound_browser_link(self):
        for url, expected in [('http://127.0.0.1:8765', 'http://127.0.0.1:8765/?snapshot_id=snap-full-v4'),
                              ('javascript:alert(1)', None), ('http://user:secret@localhost:8765', None), ('', None)]:
            with self.subTest(url=url), patch.dict(os.environ, {'APP_GRAPH_BROWSER_URL':url}):
                with TestClient(create_app(QueryService({}, 'snap-full-v4'))) as client:
                    self.assertEqual(client.get('/api/config').json()['graph_browser_url'], expected)
