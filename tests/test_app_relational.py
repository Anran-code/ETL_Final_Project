"""Exercise the complete HTTP -> common validation -> real relational adapter path."""
import json
import os
import tempfile
import subprocess
import sys
import unittest
import uuid
from pathlib import Path
from unittest.mock import patch

from etl.pipeline import build_snapshot


@unittest.skipUnless(os.getenv('RELATIONAL_TEST_DSN'), 'requires RELATIONAL_TEST_DSN and a real database')
class AppRelationalTests(unittest.TestCase):
    def test_all_twenty_http_queries_against_independent_answers(self):
        import psycopg2
        from psycopg2 import sql
        from fastapi.testclient import TestClient
        from app.engines import RelationalEngine
        from app.server import create_app
        from app.service import QueryService
        from relational.load import load_snapshot
        from relational.runtime import schema_name

        fixture = Path(__file__).parent / 'fixtures/integration'
        sid = 'test-web-' + uuid.uuid4().hex
        connection = psycopg2.connect(os.environ['RELATIONAL_TEST_DSN'])
        try:
            with tempfile.TemporaryDirectory() as temp:
                source = Path(temp) / 'source'
                build_snapshot(fixture / 'snap.txt', fixture / 'catalog.json', source, sid)
                receipt = load_snapshot(connection, source)
                cases = json.loads((fixture / 'query_cases.json').read_text(encoding='utf-8'))
                with patch.dict(os.environ, {'RELATIONAL_DSN': os.environ['RELATIONAL_TEST_DSN']}):
                    service = QueryService({'relational': RelationalEngine(sid, 30000)}, sid, dataset_kind='artificial')
                    with TestClient(create_app(service)) as client:
                        for case in cases:
                            with self.subTest(query=case['query_id']):
                                response = client.post('/api/query', json=dict(query_id=case['query_id'], params=case['params'], snapshot_id=sid))
                                self.assertEqual(response.status_code, 200)
                                body = response.json()
                                actual = body['results'][0]
                                self.assertEqual(actual['status'], 'ok', actual)
                                for key in ('columns', 'rows', 'coverage'):
                                    self.assertEqual(actual[key], case[key])
                                self.assertEqual(actual['source_manifest_sha256'], receipt['source_manifest_sha256'])
                                self.assertEqual(body['comparison']['status'], 'insufficient')
                with self.subTest(path='shared baseline benchmark and estimated plan capture'):
                    destination = Path(temp) / 'benchmark.json'
                    env = dict(os.environ, RELATIONAL_DSN=os.environ['RELATIONAL_TEST_DSN'])
                    process = subprocess.run([sys.executable, '-m', 'relational.benchmark', '--snapshot-id', sid,
                                              '--cases', str(fixture / 'query_cases.json'), '--query-id', 'Q09',
                                              '--explain', '--output', str(destination)], env=env,
                                             capture_output=True, text=True, timeout=30)
                    self.assertEqual(process.returncode, 0, 'Relational benchmark CLI failed')
                    report = json.loads(destination.read_text(encoding='utf-8'))
                    self.assertTrue(report['passed'])
                    self.assertEqual(len(report['runs']), 6)
                    self.assertEqual(len(report['estimated_plans']), 1)
                    self.assertEqual(len(report['storage']), 14)
        finally:
            with connection, connection.cursor() as cursor:
                cursor.execute(sql.SQL('DROP SCHEMA IF EXISTS {} CASCADE').format(sql.Identifier(schema_name(sid))))
            connection.close()
