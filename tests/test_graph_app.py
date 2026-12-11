"""Real Neo4j through A's configured factory and HTTP service."""
import hashlib
import json
import os
import time
import unittest
import uuid
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from unittest.mock import patch
from threading import Event

from fastapi.testclient import TestClient
from app.server import create_app, configured_service
from graph.client import GraphError, Neo4jHTTP
from graph.importer import import_snapshot


@unittest.skipUnless(os.getenv('GRAPH_LIVE') == '1', 'requires running Neo4j')
class GraphAppTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.source = Path('data/graph-fixture')
        cls.snapshot = 'graph-fixture'
        import_snapshot(cls.source, Neo4jHTTP())

    def test_factory_all_twenty_http_queries_and_failure_states(self):
        from graph.query import create_adapter
        digest = hashlib.sha256((self.source / 'manifest.json').read_bytes()).hexdigest()
        config = {'APP_GRAPH_FACTORY': 'graph.query:create_adapter',
                  'APP_RELATIONAL_ENABLED': '0', 'APP_SPARK_WAREHOUSE': '',
                  'APP_SNAPSHOT_ID': self.snapshot, 'APP_DATASET_KIND': 'artificial'}
        with patch.dict(os.environ, config), TestClient(create_app(configured_service())) as client:
            cases = json.loads(Path('tests/fixtures/integration/query_cases.json').read_text(encoding='utf-8'))
            for case in cases:
                with self.subTest(query=case['query_id']):
                    response = client.post('/api/query', json={**{k:case[k] for k in ('query_id','params')},
                        'snapshot_id':self.snapshot,'limit':100,'engines':['graph']})
                    self.assertEqual(response.status_code, 200, response.text)
                    result = response.json()['results'][0]
                    self.assertEqual(result['status'], 'ok', result)
                    for key in ('columns', 'rows', 'coverage'):
                        self.assertEqual(result[key], case[key])
                    self.assertEqual(result['source_manifest_sha256'], digest)
            wrong = client.post('/api/query', json={'query_id':'Q09','snapshot_id':'missing','engines':['graph']})
            self.assertEqual(wrong.json()['results'][0]['error']['code'], 'SNAPSHOT_NOT_FOUND')
        adapter = create_adapter(snapshot_id=self.snapshot, timeout_ms=30000)
        self.assertEqual(adapter.execute('Q09',{},self.snapshot,100)['status'], 'ok')
        self.assertEqual(adapter.receipt['source_manifest_sha256'], digest)
        self.assertEqual(adapter.execute('Q09',{},'missing',100)['error']['code'], 'SNAPSHOT_NOT_FOUND')
        self.assertIsNone(adapter.receipt)
        adapter.close()
        self.assertEqual(adapter.execute('Q09',{},self.snapshot,100)['error']['code'], 'ENGINE_UNAVAILABLE')

    def test_transaction_cancel_stops_only_its_query(self):
        from graph.query import TransactionClient
        tx = TransactionClient(timeout=30)
        tx.begin()
        other = TransactionClient(timeout=30)
        other.begin()
        try:
            with ThreadPoolExecutor(max_workers=1) as pool:
                future = pool.submit(tx.run, 'UNWIND range(1,1000000000) AS x RETURN sum(sin(x)) AS total')
                deadline = time.monotonic() + 10
                while time.monotonic() < deadline:
                    active = Neo4jHTTP().run('SHOW TRANSACTIONS YIELD currentQuery RETURN currentQuery')
                    if any('sum(sin(x))' in r['currentQuery'] for r in active):
                        break
                    time.sleep(.05)
                else:
                    self.fail('long query did not start')
                tx.cancel()
                with self.assertRaises(GraphError) as error:
                    future.result(timeout=10)
                self.assertEqual(error.exception.code, 'QUERY_TIMEOUT')
            self.assertEqual(other.run('RETURN 1 AS ok'), [{'ok':1}])
        finally:
            tx.cancel()
            other.cancel()

    def test_deadline_returns_no_rows_and_adapter_can_be_reused(self):
        from graph.query import create_adapter
        from graph.queries import QUERIES, Query
        adapter = create_adapter(snapshot_id=self.snapshot, timeout_ms=500)
        try:
            with patch.dict(QUERIES, {'Q09': Query(QUERIES['Q09'].columns,
                    'UNWIND range(1,1000000000) AS x RETURN sum(sin(x)) AS average_score')}):
                result = adapter.execute('Q09', {}, self.snapshot, 100)
            self.assertEqual(result['status'], 'timeout', result)
            self.assertEqual(result['rows'], [])
            self.assertIsNone(result['execution_ms'])
            self.assertIsNone(adapter.receipt)
            adapter.timeout_ms = 30000
            self.assertEqual(adapter.execute('Q09', {}, self.snapshot, 100)['status'], 'ok')
        finally:
            adapter.close()

    def test_cancellation_during_final_conversion_cannot_publish_success(self):
        from graph.query import create_adapter, TransactionClient
        original = TransactionClient.rows
        def cancel_after_conversion(client, body):
            rows = original(client, body)
            if rows and 'version_count' in rows[0]:
                client.cancel()
            return rows
        adapter = create_adapter(snapshot_id=self.snapshot, timeout_ms=30000)
        try:
            with patch.object(TransactionClient, 'rows', cancel_after_conversion):
                result = adapter.execute('Q05', {'title':''}, self.snapshot, 100)
            self.assertEqual(result['status'], 'timeout')
            self.assertEqual(result['rows'], [])
            self.assertEqual(result['row_count'], 0)
            self.assertIsNone(result['execution_ms'])
            self.assertIsNone(adapter.receipt)
        finally:
            adapter.close()

    def test_malformed_stored_receipt_is_a_contract_error(self):
        from graph.query import create_adapter
        sid = 'invalid-receipt-' + uuid.uuid4().hex[:12]
        client = Neo4jHTTP()
        adapter = create_adapter(snapshot_id=sid, timeout_ms=30000)
        try:
            for digest in (123, ['invalid'], None):
                client.run('MERGE (s:Snapshot {snapshot_id:$s}) SET s.status="ready", '
                    's.schema_version="v1.1", s.manifest_sha256=$digest', {'s':sid,'digest':digest})
                with self.subTest(digest=digest):
                    result = adapter.execute('Q09',{},sid,100)
                    self.assertEqual(result['error']['code'], 'INVALID_ENGINE_RESPONSE')
                    self.assertIsNone(adapter.receipt)
        finally:
            adapter.close()
            client.run('MATCH (s:Snapshot {snapshot_id:$s}) DELETE s', {'s':sid})

    def test_busy_request_does_not_erase_inflight_receipt(self):
        from graph.query import create_adapter, TransactionClient
        adapter = create_adapter(snapshot_id=self.snapshot, timeout_ms=30000)
        finishing, release = Event(), Event()
        original = TransactionClient.cancel
        def hold_cleanup(client):
            original(client)
            if client.completed:
                finishing.set()
                release.wait(10)
        try:
            with patch.object(TransactionClient,'cancel',hold_cleanup), ThreadPoolExecutor(max_workers=1) as pool:
                first = pool.submit(adapter.execute,'Q05',{'title':''},self.snapshot,100)
                try:
                    self.assertTrue(finishing.wait(10))
                    second = adapter.execute('Q05',{'title':''},self.snapshot,100)
                    self.assertEqual(second['error']['code'],'ENGINE_BUSY')
                    self.assertIsNotNone(adapter.receipt)
                finally:
                    release.set()
                self.assertEqual(first.result(timeout=10)['status'],'ok')
        finally:
            adapter.close()


class GraphFactoryValidationTests(unittest.TestCase):
    def test_invalid_query_type_returns_invalid_params_without_connection(self):
        from graph.query import create_adapter
        from graph.adapter import execute
        adapter = create_adapter(snapshot_id='fixture',timeout_ms=1000)
        try:
            for qid in ([], {}, None):
                with self.subTest(query=qid):
                    self.assertEqual(adapter.execute(qid,{},'fixture')['error']['code'],'INVALID_PARAMS')
                    self.assertEqual(execute(qid,{},'fixture')['error']['code'],'INVALID_PARAMS')
        finally:
            adapter.close()
