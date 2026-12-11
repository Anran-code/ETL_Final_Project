"""A-compatible factory; each invocation owns one cancellable read transaction."""
import re
import time
from threading import Event, Lock, Timer
from urllib.parse import urlsplit

from contracts.queries import check_snapshot_id
from .adapter import execute, _validate
from .client import GraphError, Neo4jHTTP
from .queries import QUERIES


class TransactionClient(Neo4jHTTP):
    def __init__(self, **kwargs):
        super().__init__(**kwargs)
        self.cancelled = Event()
        self.lock = Lock()
        self.path = None
        self.completed = False

    def begin(self):
        body = self.request(f'/db/{self.database}/tx')
        path = urlsplit(body['commit']).path.removesuffix('/commit')
        if not re.fullmatch(r'/db/' + re.escape(self.database) + r'/tx/\d+', path):
            raise GraphError('Invalid transaction endpoint', 'INTERNAL_ERROR')
        with self.lock:
            self.path = path
        if self.cancelled.is_set():
            self.cancel()
            raise GraphError('Query cancelled', 'QUERY_TIMEOUT')

    def run(self, statement, params=None):
        with self.lock:
            path = self.path
            if self.cancelled.is_set() or path is None:
                raise GraphError('Query cancelled', 'QUERY_TIMEOUT')
        try:
            body = self.request(path, [{'statement':statement, 'parameters':params or {},
                                           'resultDataContents':['row']}])
        except GraphError:
            if self.cancelled.is_set():
                raise GraphError('Query cancelled', 'QUERY_TIMEOUT') from None
            raise
        if self.cancelled.is_set():
            raise GraphError('Query cancelled', 'QUERY_TIMEOUT')
        return self.rows(body)

    def cancel(self):
        with self.lock:
            if not self.completed:
                self.cancelled.set()
            path = self.path
            self.path = None
        if path:
            try:
                self.request(path, method='DELETE')
            except GraphError:
                # Query errors can already have rolled back this transaction.
                # Network failure leaves server idle-timeout cleanup as fallback.
                pass

    def complete(self, deadline):
        """Linearize completion against cancellation, including delayed timers."""
        with self.lock:
            if self.cancelled.is_set() or time.monotonic() >= deadline:
                return False
            self.completed = True
            return True


class GraphAdapter:
    def __init__(self, snapshot_id, timeout_ms):
        self.snapshot_id = check_snapshot_id(snapshot_id)
        if type(timeout_ms) is not int or timeout_ms <= 0:
            raise ValueError('timeout_ms must be a positive integer')
        self.timeout_ms = timeout_ms
        self.receipt = None
        self.lock = Lock()
        self.active = None
        self.closed = False

    def execute(self, query_id, params, snapshot_id, limit=100):
        result = dict(engine='graph', query_id=query_id, snapshot_id=snapshot_id,
            schema_version='v1.1', status='error', columns=list(QUERIES[query_id].columns) if isinstance(query_id, str) and query_id in QUERIES else [],
            rows=[], row_count=0, truncated=False, execution_ms=None, coverage={}, error=None)
        def fail(code):
            result.update(rows=[], row_count=0, truncated=False, execution_ms=None, coverage={})
            self.receipt = None
            result['status'] = 'timeout' if code == 'QUERY_TIMEOUT' else 'error'
            result['error'] = {'code':code, 'message':code}
            return result
        with self.lock:
            if self.active is not None:
                result['error'] = {'code':'ENGINE_BUSY', 'message':'ENGINE_BUSY'}
                return result
            self.receipt = None
            if self.closed:
                return fail('ENGINE_UNAVAILABLE')
            try:
                _validate(query_id, params, snapshot_id, limit)
            except ValueError:
                return fail('INVALID_PARAMS')
            if snapshot_id != self.snapshot_id:
                return fail('SNAPSHOT_NOT_FOUND')
            try:
                client = TransactionClient(timeout=max(1, self.timeout_ms / 1000))
            except GraphError as exc:
                return fail(exc.code)
            self.active = client
        deadline = time.monotonic() + self.timeout_ms / 1000
        timer = Timer(self.timeout_ms / 1000, client.cancel)
        timer.daemon = True
        timer.start()
        try:
            client.begin()
            rows = client.run('MATCH (s:Snapshot {snapshot_id:$snapshot_id}) '
                'RETURN s.status AS status, s.schema_version AS schema_version, '
                's.manifest_sha256 AS source_manifest_sha256', {'snapshot_id':snapshot_id})
            if not rows or rows[0]['status'] != 'ready':
                return fail('SNAPSHOT_NOT_FOUND')
            identity = rows[0]
            digest = identity.get('source_manifest_sha256')
            if identity.get('schema_version') != 'v1.1' or not isinstance(digest, str) or not re.fullmatch('[a-f0-9]{64}', digest):
                return fail('INVALID_ENGINE_RESPONSE')
            result = execute(query_id, params, snapshot_id, limit, client)
            if not client.complete(deadline):
                return fail('QUERY_TIMEOUT')
            if result['status'] == 'ok':
                self.receipt = {'snapshot_id':snapshot_id, 'schema_version':identity['schema_version'],
                                'source_manifest_sha256':identity['source_manifest_sha256']}
            return result
        except GraphError as exc:
            return fail(exc.code)
        finally:
            timer.cancel()
            client.cancel()
            with self.lock:
                self.active = None

    def cancel(self):
        with self.lock:
            client = self.active
        if client:
            client.cancel()

    def close(self):
        with self.lock:
            self.closed = True
        self.cancel()


def create_adapter(*, snapshot_id, timeout_ms):
    return GraphAdapter(snapshot_id, timeout_ms)
