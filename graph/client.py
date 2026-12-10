"""Small standard-library client for Neo4j's transactional HTTP endpoint."""
from __future__ import annotations

import base64
import json
import os
import urllib.error
import urllib.request
from urllib.parse import urlsplit


class GraphError(RuntimeError):
    def __init__(self, message, code='ENGINE_UNAVAILABLE'):
        super().__init__(message)
        self.code = code


class Neo4jHTTP:
    def __init__(self, url=None, user=None, password=None, database='neo4j', timeout=60):
        self.url = (url or os.getenv('GRAPH_HTTP_URL', 'http://127.0.0.1:7475')).rstrip('/')
        self.user = user or os.getenv('GRAPH_USER', 'neo4j')
        self.password = password if password is not None else os.getenv('GRAPH_PASSWORD')
        self.database = database
        self.timeout = timeout
        self.last_plan = None
        if not self.password:
            raise GraphError('GRAPH_PASSWORD is required')

    def run(self, statement: str, params: dict | None = None) -> list[dict]:
        body = self.request(f'/db/{self.database}/tx/commit', [{'statement': statement,
                            'parameters': params or {}, 'resultDataContents': ['row']}])
        return self.rows(body)

    def request(self, path, statements=None, method='POST'):
        url = self.url + path
        payload = None if method == 'DELETE' else json.dumps({'statements': statements or []}).encode('utf-8')
        token = base64.b64encode(f'{self.user}:{self.password}'.encode()).decode()
        request = urllib.request.Request(url, payload,
                                         {'Content-Type': 'application/json',
                                          'Authorization': f'Basic {token}'}, method=method)
        try:
            if urlsplit(self.url).hostname in {'localhost', '127.0.0.1', '::1'}:
                opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
            else:
                opener = urllib.request.build_opener()
            with opener.open(request, timeout=self.timeout) as response:
                body = json.load(response)
        except (urllib.error.URLError, TimeoutError, OSError, ValueError) as exc:
            if isinstance(exc, TimeoutError) or (isinstance(exc, urllib.error.URLError)
                                                  and isinstance(exc.reason, TimeoutError)):
                raise GraphError('Neo4j query timed out', 'QUERY_TIMEOUT') from exc
            raise GraphError('Neo4j request failed; check service and credentials') from exc
        errors = body.get('errors', [])
        if errors:
            code = errors[0].get('code', '')
            message = errors[0].get('message', 'Neo4j query failed')
            if 'Timeout' in code or 'terminated' in message.lower():
                raise GraphError('Neo4j query timed out', 'QUERY_TIMEOUT')
            raise GraphError(f'Neo4j query failed: {message}', 'INTERNAL_ERROR')
        return body

    def rows(self, body):
        results = body.get('results', [])
        if not results:
            return []
        self.last_plan = results[0].get('plan')
        columns = results[0]['columns']
        return [dict(zip(columns, item['row'])) for item in results[0]['data']]
