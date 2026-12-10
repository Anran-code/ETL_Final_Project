"""Unified graph query adapter for the project's Q01–Q20 contract."""
from __future__ import annotations

import time

from .client import GraphError, Neo4jHTTP
from .queries import QUERIES
from .coverage import COVERAGE

from contracts.queries import validate_params, check_snapshot_id, INT_MAX


def _validate(query_id, params, snapshot_id, limit):
    check_snapshot_id(snapshot_id)
    if type(limit) is not int or not 1 <= limit < INT_MAX:
        raise ValueError('limit out of range')
    values = validate_params(query_id, params, snapshot_id)
    return QUERIES[query_id], values


def execute(query_id, params, snapshot_id, limit=100, client=None):
    columns = list(QUERIES[query_id].columns) if isinstance(query_id, str) and query_id in QUERIES else []
    result = {'engine': 'graph', 'query_id': query_id, 'snapshot_id': snapshot_id,
              'schema_version': 'v1.1', 'status': 'error', 'columns': columns,
              'rows': [], 'row_count': 0, 'truncated': False, 'execution_ms': None,
              'coverage': {}, 'error': None}
    try:
        definition, values = _validate(query_id, params, snapshot_id, limit)
    except ValueError as exc:
        result['error'] = {'code': 'INVALID_PARAMS', 'message': str(exc)}
        return result
    try:
        client = client or Neo4jHTTP()
        status = client.run('MATCH (s:Snapshot {snapshot_id:$snapshot_id}) RETURN s.status AS status',
                            {'snapshot_id': snapshot_id})
        if not status or status[0]['status'] != 'ready':
            result['error'] = {'code': 'SNAPSHOT_NOT_FOUND', 'message': 'snapshot not ready'}
            return result
        effective_limit = min(limit, values.get('top_k', limit))
        query_params = {**values, 'snapshot_id': snapshot_id, 'row_limit': min(limit + 1, values.get('top_k', limit + 1))}
        start = time.perf_counter()
        rows = client.run(definition.cypher + '\nLIMIT $row_limit', query_params)
        coverage = {}
        if query_id in COVERAGE:
            measured = client.run(COVERAGE[query_id], query_params)
            coverage = measured[0] if measured else {}
        elapsed = (time.perf_counter() - start) * 1000
        result.update(status='ok', rows=[[row.get(column) for column in columns]
                                         for row in rows[:effective_limit]],
                      row_count=min(len(rows), effective_limit),
                      truncated=len(rows) > effective_limit,
                      execution_ms=round(elapsed, 3), coverage=coverage, error=None)
    except GraphError as exc:
        result['status'] = 'timeout' if exc.code == 'QUERY_TIMEOUT' else 'error'
        result['error'] = {'code': exc.code, 'message': str(exc)}
    return result
