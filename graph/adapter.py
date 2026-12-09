"""Unified graph query adapter for the project's Q01–Q20 contract."""
from __future__ import annotations

import time
from datetime import datetime

from .client import GraphError, Neo4jHTTP
from .queries import QUERIES
from .coverage import COVERAGE

DEFAULTS = {'min_positive_count': 1, 'min_movies': 1, 'top_k': 20}
ID_FIELDS = {'title', 'director_id', 'actor_id', 'genre_id', 'series_id', 'movie_id'}
YEARS = {'year', 'year_start', 'year_end'}


def _validate(query_id, params, snapshot_id, limit):
    if query_id not in QUERIES or not isinstance(params, dict) or not isinstance(snapshot_id, str) or not snapshot_id:
        raise ValueError('invalid query ID, params or snapshot ID')
    if type(limit) is not int or not 1 <= limit <= 1000:
        raise ValueError('limit must be 1..1000')
    definition = QUERIES[query_id]
    if set(params) - set(definition.required) - set(definition.optional):
        raise ValueError('unknown parameter')
    if set(definition.required) - set(params):
        raise ValueError('missing required parameter')
    values = {key: params.get(key, DEFAULTS.get(key)) for key in definition.required + definition.optional}
    if query_id == 'Q09' and 'min_score' not in params:
        values['min_score'] = 3
    for key, value in values.items():
        if value is None and key in definition.optional and key not in DEFAULTS:
            continue
        if key in ID_FIELDS:
            if not isinstance(value, str) or not value.strip() or len(value) > 256:
                raise ValueError(f'{key} must be a nonempty string')
        elif key in YEARS:
            if type(value) is not int or not 1800 <= value <= 2100:
                raise ValueError(f'{key} must be a year')
        elif key in ('start', 'end'):
            try:
                parsed = datetime.fromisoformat(value.replace('Z', '+00:00'))
                if parsed.tzinfo is None:
                    raise ValueError
            except (AttributeError, ValueError) as exc:
                raise ValueError(f'{key} must be a timezone-aware ISO datetime') from exc
        elif key == 'weekday':
            if type(value) is not int or not 1 <= value <= 7:
                raise ValueError('weekday must be 1..7')
        elif key in ('top_k', 'min_movies', 'min_positive_count'):
            if type(value) is not int or not 1 <= value <= 1000:
                raise ValueError(f'{key} must be 1..1000')
        elif key == 'min_score':
            if type(value) not in (int, float) or not 0 <= value <= 5:
                raise ValueError('min_score must be 0..5')
    if values.get('year_start') is not None and values.get('year_end') is not None:
        if values['year_start'] > values['year_end']:
            raise ValueError('year_start exceeds year_end')
    if query_id == 'Q04' and datetime.fromisoformat(values['start'].replace('Z', '+00:00')) >= datetime.fromisoformat(values['end'].replace('Z', '+00:00')):
        raise ValueError('start must precede end')
    return definition, values


def execute(query_id, params, snapshot_id, limit=100, client=None):
    columns = list(QUERIES[query_id].columns) if query_id in QUERIES else []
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
        query_params = {**values, 'snapshot_id': snapshot_id, 'row_limit': effective_limit + 1}
        start = time.perf_counter()
        rows = client.run(definition.cypher + '\nLIMIT $row_limit', query_params)
        elapsed = (time.perf_counter() - start) * 1000
        coverage = {}
        if query_id in COVERAGE:
            measured = client.run(COVERAGE[query_id], query_params)
            coverage = measured[0] if measured else {}
        result.update(status='ok', rows=[[row.get(column) for column in columns]
                                         for row in rows[:effective_limit]],
                      row_count=min(len(rows), effective_limit),
                      truncated=len(rows) > effective_limit,
                      execution_ms=round(elapsed, 3), coverage=coverage, error=None)
    except GraphError as exc:
        result['status'] = 'timeout' if exc.code == 'QUERY_TIMEOUT' else 'error'
        result['error'] = {'code': exc.code, 'message': str(exc)}
    return result
