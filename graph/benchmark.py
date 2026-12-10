"""Repeat a fixed graph query with result-equivalence and plan capture."""
from __future__ import annotations

from .adapter import execute, _validate
from .queries import QUERIES


def benchmark(client, snapshot_id, query_id, params, repetitions=5, limit=100):
    if type(repetitions) is not int or not 2 <= repetitions <= 30:
        raise ValueError('repetitions must be 2..30')
    if query_id not in QUERIES:
        raise ValueError('unknown query ID')
    results = [execute(query_id, params, snapshot_id, limit, client) for _ in range(repetitions)]
    for result in results:
        if result['status'] != 'ok':
            raise ValueError(f'benchmark query failed: {result["error"]}')
        if result['rows'] != results[0]['rows'] or result['truncated'] != results[0]['truncated']:
            raise ValueError('benchmark results differ between runs')
    definition, values = _validate(query_id, params, snapshot_id, limit)
    client.run('EXPLAIN ' + definition.cypher + '\nLIMIT $row_limit',
               {**values, 'snapshot_id': snapshot_id,
                'row_limit': min(limit + 1, values.get('top_k', limit + 1))})
    return {'query_id': query_id, 'snapshot_id': snapshot_id, 'parameters': params,
            'rows': results[0]['rows'], 'execution_ms': [r['execution_ms'] for r in results],
            'explain': getattr(client, 'last_plan', None),
            'note': 'Client-observed query execution; fixture timings are not full-data gains.'}
