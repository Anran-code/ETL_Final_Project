"""Validate requests against the machine-readable query catalog without engine imports."""
import json
import math
import re
from datetime import datetime, timezone
from pathlib import Path

INT_MAX = 2**31 - 1
CATALOG = json.loads(Path(__file__).with_suffix('.json').read_text(encoding='utf-8'))
QUERIES = {q['query_id']: q for q in CATALOG['queries']}


def check_snapshot_id(value):
    if not isinstance(value, str) or not re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9_.-]{0,79}', value):
        raise ValueError('Invalid snapshot_id')
    return value


def validate_params(query_id, params, snapshot_id):
    if not isinstance(query_id, str) or query_id not in QUERIES or not isinstance(params, dict):
        raise ValueError('Expected a registered query_id and a parameter object')
    specs = QUERIES[query_id]['parameters']
    if params.keys() - specs.keys():
        raise ValueError('Unexpected parameter for this query')
    values = {}
    for key, spec in specs.items():
        value = params.get(key, spec.get('default'))
        if key == 'snapshot_id':
            if value is not None and value != snapshot_id:
                raise ValueError('Conflicting snapshot_id')
            continue
        if value is None and spec['nullable']:
            values[key] = None
            continue
        kind = spec['type']
        if kind == 'integer':
            if type(value) is not int or not spec['minimum'] <= value <= spec['maximum']:
                raise ValueError(f'{key} must be a positive integer in range')
        elif kind == 'number':
            if type(value) not in (int, float) or not math.isfinite(value):
                raise ValueError(f'{key} must be finite')
            value = float(value)
        elif kind == 'datetime':
            if not isinstance(value, str):
                raise ValueError(f'{key} must be an ISO date or timestamp')
            instant = datetime.fromisoformat(value.replace('Z', '+00:00'))
            value = instant.replace(tzinfo=timezone.utc) if instant.tzinfo is None else instant
            value = value.astimezone(timezone.utc).isoformat()
        elif not isinstance(value, str) or (not value and not spec.get('allow_empty')):
            raise ValueError(f'{key} requires a string value')
        values[key] = value
    for lower, upper in (('start', 'end'), ('year_start', 'year_end')):
        if values.get(lower) is not None and values.get(upper) is not None and values[lower] > values[upper]:
            raise ValueError(f'{lower} exceeds {upper}')
    return values
