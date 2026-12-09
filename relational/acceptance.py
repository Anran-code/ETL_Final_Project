"""Verify complete real-data answers and their HTTP prefixes, with bounded reviewable evidence."""
import argparse
import hashlib
import json
from datetime import datetime, timezone
from pathlib import Path
from time import perf_counter

from psycopg2 import sql

from benchmarks.results import assess, canonical
from contracts.queries import QUERIES
from relational.load import ORDER, read_receipt
from relational.optimize import current_layout
from relational.query import RelationalAdapter
from relational.runtime import connect, schema_name


def ordered_equal(actual, expected):
    if len(actual['rows']) != len(expected):
        return False
    # assess checks all cells with average-score tolerance. Check identity ordering too.
    indexes = [i for i, c in enumerate(actual['columns']) if c != 'average_score']
    return all([a[i] for i in indexes] == [b[i] for i in indexes] for a, b in zip(actual['rows'], expected))


def validate_complete_cases(cases):
    if not isinstance(cases, list) or not cases or any(not isinstance(c, dict) for c in cases):
        raise ValueError('Complete acceptance requires Q01-Q20')
    if {c.get('query_id') for c in cases} != set(QUERIES):
        raise ValueError('Complete acceptance requires every query Q01-Q20, with no unknown IDs')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--snapshot-id', required=True)
    parser.add_argument('--cases', type=Path, required=True)
    parser.add_argument('--reference-receipt', type=Path, required=True)
    parser.add_argument('--timeout-s', type=int, default=120)
    parser.add_argument('--http', action='store_true')
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    raw = args.cases.read_bytes()
    cases, reference = json.loads(raw), json.loads(args.reference_receipt.read_text(encoding='utf-8'))
    if reference['answer_sha256'] != hashlib.sha256(raw).hexdigest() or reference['snapshot_id'] != args.snapshot_id:
        raise ValueError('Reference answers differ from their receipt')
    validate_complete_cases(cases)
    started = perf_counter()
    connection = connect()
    try:
        with connection, connection.cursor() as cursor:
            cursor.execute('SET TRANSACTION READ ONLY')
            receipt = read_receipt(cursor, args.snapshot_id)
            layout = current_layout(cursor, args.snapshot_id)
            table_counts = {}
            for name in ORDER:
                cursor.execute(sql.SQL('SELECT count(*) FROM {}.{}').format(
                    sql.Identifier(schema_name(args.snapshot_id)), sql.Identifier(name)))
                table_counts[name] = cursor.fetchone()[0]
        if receipt['source_manifest_sha256'] != reference['source_manifest_sha256']:
            raise ValueError('Reference answers and database use different source manifests')
        adapter = RelationalAdapter(connection, args.snapshot_id, timeout_ms=args.timeout_s * 1000)
        results = []
        for case in cases:
            limit = max(100, len(case['rows']) + 1)
            actual = adapter.execute(case['query_id'], case['params'], args.snapshot_id, limit)
            check = assess(actual, case, args.snapshot_id, 'relational', receipt['schema_version'], limit)
            passed = check['status'] == 'ok' and ordered_equal(actual, case['rows'])
            results.append(dict(query_id=case['query_id'], params=case['params'], passed=passed, check=check,
                                columns=actual['columns'], row_count=actual['row_count'], truncated=actual['truncated'],
                                coverage=actual['coverage'], ordered_result_sha256=hashlib.sha256(canonical(actual['rows']).encode()).hexdigest(),
                                sample_rows=actual['rows'][:20]))
            print(json.dumps(dict(query_id=case['query_id'], passed=passed, rows=actual['row_count'], execution_ms=actual['execution_ms'])), flush=True)
    finally:
        connection.close()
    http_results = []
    if args.http:
        from fastapi.testclient import TestClient
        from app.engines import RelationalEngine
        from app.server import create_app
        from app.service import QueryService
        service = QueryService({'relational': RelationalEngine(args.snapshot_id, args.timeout_s * 1000)},
                               args.snapshot_id, dataset_kind='snapshot', timeout_s=args.timeout_s)
        with TestClient(create_app(service)) as client:
            for case in cases:
                response = client.post('/api/query', json=dict(query_id=case['query_id'], params=case['params'],
                                                              snapshot_id=args.snapshot_id, limit=100))
                body = response.json()
                actual = body['results'][0]
                check = assess(actual, case, args.snapshot_id, 'relational', receipt['schema_version'], 100)
                passed = (response.status_code == 200 and check['status'] == 'ok'
                          and ordered_equal(actual, case['rows'][:100])
                          and actual['source_manifest_sha256'] == receipt['source_manifest_sha256']
                          and body['comparison']['status'] == 'insufficient'
                          and all(r['error']['code'] == 'ENGINE_NOT_CONFIGURED' and r['execution_ms'] is None for r in body['results'][1:]))
                http_results.append(dict(query_id=case['query_id'], passed=passed, check=check,
                                         truncated=actual['truncated'], comparison=body['comparison']['status']))
    code = [*Path('relational').glob('*.py'), *Path('contracts').glob('*.*'), Path(__file__), Path('benchmarks/reference.py')]
    report = dict(checked_at=datetime.now(timezone.utc).isoformat(), elapsed_s=perf_counter() - started,
                  dataset_kind='snapshot', snapshot_id=args.snapshot_id, layout=layout,
                  source_manifest_sha256=receipt['source_manifest_sha256'], reference=reference,
                  physical_table_counts=table_counts, table_counts_passed=table_counts == receipt['counts'],
                  full_result_cases=results, http_prefix_cases=http_results,
                  code_sha256={p.as_posix(): hashlib.sha256(p.read_bytes()).hexdigest() for p in code},
                  passed=table_counts == receipt['counts'] and all(c['passed'] for c in results + http_results))
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(report, ensure_ascii=False, indent=2) + '\n', encoding='utf-8')
    print(json.dumps(dict(passed=report['passed'], full_cases=len(results), http_cases=len(http_results), output=str(args.output))))
    return 0 if report['passed'] else 1


if __name__ == '__main__':
    raise SystemExit(main())
