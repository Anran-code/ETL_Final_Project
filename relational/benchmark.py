"""Run B's shared benchmark protocol on a verified relational layout and capture query plans."""
import argparse
import hashlib
import json
import platform
import sys
from pathlib import Path

import psycopg2
from psycopg2 import sql

from benchmarks.runner import Target, run_suite
from contracts.queries import validate_params
from relational.load import read_receipt
from relational.query import RelationalAdapter, bind, prepare_values
from relational.query_sql import QUERIES
from relational.optimize import current_layout
from relational.runtime import connect, schema_name

ROOT = Path(__file__).resolve().parents[1]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--snapshot-id', required=True)
    parser.add_argument('--cases', type=Path, help='independent expected answers for this snapshot')
    parser.add_argument('--query-id', action='append')
    parser.add_argument('--limit', type=int, default=100)
    parser.add_argument('--repeats', type=int, default=5)
    parser.add_argument('--timeout-s', type=float, default=30)
    parser.add_argument('--explain', action='store_true', help='estimated plans; does not execute EXPLAIN ANALYZE')
    parser.add_argument('--explain-analyze', action='store_true', help='also execute timed-query-shaped EXPLAIN ANALYZE after measurements')
    parser.add_argument('--layout', choices=('baseline', 'optimized'), default='baseline')
    parser.add_argument('--reference-receipt', type=Path, help='bind real-data independent answers to source manifest')
    parser.add_argument('--resources', type=Path, help='record measured container/host resource allocation')
    parser.add_argument('--dataset-kind', choices=('artificial', 'snapshot', 'unverified'),
                        help='explicitly label provenance; a reference receipt alone does not establish real data')
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    if args.dataset_kind == 'snapshot' and (not args.reference_receipt or args.snapshot_id == 'fixture-a-v1'):
        parser.error('A formal snapshot requires a reference receipt and cannot be fixture-a-v1')
    if not args.cases and args.snapshot_id != 'fixture-a-v1':
        parser.error('Supply --cases with independent expected answers for a non-fixture snapshot')
    cases = json.loads((args.cases or ROOT / 'tests/fixtures/integration/query_cases.json').read_text(encoding='utf-8'))
    reference = json.loads(args.reference_receipt.read_text(encoding='utf-8')) if args.reference_receipt else None
    if reference and (not args.cases or reference['answer_sha256'] != hashlib.sha256(args.cases.read_bytes()).hexdigest()
                      or reference['snapshot_id'] != args.snapshot_id):
        parser.error('Reference receipt does not match the answer file and snapshot')
    if args.query_id:
        selected = set(args.query_id)
        cases = [c for c in cases if c['query_id'] in selected]
        if selected != {c['query_id'] for c in cases}:
            parser.error('No independent answer for a requested query')
    connection = connect()
    try:
        with connection, connection.cursor() as cursor:
            receipt = read_receipt(cursor, args.snapshot_id)
            if current_layout(cursor, args.snapshot_id) != args.layout:
                raise ValueError('Requested benchmark layout differs from installed database layout')
            if reference and reference['source_manifest_sha256'] != receipt['source_manifest_sha256']:
                raise ValueError('Independent answers and database source manifests differ')
        adapter = RelationalAdapter(connection, args.snapshot_id, timeout_ms=max(1, int(args.timeout_s * 1000)))
        paths = sorted((ROOT / 'relational').glob('*.py')) + sorted((ROOT / 'contracts').glob('*.*'))
        code = {p.relative_to(ROOT).as_posix(): hashlib.sha256(p.read_bytes()).hexdigest() for p in paths}
        revision = hashlib.sha256(json.dumps(code, sort_keys=True).encode()).hexdigest()
        resources = dict(client_python=sys.version, client_platform=platform.platform(), driver=psycopg2.__version__,
                         database_version=receipt['database_version'], statement_timeout_ms=adapter.timeout_ms)
        if args.resources:
            resources['allocation'] = json.loads(args.resources.read_text(encoding='utf-8'))
        target = Target('relational', receipt['database_version'], args.layout, resources,
                        receipt['source_manifest_sha256'], adapter.execute, connection.cancel)
        report = run_suite({'relational-' + args.layout: target}, cases, snapshot_id=args.snapshot_id,
                           schema_version=receipt['schema_version'], manifest_sha256=receipt['source_manifest_sha256'],
                           version=revision, cache_state='persistent connection; no explicit cache flush; OS/database cache retained',
                           repeats=args.repeats, limit=args.limit, timeout_s=args.timeout_s)
        # A timed-out worker may still own the connection: do not reuse it for plan capture.
        if not report['aborted']:
            with connection, connection.cursor() as cursor:
                cursor.execute("SELECT c.relname, pg_relation_size(c.oid), pg_total_relation_size(c.oid) "
                               "FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace "
                               "WHERE n.nspname=%s AND c.relkind='r' ORDER BY c.relname", (schema_name(args.snapshot_id),))
                report['storage'] = [dict(table=n, relation_bytes=r, total_bytes=t) for n, r, t in cursor.fetchall()]
                if args.explain or args.explain_analyze:
                    cursor.execute("SET LOCAL TIME ZONE 'UTC'")
                    cursor.execute("SELECT set_config('statement_timeout', %s, true)", (str(adapter.timeout_ms),))
                    cursor.execute(sql.SQL('SET LOCAL search_path TO {}, pg_catalog').format(sql.Identifier(schema_name(args.snapshot_id))))
                    report['estimated_plans'] = []
                    if args.explain_analyze:
                        report['measured_plans'] = []
                    for case in cases:
                        values = validate_params(case['query_id'], case['params'], args.snapshot_id)
                        prepare_values(cursor, case['query_id'], values)
                        statement = QUERIES[case['query_id']]
                        if 'top_k' in values:
                            values['top_k'] = min(values['top_k'], args.limit + 1)
                        else:
                            statement += ' LIMIT :result_limit'
                            values['result_limit'] = args.limit + 1
                        cursor.execute('EXPLAIN (FORMAT JSON) ' + bind(statement), values)
                        report['estimated_plans'].append(dict(query_id=case['query_id'], params=case['params'], plan=cursor.fetchall()))
                        if args.explain_analyze:
                            cursor.execute('EXPLAIN (ANALYZE, FORMAT JSON) ' + bind(statement), values)
                            report['measured_plans'].append(dict(query_id=case['query_id'], params=case['params'], plan=cursor.fetchall()))
        report['code_sha256'] = code
        report['dataset_kind'] = ('artificial' if args.snapshot_id == 'fixture-a-v1'
                                  else args.dataset_kind or 'unverified')
        if reference:
            report['reference_receipt'] = reference
        report['notes'] = ['Layout is checked against warehouse_layout before measurements.',
                           'Estimated plans contain no measured time; measured_plans, when requested, execute after the timed suite.',
                           'Plans use the same return limit as the adapter; coverage execution remains part of adapter timing.']
    finally:
        connection.close()
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(report, ensure_ascii=False, indent=2) + '\n', encoding='utf-8')
    print(json.dumps(dict(passed=report['passed'], runs=len(report['runs']), output=str(args.output))))
    return 0 if report['passed'] else 1


if __name__ == '__main__':
    raise SystemExit(main())
