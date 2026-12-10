"""Recheck score boundaries against frozen JSONL and the live formal graph.

Run with --source SNAPSHOT_DIRECTORY --output REPORT_JSON; Neo4j credentials
are read from GRAPH_* environment variables. No database writes are performed.
"""
import argparse
import hashlib
import json
import sys
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from app.service import checked_reply
from benchmarks.reference import Reference
from graph.adapter import execute
from graph.client import Neo4jHTTP


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--source', required=True, type=Path)
    parser.add_argument('--output', required=True, type=Path)
    args = parser.parse_args()
    previous = json.loads(Path('docs/evidence/member-c-full-queries.json').read_text(encoding='utf-8'))
    cases = [{'query_id': q, 'params': previous[q]['parameters']} for q in ('Q09', 'Q16')]
    cases += [{'query_id': 'Q16', 'params': {'min_score': 3}},
              {'query_id': 'Q16', 'params': {}}]
    print('Reading independent frozen JSONL reference', flush=True)
    reference = Reference(args.source, cases)
    snapshot = reference.manifest['snapshot_id']
    digest = hashlib.sha256(reference.manifest_raw).hexdigest()
    receipt = {'snapshot_id': snapshot, 'schema_version': 'v1.1', 'source_manifest_sha256': digest}
    client = Neo4jHTTP(timeout=180)
    report = {'checked_at': datetime.now(timezone.utc).isoformat(), **receipt,
              'checked_files': reference.checked, 'cases': []}
    target = 'tt0013367'
    report['reported_movie'] = {'movie_id': target, 'score_sum': reference.score_sum[target],
        'review_count': reference.review_count[target]}
    assert reference.score_sum[target] == 21 and reference.review_count[target] == 7
    for case in cases:
        q = case['query_id']
        expected = reference.answer(case)
        limit = len(reference.movies) + 1
        actual = execute(q, case['params'], snapshot, limit, client)
        assert actual['status'] == 'ok', actual['error']
        checked_reply(SimpleNamespace(result=actual, receipt=receipt), 'graph', q, snapshot, limit)
        assert not actual['truncated']
        for key in ('columns', 'rows', 'coverage'):
            assert actual[key] == expected[key], (q, case['params'], key)
        encoded = json.dumps(actual['rows'], ensure_ascii=False, separators=(',', ':')).encode('utf-8')
        report['cases'].append({**case, 'status': actual['status'], 'columns': actual['columns'],
            'row_count': actual['row_count'], 'truncated': actual['truncated'],
            'execution_ms': actual['execution_ms'], 'coverage': actual['coverage'],
            'rows_sha256': hashlib.sha256(encoded).hexdigest(), 'all_rows_match_reference': True,
            'reported_movie_rows': [r for r in actual['rows'] if r[0] == target]})
        print(q, case['params'], actual['row_count'], 'all rows match', flush=True)
    args.output.write_text(json.dumps(report, ensure_ascii=False, indent=2) + '\n', encoding='utf-8')


if __name__ == '__main__':
    main()
