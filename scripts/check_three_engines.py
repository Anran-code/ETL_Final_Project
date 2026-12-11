"""Accept real configured adapters through the shared HTTP application.

This checks integration correctness, not a cross-engine performance experiment.
It never loads databases or substitutes stored answers for engine responses.
"""
import argparse
import hashlib
import json
import os
import re
import sys
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from benchmarks.results import assess
from contracts.queries import QUERIES


def read_answers(cases_path, receipt_path, snapshot_id):
    raw = cases_path.read_bytes()
    cases = json.loads(raw)
    receipt = json.loads(receipt_path.read_text(encoding='utf-8'))
    if (not isinstance(cases, list) or not cases
            or any(not isinstance(c, dict) for c in cases)
            or {c.get('query_id') for c in cases} != set(QUERIES)):
        raise ValueError('Acceptance requires the complete Q01-Q20 workload')
    if (receipt.get('snapshot_id') != snapshot_id
            or receipt.get('answer_sha256') != hashlib.sha256(raw).hexdigest()):
        raise ValueError('Independent answer receipt does not match answers or snapshot')
    digest = receipt.get('source_manifest_sha256')
    if not isinstance(digest, str) or not re.fullmatch('[a-f0-9]{64}', digest):
        raise ValueError('Independent answer receipt requires a source manifest SHA-256')
    return cases, receipt


def check_response(body, case, snapshot_id, digest, limit):
    results = body['results']
    if [r['engine'] for r in results] != ['relational', 'spark', 'graph']:
        raise ValueError('All three real engines must return independent results')
    checked = []
    for result in results:
        check = assess(result, case, snapshot_id, result['engine'], 'v1.1', limit)
        # assess allows unordered non-ranking answers; UI pagination also needs stable order.
        identity = [i for i, c in enumerate(case['columns']) if c != 'average_score']
        ordered = len(result['rows']) == len(case['rows'][:limit]) and all(
            [row[i] for i in identity] == [expected[i] for i in identity]
            for row, expected in zip(result['rows'], case['rows'][:limit]))
        checked.append(dict(engine=result['engine'], passed=check['status'] == 'ok'
                            and ordered and result.get('source_manifest_sha256') == digest,
                            check=check, columns=result['columns'], coverage=result['coverage'],
                            truncated=result['truncated'], sample_rows=result['rows'][:3]))
    expected_status = 'prefix_match' if len(case['rows']) > limit else 'match'
    return dict(query_id=case['query_id'], params=case['params'], limit=limit,
                comparison=body['comparison'], engines=checked,
                passed=all(c['passed'] for c in checked)
                and body['comparison']['status'] == expected_status)


@contextmanager
def environment(**values):
    previous = {key: os.environ.get(key) for key in values}
    os.environ.update(values)
    try:
        yield
    finally:
        for key, value in previous.items():
            if value is None:
                os.environ.pop(key, None)
            else:
                os.environ[key] = value


def run_checks(cases, snapshot_id, digest, limit, dataset_kind, timeout_s):
    from fastapi.testclient import TestClient
    from app.server import configured_service, create_app

    if not os.getenv('APP_SPARK_WAREHOUSE') or not os.getenv('APP_GRAPH_FACTORY'):
        raise ValueError('Configure both APP_SPARK_WAREHOUSE and APP_GRAPH_FACTORY')
    if os.getenv('APP_RELATIONAL_ENABLED', '1') != '1':
        raise ValueError('Relational engine must be enabled')
    checks, probes = [], []
    with environment(APP_SNAPSHOT_ID=snapshot_id, APP_DATASET_KIND=dataset_kind,
                     APP_TIMEOUT_S=str(timeout_s)):
        with TestClient(create_app(configured_service())) as client:
            def submit(case, row_limit=limit):
                response = client.post('/api/query', json=dict(query_id=case['query_id'],
                    params=case['params'], snapshot_id=snapshot_id, limit=row_limit))
                response.raise_for_status()
                return check_response(response.json(), case, snapshot_id, digest, row_limit)

            for case in cases:
                checked = submit(case)
                checks.append(checked)
                print(json.dumps({k: checked[k] for k in ('query_id', 'passed', 'comparison')}), flush=True)
            # Test a genuine truncated prefix and an empty successful result.
            multirow = next((c for c in cases if len(c['rows']) > 1), None)
            if multirow:
                probes.append(dict(name='truncated_prefix', **submit(multirow, 1)))
            score = next(c for c in cases if c['query_id'] == 'Q09')
            probes.append(dict(name='empty_score_result', **submit(dict(score,
                params={'min_score': 5}, rows=[]))))
            bad = client.post('/api/query', json=dict(query_id='Q09', params={'min_score': 'invalid'},
                snapshot_id=snapshot_id, limit=limit))
            probes.append(dict(name='invalid_parameters', passed=bad.status_code == 400))
            missing_id = 'missing-' + snapshot_id[:60]
            bad = client.post('/api/query', json=dict(query_id='Q01', params={},
                snapshot_id=missing_id, limit=limit)).json()
            probes.append(dict(name='wrong_snapshot', passed=all(
                r['status'] == 'error' and r['error']['code'] == 'SNAPSHOT_NOT_FOUND'
                and r['execution_ms'] is None for r in bad['results'])))
            # Refuse a real connection without stopping or changing C's database.
            with environment(GRAPH_HTTP_URL='http://127.0.0.1:1'):
                body = client.post('/api/query', json=dict(query_id=score['query_id'],
                    params=score['params'], snapshot_id=snapshot_id, limit=limit)).json()
            graph = body['results'][2]
            probes.append(dict(name='graph_offline_isolated', passed=graph['status'] == 'error'
                and graph['error']['code'] == 'ENGINE_UNAVAILABLE' and graph['execution_ms'] is None
                and all(r['status'] == 'ok' for r in body['results'][:2])
                and body['comparison']['status'] == ('prefix_match_partial' if len(score['rows']) > limit else 'match_partial')))
            probes.append(dict(name='graph_recovers', **submit(score)))
    return checks, probes


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--snapshot-id', required=True)
    parser.add_argument('--cases', type=Path, required=True)
    parser.add_argument('--reference-receipt', type=Path, required=True)
    parser.add_argument('--dataset-kind', choices=('artificial', 'snapshot', 'unverified'), required=True)
    parser.add_argument('--limit', type=int, default=1000)
    parser.add_argument('--timeout-s', type=float, default=120)
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    if not 1 <= args.limit <= 1000:
        parser.error('limit must be 1-1000')
    cases, reference = read_answers(args.cases, args.reference_receipt, args.snapshot_id)
    checks, probes = run_checks(cases, args.snapshot_id, reference['source_manifest_sha256'],
                               args.limit, args.dataset_kind, args.timeout_s)
    paths = [p for d in ('app', 'scripts', 'contracts', 'graph', 'spark', 'relational')
             for p in (ROOT / d).rglob('*') if p.is_file()
             and p.suffix in ('.py', '.js', '.html', '.css', '.sql', '.json')]
    report = dict(checked_at=datetime.now(timezone.utc).isoformat(), snapshot_id=args.snapshot_id,
        dataset_kind=args.dataset_kind, source_manifest_sha256=reference['source_manifest_sha256'],
        answer_sha256=reference['answer_sha256'], cases=checks, probes=probes,
        passed=all(c['passed'] for c in checks + probes),
        code_sha256={p.relative_to(ROOT).as_posix(): hashlib.sha256(p.read_bytes()).hexdigest() for p in paths},
        notes=['Real configured adapters through FastAPI; no simulated engines or HTTP interception.',
               'Live query timings only; this is not a repeated cross-engine performance experiment.',
               'Truncated checks establish prefix agreement, not complete-result equality.'])
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(report, ensure_ascii=False, indent=2, allow_nan=False) + '\n', encoding='utf-8')
    print(json.dumps(dict(passed=report['passed'], cases=len(checks), probes=len(probes), output=str(args.output))))
    return 0 if report['passed'] else 1


if __name__ == '__main__':
    raise SystemExit(main())
