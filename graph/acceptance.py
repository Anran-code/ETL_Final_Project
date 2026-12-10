"""Verify complete answers, then run B's shared timing protocol on the graph engine."""
import argparse
import hashlib
import json
import platform
from pathlib import Path

from benchmarks.results import assess
from benchmarks.runner import Target, run_suite
from .client import Neo4jHTTP
from .query import create_adapter


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--cases', required=True, type=Path)
    parser.add_argument('--reference-receipt', required=True, type=Path)
    parser.add_argument('--output', required=True, type=Path)
    parser.add_argument('--limit', type=int, default=1000)
    parser.add_argument('--timeout-s', type=float, default=180)
    parser.add_argument('--repeats', type=int, default=5)
    args = parser.parse_args()
    raw = args.cases.read_bytes()
    cases = json.loads(raw)
    reference = json.loads(args.reference_receipt.read_text(encoding='utf-8'))
    if hashlib.sha256(raw).hexdigest() != reference['answer_sha256']:
        raise ValueError('Independent answers do not match their receipt')
    if {c['query_id'] for c in cases} != {f'Q{i:02}' for i in range(1,21)}:
        raise ValueError('All twenty independent answers are required')
    sid, digest = reference['snapshot_id'], reference['source_manifest_sha256']
    adapter = create_adapter(snapshot_id=sid, timeout_ms=int(args.timeout_s*1000))
    try:
        complete = []
        for case in cases:
            limit = max(1, len(case['rows']) + 1)
            result = adapter.execute(case['query_id'], case['params'], sid, limit)
            assessed = assess(result,case,sid,'graph','v1.1',limit)
            if assessed['status'] != 'ok' or result['truncated']:
                raise ValueError((case['query_id'], assessed))
            if adapter.receipt['source_manifest_sha256'] != digest:
                raise ValueError('Graph and independent answers use different source manifests')
            complete.append({'query_id':case['query_id'], 'params':case['params'], **assessed})
            print(case['query_id'], result['row_count'], 'complete answer verified', flush=True)
        version = Neo4jHTTP().run('CALL dbms.components() YIELD versions RETURN versions')[0]['versions'][0]
        resources = {'client_platform':platform.platform(), 'client_python':platform.python_version(),
            'deployment':'local Docker; see graph/docker-compose.yml', 'measurement':'includes coverage, excludes connection/receipt setup'}
        target = Target('graph',version,'current',resources,digest,adapter.execute,adapter.cancel)
        code = {p.as_posix():hashlib.sha256(p.read_bytes()).hexdigest() for p in sorted(Path('graph').glob('*.py'))}
        report = run_suite({'graph-current':target},cases,snapshot_id=sid,schema_version='v1.1',
            version=hashlib.sha256(json.dumps(code,sort_keys=True).encode()).hexdigest(),
            manifest_sha256=digest,cache_state='warm: complete verification precedes one warmup and measurements',
            limit=args.limit,repeats=args.repeats,timeout_s=args.timeout_s)
        report.update(complete_answer_checks=complete, code_sha256=code,
            reference_answer_sha256=reference['answer_sha256'],
            note='Graph-only actual measurements through the shared B runner; not a three-engine comparison.')
        args.output.parent.mkdir(parents=True,exist_ok=True)
        args.output.write_text(json.dumps(report,ensure_ascii=False,indent=2)+'\n',encoding='utf-8')
        print('Shared benchmark passed:',report['passed'],flush=True)
        return 0 if report['passed'] else 1
    finally:
        adapter.close()


if __name__=='__main__':
    raise SystemExit(main())
