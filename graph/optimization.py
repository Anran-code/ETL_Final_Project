"""Repeat the existing Q11 rewrite comparison under current top_k semantics."""
import argparse
import hashlib
import json
import statistics
import time
from pathlib import Path

from .adapter import _validate
from .query import TransactionClient
from .queries import QUERIES


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--cases', type=Path, required=True)
    parser.add_argument('--reference-receipt', type=Path, required=True)
    parser.add_argument('--snapshot-id', required=True)
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    raw = args.cases.read_bytes()
    reference = json.loads(args.reference_receipt.read_text(encoding='utf-8'))
    if (hashlib.sha256(raw).hexdigest() != reference['answer_sha256']
            or reference['snapshot_id'] != args.snapshot_id):
        raise ValueError('Independent answers differ from reference receipt')
    case = next(c for c in json.loads(raw) if c['query_id']=='Q11')
    _, values = _validate('Q11', case['params'], args.snapshot_id, 1000)
    params = {**values,'snapshot_id':args.snapshot_id,'row_limit':values['top_k']}
    current = QUERIES['Q11'].cypher + '\nLIMIT $row_limit'
    baseline = current.replace('MATCH (m:Movie {snapshot_id:$snapshot_id})<-[:ACTED_IN]-(a:Person)',
        'MATCH (a:Person {snapshot_id:$snapshot_id})-[:ACTED_IN]->(m:Movie)')
    variants = {name:{'cypher':query,'execution_ms':[]} for name,query in [('baseline',baseline),('current',current)]}
    for repeat in range(6):
        for name in (['baseline','current'] if repeat%2==0 else ['current','baseline']):
            tx = TransactionClient(timeout=180)
            try:
                tx.begin()
                state = tx.run('MATCH (s:Snapshot {snapshot_id:$snapshot_id}) RETURN s.status AS status, '
                    's.schema_version AS schema_version, s.manifest_sha256 AS source_manifest_sha256',params)
                if state != [{'status':'ready','schema_version':'v1.1',
                              'source_manifest_sha256':reference['source_manifest_sha256']}]:
                    raise ValueError('Snapshot identity differs from reference receipt')
                start = time.perf_counter()
                rows = tx.run(variants[name]['cypher'],params)
                elapsed = (time.perf_counter()-start)*1000
                if [[r[c] for c in case['columns']] for r in rows] != case['rows']:
                    raise ValueError('Q11 result differs from independent reference')
                if repeat:
                    variants[name]['execution_ms'].append(elapsed)
                else:
                    tx.run('EXPLAIN '+variants[name]['cypher'],params)
                    variants[name]['plan']=tx.last_plan
            finally:
                tx.cancel()
    for data in variants.values():
        data['median_ms']=statistics.median(data['execution_ms'])
    report = dict(snapshot_id=args.snapshot_id, parameters=values, row_count=len(case['rows']),
        source_manifest_sha256=reference['source_manifest_sha256'], reference_answer_sha256=reference['answer_sha256'],
        results_match_independent_answers=True, variants=variants,
        method='One warmup per variant, five alternating measured runs; current public top_k; query timing excludes transaction setup.',
        median_change_percent=(1-variants['current']['median_ms']/variants['baseline']['median_ms'])*100)
    args.output.write_text(json.dumps(report,ensure_ascii=False,indent=2)+'\n',encoding='utf-8')
    print({name:round(v['median_ms'],3) for name,v in variants.items()})


if __name__=='__main__':
    main()
