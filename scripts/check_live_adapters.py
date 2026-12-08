"""A07: real openGauss + existing B SparkAdapter through the production HTTP service.

Uses the artificial frozen fixture, not production-scale performance evidence.
The optional graph engine remains explicitly unconfigured. No simulated adapter.
"""
import argparse
import json
import os
import platform
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))


def main():
    from fastapi.testclient import TestClient
    from app.server import configured_service, create_app
    from benchmarks.results import assess
    from spark.load import load_snapshot
    from spark.runtime import open_session

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--source', type=Path, default=Path('data/relational/fixture-a-v1'))
    parser.add_argument('--warehouse', type=Path, default=Path('data/spark/app-integration'))
    parser.add_argument('--local-db-config', type=Path)
    parser.add_argument('--database-host', default='127.0.0.1')
    parser.add_argument('--database-port', type=int, default=15432)
    parser.add_argument('--output', type=Path, default=Path('docs/evidence/a07-real-adapters-fixture.json'))
    args = parser.parse_args()
    manifest = json.loads((args.source / 'manifest.json').read_bytes())
    sid = manifest['snapshot_id']
    if sid != 'fixture-a-v1':
        parser.error('This test requires the independent artificial fixture-a-v1')
    if args.local_db_config:
        config = json.loads(args.local_db_config.read_text(encoding='utf-8'))
        os.environ.pop('RELATIONAL_DSN', None)
        os.environ.update(PGHOST=args.database_host, PGPORT=str(args.database_port), PGDATABASE='movie_warehouse',
                          PGUSER='gaussdb', PGPASSWORD=config['password'])
    os.environ.setdefault('PYSPARK_SUBMIT_ARGS', '--conf spark.sql.shuffle.partitions=2 --conf spark.default.parallelism=2 --conf spark.ui.showConsoleProgress=false pyspark-shell')
    with open_session('local[2]', 'member-a-adapter-load') as session:
        session.sparkContext.setLogLevel('ERROR')
        spark_receipt = load_snapshot(session, args.source, args.warehouse)
        spark_config = dict(shuffle_partitions=session.conf.get('spark.sql.shuffle.partitions'),
                            default_parallelism=session.sparkContext.defaultParallelism, master=session.sparkContext.master)
    os.environ.update(APP_SNAPSHOT_ID=sid, APP_DATASET_KIND='artificial', APP_TIMEOUT_S='120',
                      APP_RELATIONAL_ENABLED='1', APP_SPARK_WAREHOUSE=str(args.warehouse.resolve()),
                      APP_SPARK_MASTER='local[2]', APP_SPARK_LAYOUT='baseline')
    os.environ.pop('APP_GRAPH_FACTORY', None)
    cases = json.loads(Path('tests/fixtures/integration/query_cases.json').read_text(encoding='utf-8'))
    results, offline = [], None
    with TestClient(create_app(configured_service())) as client:
        for case in cases:
            response = client.post('/api/query', json=dict(query_id=case['query_id'], params=case['params'], snapshot_id=sid, limit=100))
            body = response.json()
            checks = [assess(r, case, sid, r['engine'], 'v1.1', 100) for r in body['results'][:2]]
            passed = (response.status_code == 200 and all(c['status'] == 'ok' for c in checks)
                      and body['comparison']['status'] == 'match_partial'
                      and all(r['source_manifest_sha256'] == spark_receipt['source_manifest_sha256'] for r in body['results'][:2])
                      and body['results'][2]['error']['code'] == 'ENGINE_NOT_CONFIGURED'
                      and body['results'][2]['execution_ms'] is None)
            results.append(dict(query_id=case['query_id'], passed=passed, checks=checks, response=body))
            print(json.dumps(dict(query_id=case['query_id'], passed=passed, comparison=body['comparison']['status'])), flush=True)
            if not passed:
                break
        if len(results) == 20 and all(c['passed'] for c in results):
            previous = os.environ.get('RELATIONAL_DSN')
            try:
                # Exercise a genuine connection refusal; do not stop the database loader.
                os.environ['RELATIONAL_DSN'] = 'host=127.0.0.1 port=1 dbname=unavailable connect_timeout=1'
                response = client.post('/api/query', json=dict(query_id='Q01', params={}, snapshot_id=sid))
                body = response.json()
                offline = dict(passed=(body['results'][0]['error']['code'] == 'ENGINE_UNAVAILABLE'
                                       and body['results'][0]['execution_ms'] is None
                                       and body['results'][1]['status'] == 'ok'
                                       and body['comparison']['status'] == 'insufficient'), response=body)
            finally:
                if previous is None:
                    os.environ.pop('RELATIONAL_DSN', None)
                else:
                    os.environ['RELATIONAL_DSN'] = previous
    report = dict(checked_at=datetime.now(timezone.utc).isoformat(), dataset_kind='artificial', snapshot_id=sid,
                  source_manifest_sha256=spark_receipt['source_manifest_sha256'], spark_receipt=spark_receipt,
                  python=sys.version, platform=platform.platform(),
                  spark_config=spark_config,
                  java=subprocess.check_output(['java', '-version'], stderr=subprocess.STDOUT, text=True).strip(),
                  cases=results, offline_probe=offline,
                  passed=len(results) == 20 and all(c['passed'] for c in results) and bool(offline and offline['passed']),
                  notes=['Real database and Spark execution through production configured_service.',
                         'Artificial fixture only. No formal Spark load or cross-engine performance claim.',
                         'Graph remains unconfigured. match_partial never means three engines agreed.'])
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(report, ensure_ascii=False, indent=2) + '\n', encoding='utf-8')
    print(json.dumps(dict(passed=report['passed'], cases=len(results), output=str(args.output))))
    return 0 if report['passed'] else 1


if __name__ == '__main__':
    raise SystemExit(main())
