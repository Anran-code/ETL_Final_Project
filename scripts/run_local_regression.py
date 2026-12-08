"""Run the existing strict CI gate locally and save runtime/source evidence.

Optional local credentials are read from an ignored file and never rendered.
Uses temporary test schemas; no remote CI execution is implied.
"""
import argparse
import hashlib
import json
import os
import platform
import sys
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--local-db-config', type=Path)
    parser.add_argument('--database-host', default='127.0.0.1')
    parser.add_argument('--database-port', type=int, default=15432)
    parser.add_argument('--runtime-label', default='local compatible runtime')
    parser.add_argument('--output', type=Path, default=Path('data/ci/runtime-regression.json'))
    args = parser.parse_args()
    import psycopg2
    import pyspark
    from scripts.ci_tests import main as strict_main

    if args.local_db_config:
        config = json.loads(args.local_db_config.read_text(encoding='utf-8'))
        os.environ['RELATIONAL_TEST_DSN'] = psycopg2.extensions.make_dsn(
            host=args.database_host, port=args.database_port, dbname='movie_warehouse', user='gaussdb',
            password=config['password'])
    os.environ.setdefault('PYSPARK_SUBMIT_ARGS', '--conf spark.sql.shuffle.partitions=2 --conf spark.default.parallelism=2 --conf spark.ui.showConsoleProgress=false pyspark-shell')
    status = strict_main()
    report = json.loads(Path('data/ci/tests.json').read_bytes())
    report.update(checked_at=datetime.now(timezone.utc).isoformat(), runtime=args.runtime_label,
                  platform=platform.platform(), python=sys.version, driver=psycopg2.__version__, spark=pyspark.__version__,
                  dataset_kind='artificial regression fixtures',
                  notes=['Local regression; not a remotely executed GitHub Actions run.'])
    paths = [p for d in ('app', 'relational', 'benchmarks', 'contracts', 'scripts', 'tests')
             for p in Path(d).rglob('*') if p.is_file()
             and p.suffix in ('.py', '.js', '.css', '.html', '.json', '.sql', '.yaml', '.txt')
             and '__pycache__' not in p.parts and 'fixtures' not in p.parts]
    report['code_sha256'] = {p.as_posix(): hashlib.sha256(p.read_bytes()).hexdigest() for p in paths}
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(report, indent=2) + '\n', encoding='utf-8')
    return status


if __name__ == '__main__':
    raise SystemExit(main())
