"""Run ``python -m graph --help`` for graph import and query commands."""
from __future__ import annotations

import argparse
import json
from pathlib import Path

from .adapter import execute
from .benchmark import benchmark
from .browser import movie_detail, source_detail, serve
from .client import Neo4jHTTP
from .importer import import_snapshot
from .snapshot import validate_snapshot
from .progress import write_progress
from .exporter import export_query


def parse_params(raw, pairs):
    result = json.loads(raw)
    if not isinstance(result, dict):
        raise ValueError('--params must be a JSON object')
    for pair in pairs:
        key, sep, value = pair.partition('=')
        if not sep or not key:
            raise ValueError('--param must be KEY=VALUE')
        try:
            result[key] = json.loads(value)
        except json.JSONDecodeError:
            result[key] = value
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest='command', required=True)
    verify = commands.add_parser('verify', help='validate a manifest and all JSONL files')
    verify.add_argument('directory', type=Path)
    load = commands.add_parser('import', help='load validated snapshot into Neo4j')
    load.add_argument('directory', type=Path)
    load.add_argument('--batch-size', type=int, default=1000)
    load.add_argument('--progress-file', type=Path)
    load.add_argument('--trust-snapshot', action='store_true',
                      help='explicitly attest snapshot integrity and skip full pre-import validation')
    query = commands.add_parser('query', help='execute a fixed Q01–Q20 query')
    query.add_argument('query_id')
    query.add_argument('snapshot_id')
    query.add_argument('--params', default='{}', help='JSON object')
    query.add_argument('--param', action='append', default=[], help='KEY=VALUE; repeatable')
    query.add_argument('--limit', type=int, default=100)
    detail = commands.add_parser('detail', help='inspect a movie and its provenance')
    detail.add_argument('snapshot_id')
    detail.add_argument('movie_id')
    source = commands.add_parser('source', help='inspect a source, including non-movie/unknown')
    source.add_argument('snapshot_id')
    source.add_argument('source_item_id')
    web = commands.add_parser('serve', help='serve a read-only local lineage browser')
    web.add_argument('snapshot_id')
    web.add_argument('--port', type=int, default=8765)
    timing = commands.add_parser('benchmark', help='run repeated graph query and EXPLAIN')
    timing.add_argument('query_id')
    timing.add_argument('snapshot_id')
    timing.add_argument('--params', default='{}')
    timing.add_argument('--param', action='append', default=[], help='KEY=VALUE; repeatable')
    timing.add_argument('--repetitions', type=int, default=5)
    export = commands.add_parser('export', help='export JSONL plus a completion manifest')
    export.add_argument('query_id')
    export.add_argument('snapshot_id')
    export.add_argument('output', type=Path)
    export.add_argument('--params', default='{}')
    export.add_argument('--param', action='append', default=[])
    export.add_argument('--page-size', type=int, default=1000)
    export.add_argument('--all-combinations', action='store_true')
    args = parser.parse_args()
    if args.command == 'verify':
        manifest = validate_snapshot(args.directory)
        output = {'snapshot_id': manifest['snapshot_id'], 'schema_version': manifest['schema_version'],
                  'manifest_sha256': manifest['_manifest_sha256'], 'counts': manifest['counts'],
                  'status': 'validated'}
    elif args.command == 'import':
        def progress(event):
            if args.progress_file:
                write_progress(args.progress_file, event)
        try:
            output = import_snapshot(args.directory, Neo4jHTTP(), args.batch_size, progress=progress,
                                     trust_snapshot=args.trust_snapshot)
        except Exception as exc:
            progress({'phase': 'failed', 'error': str(exc)})
            raise
    elif args.command == 'export':
        output = export_query(Neo4jHTTP(), args.query_id, parse_params(args.params, args.param),
                              args.snapshot_id, args.output, args.page_size, args.all_combinations)
    elif args.command == 'query':
        output = execute(args.query_id, parse_params(args.params, args.param), args.snapshot_id, args.limit)
    elif args.command == 'detail':
        output = movie_detail(Neo4jHTTP(), args.snapshot_id, args.movie_id)
    elif args.command == 'source':
        output = source_detail(Neo4jHTTP(), args.snapshot_id, args.source_item_id)
    elif args.command == 'serve':
        serve(args.snapshot_id, port=args.port)
        return
    else:
        output = benchmark(Neo4jHTTP(), args.snapshot_id, args.query_id,
                           parse_params(args.params, args.param), args.repetitions)
    print(json.dumps(output, ensure_ascii=False, indent=2))
    if args.command == 'query' and output['status'] != 'ok':
        raise SystemExit(1)


if __name__ == '__main__':
    main()
