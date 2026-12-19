"""Verify a complete second import of an already ready snapshot.

Run with exclusive use of the snapshot: readers are unavailable during import.
The report is not a substitute for independent query-answer acceptance.
"""
import argparse
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import time

from .client import Neo4jHTTP
from .importer import LABELS, import_snapshot
from .progress import write_progress
from .snapshot import NODE_ENTITIES, read_attested_manifest


def inventory(client, sid):
    params = {'snapshot_id': sid}
    snapshots = client.run(
        'MATCH (s:Snapshot {snapshot_id:$snapshot_id}) RETURN '
        's.status AS status, s.manifest_sha256 AS manifest_sha256, '
        's.schema_version AS schema_version', params)
    if len(snapshots) != 1 or snapshots[0]['status'] != 'ready':
        raise ValueError('Second import requires an existing ready snapshot')
    counts = {}
    for entity in NODE_ENTITIES:
        counts[entity] = client.run(
            f'MATCH (n:{LABELS[entity]} {{snapshot_id:$snapshot_id}}) RETURN count(n) AS count',
            params)[0]['count']
    for entity, label, relation in (
        ('credit', 'Person', 'ACTED_IN|DIRECTED'),
        ('movie_genre', 'Movie', 'HAS_GENRE'),
        ('lineage_link', 'LineageEvent', 'LINEAGE_INPUT|LINEAGE_OUTPUT'),
    ):
        counts[entity] = client.run(
            f'MATCH (n:{label} {{snapshot_id:$snapshot_id}})-[r:{relation}]->() '
            'RETURN count(r) AS count', params)[0]['count']
    relations = client.run(
        'MATCH (n {snapshot_id:$snapshot_id})-[r]->() '
        'RETURN type(r) AS relation, count(r) AS count ORDER BY relation', params)
    return {**snapshots[0], 'counts': counts, 'relations': relations}


def run(directory, output, client, batch_size=1000):
    directory, output = Path(directory), Path(output)
    output.parent.mkdir(parents=True, exist_ok=True)
    # Exclusive creation prevents overwriting historical evidence.
    with output.open('x', encoding='utf-8') as stream:
        report = {'status': 'running', 'started_at': datetime.now(timezone.utc).isoformat(),
                  'validation_mode': 'full', 'source': str(directory),
                  'scope': 'complete reimport; 13 entity counts and all relationship type counts'}
        started = time.monotonic()
        def checkpoint():
            stream.seek(0)
            json.dump(report, stream, ensure_ascii=False, indent=2)
            stream.write('\n')
            stream.truncate()
            stream.flush()
        checkpoint()
        try:
            # Metadata only for preflight; import_snapshot below performs full validation.
            manifest = read_attested_manifest(directory)
            sid, digest = manifest['snapshot_id'], manifest['_manifest_sha256']
            report.update(snapshot_id=sid, source_manifest_sha256=digest,
                          code_sha256={p.name: hashlib.sha256(p.read_bytes()).hexdigest()
                                       for p in sorted(Path(__file__).parent.glob('*.py'))})
            before = inventory(client, sid)
            report['before'] = before
            checkpoint()
            if (before['manifest_sha256'] != digest or before['counts'] != manifest['counts']
                    or before['schema_version'] != manifest['schema_version']):
                raise ValueError('Existing snapshot identity/counts differ from source')
            report['import_receipt'] = import_snapshot(
                directory, client, batch_size=batch_size,
                progress=lambda event: write_progress(output.with_suffix('.progress.json'), event))
            after = inventory(client, sid)
            report['after'] = after
            if before != after:
                raise ValueError('Snapshot inventory changed after complete reimport')
            report['status'] = 'passed'
        except Exception as exc:
            report.update(status='failed', error_type=type(exc).__name__, error=str(exc))
            raise
        finally:
            report.update(finished_at=datetime.now(timezone.utc).isoformat(),
                          elapsed_s=round(time.monotonic() - started, 3))
            checkpoint()
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--source', required=True, type=Path)
    parser.add_argument('--output', required=True, type=Path)
    parser.add_argument('--batch-size', type=int, default=1000)
    args = parser.parse_args()
    run(args.source, args.output, Neo4jHTTP(timeout=300), args.batch_size)
    print('Complete second import passed; see', args.output)


if __name__ == '__main__':
    main()
