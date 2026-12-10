"""Batched, idempotent snapshot import with explicit ready state."""
from __future__ import annotations

import json
import time
from datetime import datetime, timezone
from itertools import islice
from pathlib import Path

from .snapshot import NODE_ENTITIES, SnapshotError, iter_rows, validate_snapshot, read_attested_manifest
from .client import GraphError


class _ImportClient:
    """Retry only this importer's idempotent statements, never arbitrary queries."""
    def __init__(self, client, progress):
        self.client = client
        self.progress = progress
        self.completed_requests = 0

    def report(self, phase, **details):
        if self.progress:
            self.progress({'phase': phase, 'completed_requests': self.completed_requests,
                           'updated_at': datetime.now(timezone.utc).isoformat(), **details})

    def run(self, statement, params=None):
        for attempt in range(4):
            try:
                result = self.client.run(statement, params)
                self.completed_requests += 1
                self.report('importing', statement=statement, batch_rows=len((params or {}).get('rows', [])))
                return result
            except GraphError as exc:
                if exc.code not in {'QUERY_TIMEOUT', 'ENGINE_UNAVAILABLE'} or attempt == 3:
                    raise
                self.report('retrying', attempt=attempt + 1, error=str(exc), statement=statement)
                time.sleep(2 ** attempt)

LABELS = {'movie': 'Movie', 'version': 'Version', 'source_item': 'SourceItem',
          'person': 'Person', 'genre': 'Genre', 'user': 'User', 'review': 'Review',
          'source_record': 'SourceRecord', 'lineage_event': 'LineageEvent', 'batch': 'Batch'}
IDS = {'movie': 'movie_id', 'version': 'version_id', 'source_item': 'source_item_id',
       'person': 'person_id', 'genre': 'genre_id', 'user': 'user_id', 'review': 'review_id',
       'source_record': 'source_record_id', 'lineage_event': 'event_id', 'batch': 'batch_id'}


def graph_id(snapshot_id: str, entity_id: str) -> str:
    return json.dumps([snapshot_id, entity_id], ensure_ascii=False, separators=(',', ':'))


def _batches(items, size):
    iterator = iter(items)
    while batch := list(islice(iterator, size)):
        yield batch


def _node_statement(entity):
    label = LABELS[entity]
    return (f'UNWIND $rows AS row MERGE (n:{label} {{gid: row.gid}}) '
            'SET n += row.props, n.snapshot_id = $snapshot_id')


def _edge_statement(left, right, relation):
    return (f'UNWIND $rows AS row MATCH (a:{LABELS[left]} {{gid: row.a}}) '
            f'MATCH (b:{LABELS[right]} {{gid: row.b}}) '
            f'MERGE (a)-[r:{relation}]->(b) SET r += row.props')


def _edges(directory, entity, snapshot_id):
    if entity == 'version':
        for row in iter_rows(directory, entity):
            yield 'version', 'movie', 'VERSION_OF', row['version_id'], row['movie_id'], {}
    elif entity == 'source_item':
        for row in iter_rows(directory, entity):
            if row['version_id']:
                yield 'source_item', 'version', 'SOURCE_OF', row['source_item_id'], row['version_id'], {}
    elif entity == 'credit':
        for row in iter_rows(directory, entity):
            relation = 'ACTED_IN' if row['role'] == 'actor' else 'DIRECTED'
            yield 'person', 'movie', relation, row['person_id'], row['movie_id'], {'is_lead': row['is_lead']}
    elif entity == 'movie_genre':
        for row in iter_rows(directory, entity):
            yield 'movie', 'genre', 'HAS_GENRE', row['movie_id'], row['genre_id'], {}
    elif entity == 'review':
        for row in iter_rows(directory, entity):
            yield 'review', 'source_item', 'REVIEWS_SOURCE', row['review_id'], row['source_item_id'], {}
            yield 'review', 'source_record', 'FROM_RECORD', row['review_id'], row['source_record_id'], {}
            if row['user_id']:
                yield 'user', 'review', 'WROTE', row['user_id'], row['review_id'], {}
    elif entity == 'source_record':
        for row in iter_rows(directory, entity):
            if row['source_item_id']:
                yield 'source_record', 'source_item', 'RECORD_OF', row['source_record_id'], row['source_item_id'], {}
    elif entity == 'lineage_event':
        for row in iter_rows(directory, entity):
            yield 'lineage_event', 'batch', 'IN_BATCH', row['event_id'], row['batch_id'], {}
    elif entity == 'lineage_link':
        for row in iter_rows(directory, entity):
            relation = 'LINEAGE_INPUT' if row['direction'] == 'input' else 'LINEAGE_OUTPUT'
            yield 'lineage_event', row['entity_type'], relation, row['event_id'], row['entity_id'], {}


def import_snapshot(directory: Path, client, batch_size=1000, verify_counts=True, progress=None,
                    trust_snapshot=False) -> dict:
    if not 1 <= batch_size <= 10000:
        raise ValueError('batch_size must be 1..10000')
    directory = Path(directory)
    client = _ImportClient(client, progress)
    client.report('reading_manifest' if trust_snapshot else 'validating')
    try:
        manifest = read_attested_manifest(directory) if trust_snapshot else validate_snapshot(directory)
    except Exception as exc:
        client.report('failed', error=str(exc))
        raise
    snapshot = manifest['snapshot_id']
    digest = manifest['_manifest_sha256']
    existing = client.run('MATCH (s:Snapshot {snapshot_id:$snapshot_id}) '
                          'RETURN s.manifest_sha256 AS manifest_sha256, s.status AS status',
                          {'snapshot_id': snapshot})
    if existing and existing[0]['manifest_sha256'] != digest:
        raise SnapshotError('snapshot ID already exists with a different manifest')
    client.run('CREATE CONSTRAINT snapshot_id IF NOT EXISTS FOR (s:Snapshot) REQUIRE s.snapshot_id IS UNIQUE')
    for label in LABELS.values():
        client.run(f'CREATE CONSTRAINT {label.lower()}_gid IF NOT EXISTS FOR (n:{label}) REQUIRE n.gid IS UNIQUE')
    client.run('CREATE INDEX movie_snapshot IF NOT EXISTS FOR (n:Movie) ON (n.snapshot_id)')
    client.run("MERGE (s:Snapshot {snapshot_id:$snapshot_id}) "
               "SET s.manifest_sha256=$digest, s.schema_version=$schema, s.status='loading'",
               {'snapshot_id': snapshot, 'digest': digest, 'schema': manifest['schema_version']})
    try:
        for entity in NODE_ENTITIES:
            source = ({'gid': graph_id(snapshot, row[IDS[entity]]), 'props': row}
                      for row in iter_rows(directory, entity))
            for batch in _batches(source, batch_size):
                client.run(_node_statement(entity), {'rows': batch, 'snapshot_id': snapshot})
        for entity in ('version', 'source_item', 'credit', 'movie_genre', 'review',
                       'source_record', 'lineage_event', 'lineage_link'):
            # Group by edge type within each bounded batch; never load the file as a list.
            for batch in _batches(_edges(directory, entity, snapshot), batch_size):
                groups = {}
                for left, right, relation, a, b, props in batch:
                    groups.setdefault((left, right, relation), []).append(
                        {'a': graph_id(snapshot, a), 'b': graph_id(snapshot, b), 'props': props})
                for (left, right, relation), rows in groups.items():
                    client.run(_edge_statement(left, right, relation), {'rows': rows})
        if verify_counts:
            for entity in NODE_ENTITIES:
                label = LABELS[entity]
                result = client.run(f'MATCH (n:{label} {{snapshot_id:$snapshot_id}}) RETURN count(n) AS count',
                                    {'snapshot_id': snapshot})
                if result[0]['count'] != manifest['counts'][entity]:
                    raise SnapshotError(f'{entity}: imported node count mismatch')
            edge_counts = {
                'credit': ('MATCH (:Person {snapshot_id:$snapshot_id})-[r:ACTED_IN|DIRECTED]->(:Movie) RETURN count(r) AS count',
                           manifest['counts']['credit']),
                'movie_genre': ('MATCH (:Movie {snapshot_id:$snapshot_id})-[r:HAS_GENRE]->(:Genre) RETURN count(r) AS count',
                                manifest['counts']['movie_genre']),
                'lineage_link': ('MATCH (:LineageEvent {snapshot_id:$snapshot_id})-[r:LINEAGE_INPUT|LINEAGE_OUTPUT]->() RETURN count(r) AS count',
                                 manifest['counts']['lineage_link']),
            }
            for entity, (statement, expected) in edge_counts.items():
                if client.run(statement, {'snapshot_id': snapshot})[0]['count'] != expected:
                    raise SnapshotError(f'{entity}: imported relationship count mismatch')
        client.run("MATCH (s:Snapshot {snapshot_id:$snapshot_id}) SET s.status = 'ready'",
                   {'snapshot_id': snapshot})
    except Exception as exc:
        try:
            client.run("MATCH (s:Snapshot {snapshot_id:$snapshot_id}) SET s.status = 'failed'",
                       {'snapshot_id': snapshot})
        except Exception:
            pass  # Preserve the original failure even if the database is unreachable.
        client.report('failed', error=str(exc))
        raise
    client.report('ready', snapshot_id=snapshot)
    return {'snapshot_id': snapshot, 'schema_version': manifest['schema_version'],
            'validation_mode': 'user_attested' if trust_snapshot else 'full',
            'manifest_sha256': digest, 'counts': manifest['counts'], 'status': 'ready'}
