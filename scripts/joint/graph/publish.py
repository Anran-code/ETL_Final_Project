"""Publish an offline import only after the isolated database and all counts match."""
import argparse
import json
from pathlib import Path

from graph.client import Neo4jHTTP
from graph.importer import IDS, LABELS, graph_id
from graph.snapshot import SnapshotError, read_attested_manifest

from .load import now
from .stage import sha256


def publish(client, work, source):
    meta = json.loads((work / 'import.json').read_text(encoding='utf-8'))
    manifest = read_attested_manifest(source)
    sid = manifest['snapshot_id']
    digest = manifest['_manifest_sha256']
    if (meta['snapshot_id'], meta['manifest_sha256'], meta['schema_version'], meta['counts']) != (
            sid, digest, manifest['schema_version'], manifest['counts']):
        raise SnapshotError('The import metadata and source manifest differ')
    if (work / 'ready.json').exists():
        raise FileExistsError('An acceptance receipt already exists')
    marker = {k: meta[k] for k in ('load_id', 'snapshot_id', 'schema_version', 'manifest_sha256')}
    marker['status'] = 'loading'
    if client.run('MATCH (s:Snapshot) RETURN properties(s) AS props') != [{'props': marker}]:
        raise SnapshotError('Expected only the unaccepted snapshot from this work directory')
    for e, info in manifest['files'].items():
        if sha256(source / info['path']) != info['sha256']:
            raise SnapshotError(f'{e}: changed source file')

    def count(pattern):
        return client.run(f'MATCH {pattern} RETURN count(*) AS n')[0]['n']

    counts = {entity: count(f'(n:{label})') for entity, label in LABELS.items()}
    if count('(n)') != sum(counts.values()) + 1:
        raise SnapshotError('Unexpected total node count')
    relations = {}
    for rel, wanted in meta['relations'].items():
        if not rel.isascii() or not rel.replace('_', '').isalpha():
            raise SnapshotError('Invalid relationship type')
        relations[rel] = count(f'()-[r:{rel}]->()')
        if relations[rel] != wanted:
            raise SnapshotError(f'{rel}: incorrect relationship count')
    if count('()-[r]->()') != sum(relations.values()):
        raise SnapshotError('Unexpected total relationship count')
    counts.update(credit=relations.get('ACTED_IN', 0) + relations.get('DIRECTED', 0),
                  movie_genre=relations.get('HAS_GENRE', 0),
                  lineage_link=relations.get('LINEAGE_INPUT', 0) + relations.get('LINEAGE_OUTPUT', 0))
    if counts != manifest['counts']:
        raise SnapshotError('Entity counts differ from manifest')

    client.run('CREATE CONSTRAINT snapshot_id IF NOT EXISTS FOR (s:Snapshot) REQUIRE s.snapshot_id IS UNIQUE')
    client.run('CREATE INDEX movie_snapshot IF NOT EXISTS FOR (n:Movie) ON (n.snapshot_id)')
    sample_checks = []
    for e, label in LABELS.items():
        client.run(f'CREATE CONSTRAINT {label.lower()}_gid IF NOT EXISTS FOR (n:{label}) REQUIRE n.gid IS UNIQUE')
        if not counts[e]:
            continue
        file = source / manifest['files'][e]['path']
        with file.open('rb') as f:
            row = json.loads(f.readline())
        uid = graph_id(sid, row[IDS[e]])
        expected = {k: v for k, v in row.items() if v is not None}
        expected.update(gid=uid, snapshot_id=sid)
        props = client.run(f'MATCH (n:{label} {{gid:$id}}) RETURN properties(n) AS props', {'id': uid})
        if props != [{'props': expected}]:
            raise SnapshotError(f'{e}: sample property mismatch')
        sample_checks.append(e)
    client.run('CALL db.awaitIndexes(600)')
    indexes = client.run('SHOW INDEXES YIELD name,state,type RETURN name,state,type ORDER BY name')
    if any(x['state'] != 'ONLINE' for x in indexes):
        raise SnapshotError('Some indexes are not online')
    result = client.run("MATCH (s:Snapshot) WHERE properties(s)=$marker "
                        "SET s.status='ready' REMOVE s.load_id RETURN s.snapshot_id AS id", {'marker': marker})
    if result != [{'id': sid}]:
        raise SnapshotError('Load marker changed during publication')
    receipt = dict(snapshot_id=sid, schema_version=manifest['schema_version'], manifest_sha256=digest,
                   counts=counts, relations=relations, sample_labels=sample_checks, indexes=indexes,
                   status='ready', started_at=meta['started_at'], imported_at=meta['imported_at'], finished_at=now())
    with (work / 'ready.json').open('x', encoding='utf-8') as out:
        json.dump(receipt, out, ensure_ascii=False, indent=2)
        out.write('\n')
    return receipt


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--work', type=Path, required=True)
    p.add_argument('--source', type=Path, required=True)
    args = p.parse_args()
    meta = json.loads((args.work / 'import.json').read_text(encoding='utf-8'))
    port = int(meta['port'])
    client = Neo4jHTTP(url=f'http://127.0.0.1:{port}', user='neo4j', timeout=1200)
    receipt = publish(client, args.work, args.source)
    print(receipt['snapshot_id'], receipt['status'], receipt['finished_at'])


if __name__ == '__main__':
    main()
