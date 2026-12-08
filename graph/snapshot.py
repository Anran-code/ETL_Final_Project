"""Validate a published ETL snapshot before importing it into Neo4j."""
from __future__ import annotations

import hashlib
import json
import sqlite3
import tempfile
from collections import Counter
from pathlib import Path

CONTRACT = Path(__file__).resolve().parents[1] / 'contracts' / 'entities.json'
NODE_ENTITIES = ('movie', 'version', 'source_item', 'person', 'genre', 'user',
                 'review', 'source_record', 'lineage_event', 'batch')
ENUMS = {
    ('credit', 'role'): {'actor', 'director'},
    ('source_item', 'classification'): {'movie', 'non_movie', 'unknown'},
    ('source_record', 'final_status'): {'retained', 'non_movie', 'unknown', 'invalid', 'duplicate'},
    ('lineage_link', 'direction'): {'input', 'output'},
    ('lineage_link', 'entity_type'): set(NODE_ENTITIES),
}
REFERENCES = {
    'version': [('movie_id', 'movie')],
    'source_item': [('version_id', 'version')],
    'credit': [('movie_id', 'movie'), ('person_id', 'person')],
    'movie_genre': [('movie_id', 'movie'), ('genre_id', 'genre')],
    'review': [('source_record_id', 'source_record'), ('source_item_id', 'source_item'), ('user_id', 'user')],
    'source_record': [('source_item_id', 'source_item')],
    'lineage_event': [('batch_id', 'batch')],
    'lineage_link': [('event_id', 'lineage_event')],
}


class SnapshotError(ValueError):
    pass


def read_attested_manifest(directory: Path) -> dict:
    """Metadata checks only: caller explicitly attests file content integrity."""
    directory = Path(directory)
    raw = (directory / 'manifest.json').read_bytes()
    manifest = json.loads(raw)
    contract = json.loads(CONTRACT.read_text(encoding='utf-8'))
    if manifest.get('schema_version') != contract['schema_version'] or not manifest.get('snapshot_id'):
        raise SnapshotError('invalid snapshot identity or schema')
    if set(manifest.get('files', {})) != set(contract['entities']):
        raise SnapshotError('manifest entity list differs from contract')
    for entity, meta in manifest['files'].items():
        if meta.get('path') != f'{entity}.jsonl' or not (directory / f'{entity}.jsonl').is_file():
            raise SnapshotError(f'{entity}: missing file or unexpected path')
        count = manifest.get('counts', {}).get(entity)
        if type(count) is not int or count < 0 or count != meta.get('rows'):
            raise SnapshotError(f'{entity}: invalid declared count')
    manifest['_manifest_sha256'] = hashlib.sha256(raw).hexdigest()
    return manifest


def iter_rows(directory: Path, entity: str):
    with (directory / f'{entity}.jsonl').open('r', encoding='utf-8') as stream:
        for line_no, line in enumerate(stream, 1):
            try:
                row = json.loads(line)
            except (json.JSONDecodeError, UnicodeDecodeError) as exc:
                raise SnapshotError(f'{entity}:{line_no}: invalid JSON') from exc
            if not isinstance(row, dict):
                raise SnapshotError(f'{entity}:{line_no}: expected object')
            yield row


def _key(entity: str, values: list) -> str:
    return json.dumps([entity, *values], ensure_ascii=False, separators=(',', ':'))


def _check_type(entity: str, field: str, value, kind: str):
    if value is None and '|null' in kind:
        return
    base = kind.split('|')[0]
    valid = (base == 'string' and isinstance(value, str) or
             base == 'integer' and type(value) is int or
             base == 'number' and type(value) in (int, float) or
             base == 'boolean' and type(value) is bool)
    if not valid:
        raise SnapshotError(f'{entity}.{field}: expected {kind}')
    if (entity, field) in ENUMS and value not in ENUMS[entity, field]:
        raise SnapshotError(f'{entity}.{field}: invalid enum {value!r}')


def validate_snapshot(directory: Path) -> dict:
    directory = Path(directory)
    manifest_path = directory / 'manifest.json'
    try:
        raw_manifest = manifest_path.read_bytes()
        manifest = json.loads(raw_manifest)
        contract = json.loads(CONTRACT.read_text(encoding='utf-8'))
    except (OSError, ValueError) as exc:
        raise SnapshotError(f'cannot read manifest or contract: {exc}') from exc
    if manifest.get('schema_version') != contract['schema_version']:
        raise SnapshotError('unsupported schema_version')
    if not manifest.get('snapshot_id'):
        raise SnapshotError('missing snapshot_id')
    entities = contract['entities']
    if set(manifest.get('files', {})) != set(entities):
        raise SnapshotError('manifest entity list differs from contract')
    status_counts = Counter()
    # Disk-backed key index keeps validation usable with the full snapshot.
    with tempfile.TemporaryDirectory() as tmp:
        db = sqlite3.connect(str(Path(tmp) / 'keys.sqlite'))
        try:
            db.execute('CREATE TABLE keys (k TEXT PRIMARY KEY) WITHOUT ROWID')
            db.execute('CREATE TABLE refs (source TEXT, target TEXT)')
            for entity, definition in entities.items():
                meta = manifest['files'][entity]
                relative = meta.get('path')
                if relative != f'{entity}.jsonl':
                    raise SnapshotError(f'{entity}: unsafe or unexpected path')
                path = directory / relative
                digest = hashlib.sha256()
                try:
                    with path.open('rb') as stream:
                        for block in iter(lambda: stream.read(1024 * 1024), b''):
                            digest.update(block)
                except OSError as exc:
                    raise SnapshotError(f'{entity}: cannot read file') from exc
                if digest.hexdigest() != meta.get('sha256'):
                    raise SnapshotError(f'{entity}: SHA-256 mismatch')
                count = 0
                for row in iter_rows(directory, entity):
                    count += 1
                    for field, kind in definition['fields'].items():
                        if field not in row:
                            raise SnapshotError(f'{entity}:{count}: missing {field}')
                        _check_type(entity, field, row[field], kind)
                    if set(row) != set(definition['fields']):
                        raise SnapshotError(f'{entity}:{count}: unexpected field')
                    key = _key(entity, [row[field] for field in definition['primary_key']])
                    try:
                        db.execute('INSERT INTO keys VALUES (?)', (key,))
                    except sqlite3.IntegrityError as exc:
                        raise SnapshotError(f'{entity}:{count}: duplicate primary key') from exc
                    for field, target in REFERENCES.get(entity, []):
                        if row[field] is not None:
                            db.execute('INSERT INTO refs VALUES (?,?)', (key, _key(target, [row[field]])))
                    if entity == 'lineage_link':
                        db.execute('INSERT INTO refs VALUES (?,?)',
                                   (key, _key(row['entity_type'], [row['entity_id']])))
                    if entity == 'source_record':
                        status_counts[row['final_status']] += 1
                if count != meta.get('rows') or count != manifest.get('counts', {}).get(entity):
                    raise SnapshotError(f'{entity}: row count mismatch')
                db.commit()
            missing = db.execute('SELECT refs.source, refs.target FROM refs LEFT JOIN keys ON refs.target=keys.k '
                                 'WHERE keys.k IS NULL LIMIT 1').fetchone()
            if missing:
                raise SnapshotError(f'missing endpoint: {missing[0]} -> {missing[1]}')
            if dict(status_counts) != manifest.get('final_status_counts'):
                raise SnapshotError('source_record status counts differ from manifest')
        finally:
            db.close()
    manifest['_manifest_sha256'] = hashlib.sha256(raw_manifest).hexdigest()
    return manifest
