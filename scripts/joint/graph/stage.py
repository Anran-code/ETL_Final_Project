"""Convert a fully validated graph snapshot to Neo4j CSV in a fresh directory."""
from collections import Counter
from concurrent.futures import ProcessPoolExecutor
from contextlib import ExitStack
import hashlib
import json
import tempfile
from uuid import uuid4

from graph.importer import IDS, LABELS, _edges, graph_id
from graph.snapshot import CONTRACT, SnapshotError, iter_rows, read_attested_manifest, validate_snapshot


TYPES = {'string': 'string', 'integer': 'long', 'number': 'double', 'boolean': 'boolean'}


def sha256(path):
    digest = hashlib.sha256()
    with path.open('rb') as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b''):
            digest.update(block)
    return digest.hexdigest()


def csv_line(values):
    """Quote all non-null fields, including empty strings (Python 3.10+)."""
    def cell(value):
        if value is None:
            return ''
        if isinstance(value, bool):
            value = str(value).lower()
        return '"' + str(value).replace('"', '""') + '"'

    return ','.join(cell(value) for value in values) + '\n'


def _convert(job):
    source, output, manifest, entity, fields = job
    snapshot = manifest['snapshot_id']
    count = 0
    relations = Counter()
    csv_inputs = []
    with ExitStack() as stack:
        def writer(name, header, kind, label):
            path = output / name
            stream = stack.enter_context(path.open('x', encoding='utf-8', newline='', buffering=2**20))
            stream.write(','.join(header) + '\n')
            csv_inputs.append((kind, label, path))
            return stream.write

        if entity in IDS:
            key = IDS[entity]
            extras = {field: TYPES[type_name.split('|')[0]] for field, type_name in fields.items()
                      if field not in (key, 'snapshot_id')}
            header = [f'{key}:ID({entity})', 'gid:string', 'snapshot_id:string']
            put = writer(f'n_{entity}.csv', header + [f'{k}:{v}' for k, v in extras.items()],
                         'nodes', LABELS[entity])
            for row in iter_rows(source, entity):
                uid = row[key]
                put(csv_line([uid, graph_id(snapshot, uid), snapshot] + [row[k] for k in extras]))
                count += 1

        # Reuse C's endpoint, direction, optional-key and property rules.
        writers = {}
        for left, right, relation, a, b, props in _edges(source, entity, snapshot):
            if left not in LABELS or right not in LABELS or set(props) - {'is_lead'}:
                raise SnapshotError('Unsupported graph edge')
            edge = left, right, relation
            if edge not in writers:
                fields = [f':START_ID({left})', f':END_ID({right})']
                if 'is_lead' in props:
                    fields.append('is_lead:boolean')
                writers[edge] = writer(f'r_{relation}_{left}_{right}.csv', fields, 'relationships', relation)
            writers[edge](csv_line([a, b] + ([props['is_lead']] if 'is_lead' in props else [])))
            relations[relation] += 1
            if entity not in IDS:
                count += 1

    meta = manifest['files'][entity]
    if count != manifest['counts'][entity] or sha256(source / meta['path']) != meta['sha256']:
        raise SnapshotError(f'{entity}: input changed during conversion')
    return csv_inputs, relations


def stage(source, expected_manifest, work, workers):
    manifest_file = source / 'manifest.json'
    if manifest_file.read_bytes() != expected_manifest.read_bytes():
        raise SnapshotError('Frozen manifest differs from source')
    read_attested_manifest(source)  # Reject unexpected paths or a different entity set.
    if work == source or source in work.parents:
        raise ValueError('Keep the work directory outside the source')
    # Use the selected large drive for the validator's SQLite key and reference index.
    work.mkdir(parents=True, exist_ok=False)
    original = tempfile.tempdir
    try:
        tempfile.tempdir = str(work)
        manifest = validate_snapshot(source)
    finally:
        tempfile.tempdir = original
    if sha256(expected_manifest) != manifest['_manifest_sha256']:
        raise SnapshotError('Manifest changed during validation')
    output = work / 'csv'
    output.mkdir()
    definitions = json.loads(CONTRACT.read_text(encoding='utf-8'))['entities']
    order = sorted(definitions, key=lambda key: -manifest['counts'][key])
    jobs = [(source, output, manifest, key, definitions[key]['fields']) for key in order]
    inputs = []
    expected = Counter()
    with ProcessPoolExecutor(max_workers=workers) as pool:
        for files, relations in pool.map(_convert, jobs):
            inputs.extend(files)
            expected.update(relations)
    if sha256(manifest_file) != manifest['_manifest_sha256']:
        raise SnapshotError('Source manifest changed')
    # A one-use marker prevents publishing a different database listening on the chosen port.
    marker = uuid4().hex
    state = output / 'snapshot.csv'
    with state.open('x', encoding='utf-8', newline='') as stream:
        stream.write('snapshot_id,schema_version,manifest_sha256,status,load_id\n')
        stream.write(csv_line([manifest['snapshot_id'], manifest['schema_version'],
                               manifest['_manifest_sha256'], 'loading', marker]))
    inputs.append(('nodes', 'Snapshot', state))
    return inputs, dict(load_id=marker, snapshot_id=manifest['snapshot_id'],
                        schema_version=manifest['schema_version'], manifest_sha256=manifest['_manifest_sha256'],
                        counts=manifest['counts'], relations=dict(expected))
