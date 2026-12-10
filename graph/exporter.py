"""Local JSONL export; separate from the shared bounded execute interface."""
import hashlib
import json
import shutil
from pathlib import Path
from .adapter import _validate
from .coverage import COVERAGE


def export_query(client, query_id, params, snapshot_id, output, page_size=1000, all_combinations=False):
    if type(page_size) is not int or not 1 <= page_size <= 1000:
        raise ValueError('page_size must be 1..1000')
    definition, values = _validate(query_id, params, snapshot_id, page_size)
    if all_combinations and 'top_k' not in values:
        raise ValueError('all-combinations applies only to ranked combination queries')
    output=Path(output)
    partial=Path(str(output)+'.partial')
    manifest=Path(str(output)+'.manifest.json')
    if any(p.exists() for p in (output,partial,manifest)):
        raise FileExistsError('output or associated export files already exist')
    output.parent.mkdir(parents=True,exist_ok=True)
    receipt={'status':'running','query_id':query_id,'snapshot_id':snapshot_id,
             'schema_version':'v1.1','parameters':values,'columns':list(definition.columns),
             'scope':'all_combinations' if all_combinations else 'query_parameters',
             'row_count':0,'coverage':{}}
    def save(): manifest.write_text(json.dumps(receipt,ensure_ascii=False,indent=2),encoding='utf-8')
    def check_ready():
        rows=client.run('MATCH (s:Snapshot {snapshot_id:$snapshot_id}) RETURN s.status AS status',
                        {'snapshot_id':snapshot_id})
        if not rows or rows[0]['status']!='ready': raise ValueError('snapshot not ready')
    published=False
    try:
        save(); check_ready()
        cap=None if all_combinations else values.get('top_k')
        with partial.open('x',encoding='utf-8',newline='\n') as stream:
            while cap is None or receipt['row_count']<cap:
                size=page_size if cap is None else min(page_size,cap-receipt['row_count'])
                page=client.run(definition.cypher+'\nSKIP $offset LIMIT $row_limit',
                    {**values,'snapshot_id':snapshot_id,'offset':receipt['row_count'],'row_limit':size})
                for row in page:
                    stream.write(json.dumps({c:row.get(c) for c in definition.columns},ensure_ascii=False)+'\n')
                receipt['row_count']+=len(page)
                save()
                if len(page)<size: break
        check_ready()
        if query_id in COVERAGE:
            receipt['coverage']=client.run(COVERAGE[query_id],{**values,'snapshot_id':snapshot_id})[0]
        with partial.open('rb') as source, output.open('xb') as target:
            published=True
            shutil.copyfileobj(source,target)
        digest=hashlib.sha256()
        with output.open('rb') as stream:
            for block in iter(lambda:stream.read(1024*1024),b''): digest.update(block)
        receipt.update(status='complete',sha256=digest.hexdigest())
        save()
        partial.unlink()
        return receipt
    except Exception as exc:
        if published: output.unlink(missing_ok=True)
        receipt.update(status='failed',error=type(exc).__name__)
        save()
        raise
