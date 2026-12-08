"""Read-only provenance detail and a small local HTML browser."""
from __future__ import annotations

import html
import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, quote, unquote, urlparse

from .client import Neo4jHTTP


def movie_detail(client, snapshot_id: str, movie_id: str) -> dict:
    status = client.run('MATCH (s:Snapshot {snapshot_id:$snapshot_id}) RETURN s.status AS status',
                        {'snapshot_id': snapshot_id})
    if not status or status[0]['status'] != 'ready':
        raise ValueError('snapshot not ready')
    movies = client.run('MATCH (m:Movie {snapshot_id:$snapshot_id, movie_id:$movie_id}) '
                        'RETURN m.movie_id AS movie_id, m.canonical_title AS title, '
                        'm.evidence_ref AS evidence_ref',
                        {'snapshot_id': snapshot_id, 'movie_id': movie_id})
    if not movies:
        raise ValueError('movie not found')
    rows = client.run('''
MATCH (m:Movie {snapshot_id:$snapshot_id, movie_id:$movie_id})<-[:VERSION_OF]-(v:Version)<-[:SOURCE_OF]-(s:SourceItem)
OPTIONAL MATCH (e:LineageEvent)-[:LINEAGE_INPUT]->(s)
OPTIONAL MATCH (ev:LineageEvent)-[:LINEAGE_INPUT]->(v)
WHERE ev.operation = 'version_to_movie' AND (ev)-[:LINEAGE_OUTPUT]->(m)
OPTIONAL MATCH (r:SourceRecord)-[:RECORD_OF]->(s)
RETURN v.version_id AS version_id, s.source_item_id AS source_item_id,
       s.source_url AS source_url, s.fetched_at AS fetched_at,
       s.classification AS classification, s.decision_reason AS decision_reason,
       e.event_id AS event_id, e.operation AS operation,
       e.rule_version AS rule_version, e.reason AS reason,
       ev.event_id AS version_event_id, ev.operation AS version_operation,
       ev.rule_version AS version_rule_version, ev.reason AS version_reason,
       r.source_record_id AS source_record_id, r.input_file_id AS input_file_id,
       r.record_locator AS record_locator, r.final_status AS final_status
ORDER BY version_id, source_item_id, event_id, source_record_id''',
                      {'snapshot_id': snapshot_id, 'movie_id': movie_id})
    sources = {}
    for row in rows:
        key = row['source_item_id']
        source = sources.setdefault(key, {'version_id': row['version_id'], 'source_item_id': key,
                                          'source_url': row['source_url'],
                                          'fetched': row['fetched_at'] is not None,
                                          'fetched_at': row['fetched_at'],
                                          'classification': row['classification'],
                                          'decision_reason': row['decision_reason'],
                                          'events': [], 'records': []})
        if row['event_id'] and not any(e['event_id'] == row['event_id'] for e in source['events']):
            source['events'].append({k: row[k] for k in ('event_id', 'operation', 'rule_version', 'reason')})
        if row.get('version_event_id') and not any(e['event_id'] == row['version_event_id'] for e in source['events']):
            source['events'].append({'event_id': row['version_event_id'],
                                     'operation': row['version_operation'],
                                     'rule_version': row['version_rule_version'],
                                     'reason': row['version_reason']})
        if row['source_record_id'] and not any(r['source_record_id'] == row['source_record_id'] for r in source['records']):
            source['records'].append({k: row[k] for k in ('source_record_id', 'input_file_id',
                                                          'record_locator', 'final_status')})
    return {**movies[0], 'snapshot_id': snapshot_id, 'sources': list(sources.values())}


def source_detail(client, snapshot_id: str, source_item_id: str) -> dict:
    status = client.run('MATCH (s:Snapshot {snapshot_id:$snapshot_id}) RETURN s.status AS status',
                        {'snapshot_id': snapshot_id})
    if not status or status[0]['status'] != 'ready':
        raise ValueError('snapshot not ready')
    rows = client.run('''
MATCH (s:SourceItem {snapshot_id:$snapshot_id, source_item_id:$source_item_id})
OPTIONAL MATCH (e:LineageEvent)-[:LINEAGE_INPUT]->(s)
OPTIONAL MATCH (r:SourceRecord)-[:RECORD_OF]->(s)
RETURN s.source_item_id AS source_item_id, s.classification AS classification,
       s.decision_reason AS decision_reason, s.source_url AS source_url,
       e.event_id AS event_id, e.operation AS operation, e.rule_version AS rule_version,
       e.reason AS reason, r.source_record_id AS source_record_id,
       r.input_file_id AS input_file_id, r.record_locator AS record_locator,
       r.final_status AS final_status
ORDER BY event_id, source_record_id''',
                      {'snapshot_id': snapshot_id, 'source_item_id': source_item_id})
    if not rows:
        raise ValueError('source not found')
    result = {k: rows[0][k] for k in ('source_item_id', 'classification',
                                      'decision_reason', 'source_url')}
    result.update(snapshot_id=snapshot_id, events=[], records=[])
    for row in rows:
        if row['event_id'] and not any(event['event_id'] == row['event_id'] for event in result['events']):
            result['events'].append({k: row[k] for k in ('event_id', 'operation', 'rule_version', 'reason')})
        if row['source_record_id'] and not any(record['source_record_id'] == row['source_record_id']
                                               for record in result['records']):
            result['records'].append({k: row[k] for k in ('source_record_id', 'input_file_id',
                                                          'record_locator', 'final_status')})
    return result


def _page(detail):
    esc = lambda value: html.escape(str(value if value is not None else ''))
    parts = ['<!doctype html><html lang="zh"><meta charset="utf-8"><title>作品血缘</title>',
             '<style>body{font:16px system-ui;max-width:1100px;margin:2rem auto;padding:0 1rem}'
             'table{border-collapse:collapse;width:100%;margin:1rem 0}td,th{border:1px solid #bbb;padding:.5rem}'
             'th{background:#eee;text-align:left}code{overflow-wrap:anywhere}</style>',
             f'<h1>{esc(detail["title"])}</h1>',
             f'<p>作品 ID：<code>{esc(detail["movie_id"])}</code>；证据：{esc(detail["evidence_ref"])}</p>']
    for source in detail['sources']:
        parts.append(f'<h2>版本 {esc(source["version_id"])} · 来源 {esc(source["source_item_id"])}</h2>')
        parts.append(f'<p>分类：{esc(source["classification"])}；依据：{esc(source["decision_reason"])}；'
                     f'URL：{esc(source["source_url"])}；已抓取：{"是" if source["fetched"] else "否"}</p>')
        parts.append(f'<p><a href="/source/{quote(source["source_item_id"])}">查看来源及过滤记录</a></p>')
        parts.append('<table><tr><th>事件</th><th>操作</th><th>规则版本</th><th>原因</th></tr>')
        for event in source['events']:
            parts.append('<tr>' + ''.join(f'<td>{esc(event[k])}</td>' for k in
                                         ('event_id', 'operation', 'rule_version', 'reason')) + '</tr>')
        parts.append('</table><table><tr><th>原始记录</th><th>输入文件标识</th><th>定位</th><th>状态</th></tr>')
        for record in source['records']:
            parts.append('<tr>' + ''.join(f'<td>{esc(record[k])}</td>' for k in
                                         ('source_record_id', 'input_file_id', 'record_locator', 'final_status')) + '</tr>')
        parts.append('</table>')
    parts.append('</html>')
    return ''.join(parts)


def _source_page(detail):
    esc = lambda value: html.escape(str(value if value is not None else ''))
    parts = ['<!doctype html><html lang="zh"><meta charset="utf-8"><title>来源证据</title>',
             f'<h1>来源 {esc(detail["source_item_id"])}</h1>',
             f'<p>分类：{esc(detail["classification"])}；依据：{esc(detail["decision_reason"])}；'
             f'URL：{esc(detail["source_url"])}</p>',
             '<h2>处理事件</h2><table border="1"><tr><th>事件</th><th>操作</th><th>规则</th><th>原因</th></tr>']
    for event in detail['events']:
        parts.append('<tr>' + ''.join(f'<td>{esc(event[k])}</td>' for k in
                                     ('event_id', 'operation', 'rule_version', 'reason')) + '</tr>')
    parts.append('</table><h2>原始记录</h2><table border="1"><tr><th>记录</th><th>输入文件</th><th>定位</th><th>最终状态</th></tr>')
    for record in detail['records']:
        parts.append('<tr>' + ''.join(f'<td>{esc(record[k])}</td>' for k in
                                     ('source_record_id', 'input_file_id', 'record_locator', 'final_status')) + '</tr>')
    parts.append('</table></html>')
    return ''.join(parts)


def serve(snapshot_id: str, host='127.0.0.1', port=8765):
    client = Neo4jHTTP()

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            path = urlparse(self.path)
            try:
                if path.path == '/':
                    rows = client.run('MATCH (m:Movie {snapshot_id:$snapshot_id}) '
                                      'RETURN m.movie_id AS movie_id, m.canonical_title AS title '
                                      'ORDER BY title LIMIT 200', {'snapshot_id': snapshot_id})
                    body = '<meta charset="utf-8"><h1>作品血缘</h1><p><a href="/sources">查看过滤/待判定来源</a></p><ul>' + ''.join(
                        f'<li><a href="/movie/{quote(row["movie_id"])}">{html.escape(row["title"])}</a></li>'
                        for row in rows) + '</ul>'
                    kind = 'text/html; charset=utf-8'
                elif path.path == '/sources':
                    rows = client.run('MATCH (s:SourceItem {snapshot_id:$snapshot_id}) '
                                      'WHERE s.classification IN ["non_movie","unknown"] '
                                      'RETURN s.source_item_id AS source_item_id, '
                                      's.classification AS classification, s.decision_reason AS reason '
                                      'ORDER BY classification, source_item_id LIMIT 200',
                                      {'snapshot_id': snapshot_id})
                    body = '<meta charset="utf-8"><h1>过滤/待判定来源（前 200 条）</h1><ul>' + ''.join(
                        f'<li><a href="/source/{quote(row["source_item_id"])}">'
                        f'{html.escape(row["source_item_id"])}</a>：'
                        f'{html.escape(row["classification"])}；{html.escape(row["reason"])}</li>'
                        for row in rows) + '</ul>'
                    kind = 'text/html; charset=utf-8'
                elif path.path.startswith('/movie/') or path.path.startswith('/api/movie/'):
                    movie_id = unquote(path.path.rsplit('/', 1)[-1])
                    detail = movie_detail(client, snapshot_id, movie_id)
                    if path.path.startswith('/api/'):
                        body = json.dumps(detail, ensure_ascii=False)
                        kind = 'application/json; charset=utf-8'
                    else:
                        body = _page(detail)
                        kind = 'text/html; charset=utf-8'
                elif path.path.startswith('/source/') or path.path.startswith('/api/source/'):
                    source_id = unquote(path.path.rsplit('/', 1)[-1])
                    detail = source_detail(client, snapshot_id, source_id)
                    if path.path.startswith('/api/'):
                        body = json.dumps(detail, ensure_ascii=False)
                        kind = 'application/json; charset=utf-8'
                    else:
                        body = _source_page(detail)
                        kind = 'text/html; charset=utf-8'
                else:
                    self.send_error(404)
                    return
            except ValueError as exc:
                self.send_error(404, str(exc))
                return
            payload = body.encode('utf-8')
            self.send_response(200)
            self.send_header('Content-Type', kind)
            self.send_header('Content-Length', str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)

    with ThreadingHTTPServer((host, port), Handler) as server:
        print(f'Graph lineage browser: http://{host}:{port}/')
        server.serve_forever()
