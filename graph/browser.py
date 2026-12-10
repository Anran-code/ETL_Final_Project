"""Read-only provenance detail and a small local HTML browser."""
from __future__ import annotations

import html
import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, quote, unquote, urlparse

from .client import GraphError, Neo4jHTTP


def list_page(client, snapshot_id, kind, page=1, page_size=200):
    if type(page) is not int or page<1 or type(page_size) is not int or not 1<=page_size<=200:
        raise ValueError('invalid page or page size')
    if kind not in ('movies','sources'): raise ValueError('invalid list')
    state=client.run('MATCH (s:Snapshot {snapshot_id:$snapshot_id}) RETURN s.status AS status',
                     {'snapshot_id':snapshot_id})
    if not state or state[0]['status']!='ready': raise ValueError('snapshot not ready')
    sql=('MATCH (m:Movie {snapshot_id:$snapshot_id}) RETURN m.movie_id AS movie_id, '
         'm.canonical_title AS title ORDER BY title, movie_id' if kind=='movies' else
         'MATCH (s:SourceItem {snapshot_id:$snapshot_id}) WHERE s.classification IN ["non_movie","unknown"] '
         'RETURN s.source_item_id AS source_item_id, s.classification AS classification, '
         's.decision_reason AS reason ORDER BY classification, source_item_id')
    rows=client.run(sql+' SKIP $offset LIMIT $row_limit',
                    {'snapshot_id':snapshot_id,'offset':(page-1)*page_size,'row_limit':page_size+1})
    return {'rows':rows[:page_size],'has_next':len(rows)>page_size,'page':page,'page_size':page_size}


def _list_html(result, kind):
    movies=kind=='movies'
    parts=['<meta charset="utf-8"><h1>'+('作品血缘' if movies else '过滤/待判定来源')+'</h1>',
           '<p><a href="/">作品列表</a> · <a href="/sources">过滤/待判定来源</a></p>',
           f'<p>第 {result["page"]} 页，每页最多 {result["page_size"]} 条，本页 {len(result["rows"])} 条；本页条数不是总数。</p><ul>']
    for row in result['rows']:
        key=row['movie_id'] if movies else row['source_item_id']
        label=row['title'] if movies else key+'：'+row['classification']+'；'+row['reason']
        parts.append(f'<li><a href="/{"movie" if movies else "source"}/{quote(key,safe="")}">{html.escape(label)}</a></li>')
    parts.append('</ul><nav>')
    if result['page']>1: parts.append(f'<a href="?page={result["page"]-1}">上一页</a> ')
    if result['has_next']: parts.append(f'<a href="?page={result["page"]+1}">下一页</a>')
    parts.append('</nav>')
    return ''.join(parts)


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
             'table{border-collapse:collapse;width:100%;table-layout:fixed;margin:1rem 0}td,th{border:1px solid #bbb;padding:.5rem}'
             'body,td,th{overflow-wrap:anywhere}'
             'th{background:#eee;text-align:left}code{overflow-wrap:anywhere}</style>',
             f'<h1>{esc(detail["title"])}</h1>',
             '<p>版本条目不一定对应已核实的物理发行版本。来源 URL 不代表页面已成功抓取；请分别核对下方抓取状态和来源证据。</p>',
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
             '<style>body{font:16px system-ui;max-width:1100px;margin:2rem auto;padding:0 1rem;overflow-wrap:anywhere}'
             'table{width:100%;table-layout:fixed;border-collapse:collapse}td,th{padding:.5rem}</style>',
             f'<h1>来源 {esc(detail["source_item_id"])}</h1>',
             '<p>来源 URL 仅表示页面地址，不代表已成功抓取网页。</p>',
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
                requested = parse_qs(path.query).get('snapshot_id', [snapshot_id])
                if requested != [snapshot_id]:
                    self.send_error(409, 'Snapshot mismatch')
                    return
                if path.path in ('/', '/sources'):
                    kind_name = 'movies' if path.path == '/' else 'sources'
                    page = int(parse_qs(path.query).get('page', ['1'])[0])
                    body = _list_html(list_page(client, snapshot_id, kind_name, page), kind_name)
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
            except GraphError:
                self.send_error(503, 'Graph database unavailable')
                return
            if kind.startswith('text/html'):
                body += '<p>快照：' + html.escape(snapshot_id) + '</p>'
            payload = body.encode('utf-8')
            self.send_response(200)
            self.send_header('Content-Type', kind)
            self.send_header('Content-Length', str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)

    with ThreadingHTTPServer((host, port), Handler) as server:
        print(f'Graph lineage browser: http://{host}:{port}/')
        server.serve_forever()
