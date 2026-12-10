import json, sys, time, statistics
from pathlib import Path
from collections import defaultdict, Counter
from itertools import combinations
root=Path(__file__).resolve().parents[2]
sys.path.insert(0,str(root))
from graph.client import Neo4jHTTP
from graph.queries import QUERIES
src=root/'ETL正式数据交接-snap-full-v4/data/snapshots/snap-full-v4'
ev=root/'docs/evidence'
def rows(name):
    with (src/(name+'.jsonl')).open(encoding='utf-8') as f:
        for line in f: yield json.loads(line)
def save(name,value): (ev/name).write_text(json.dumps(value,ensure_ascii=False,indent=2),encoding='utf-8')
saved=json.loads((ev/'member-c-full-queries.json').read_text(encoding='utf-8'))
cast=defaultdict(set)
for r in rows('credit'):
    if r['role']=='actor': cast[r['movie_id']].add(r['person_id'])
pairs=Counter()
for actors in cast.values(): pairs.update(combinations(sorted(actors),2))
expected=sorted([[a,b,n] for (a,b),n in pairs.items() if n>=2],key=lambda r:(-r[2],r[0],r[1]))[:20]
movies={r['movie_id']:r for r in rows('movie')}
versions={r['version_id']:r['movie_id'] for r in rows('version')}
series=saved['Q18']['parameters']['series_id']
ids={k for k,v in movies.items() if v['series_id']==series}
counts={m:[0,0,0,0] for m in ids}
for m in versions.values():
    if m in counts: counts[m][0]+=1
for r in rows('source_item'):
    m=versions.get(r['version_id'])
    if m in counts:
        counts[m][1]+=1; counts[m][2]+=bool(r['source_url']); counts[m][3]+=bool(r['fetched_at'])
q19=sorted([[m,*c] for m,c in counts.items()])
audit={'method':'Independent JSONL aggregation; not another database engine',
       'q11_top20_match':expected==saved['Q11']['result']['rows'],
       'q11_expected':expected,'q19_match':q19==saved['Q19']['result']['rows'],'q19_expected':q19,
       'query_summary':{k:{x:v['result'][x] for x in ('status','row_count','truncated','execution_ms')} for k,v in saved.items()}}
save('member-c-independent-review.json',audit)
client=Neo4jHTTP(timeout=120)
params={'snapshot_id':'snap-full-v4','min_movies':2,'row_limit':21}
current=QUERIES['Q11'].cypher+'\nLIMIT $row_limit'
baseline=current.replace('MATCH (m:Movie {snapshot_id:$snapshot_id})<-[:ACTED_IN]-(a:Person)',
                         'MATCH (a:Person {snapshot_id:$snapshot_id})-[:ACTED_IN]->(m:Movie)')
records={name:{'cypher':q,'execution_ms':[]} for name,q in [('baseline',baseline),('indexed',current)]}
reference=None
for name,data in records.items(): client.run(data['cypher'],params)
for repeat in range(5):
    for name in (['baseline','indexed'] if repeat%2==0 else ['indexed','baseline']):
        data=records[name]; start=time.perf_counter(); result=client.run(data['cypher'],params)
        data['execution_ms'].append(round((time.perf_counter()-start)*1000,3))
        if reference is None: reference=result
        if result!=reference: raise RuntimeError('Q11 variants differ')
for data in records.values():
    client.run('EXPLAIN '+data['cypher'],params); data['plan']=client.last_plan
    data['median_ms']=statistics.median(data['execution_ms'])
save('member-c-q11-comparison.json',{'snapshot_id':'snap-full-v4','parameters':params,
    'method':'one warmup each, five interleaved trials each; client elapsed; 21 rows to verify top20 truncation',
    'results_equal':True,'variants':records})
print('independent checks:',audit['q11_top20_match'],audit['q19_match'],flush=True)
print('benchmark medians:',{k:v['median_ms'] for k,v in records.items()},flush=True)
