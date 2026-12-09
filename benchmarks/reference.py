"""Independent Python answers from frozen JSONL; no database, SQL or adapter imports.

Small dimensions and movie-level review aggregates stay in memory. Raw records and
lineage files are streamed, including byte hashes and row counts. Answers are local
data artifacts, not replacement results used by the application.
"""
import argparse
import hashlib
import json
from collections import Counter, defaultdict
from datetime import datetime, timezone
from itertools import combinations
from pathlib import Path
from time import perf_counter

from contracts.queries import QUERIES, validate_params
from contracts.dates import calendar_date


def real_requests():
    params = [{}, {}, {}, {}, {"title": "Harry Potter"}, {"director_id": "nm0001060"},
              {"actor_id": "nm0705356"}, {"actor_id": "nm0705356"}, {}, {},
              {"min_movies": 2, "top_k": 20}, {"min_movies": 2, "top_k": 20}, {},
              {"genre_id": "adventure", "top_k": 20}, {"genre_id": "adventure", "top_k": 20},
              {"year_start": 2000, "year_end": 2012, "genre_id": "adventure", "director_id": "nm0001060", "actor_id": "nm0705356", "min_score": 3},
              {}, {"series_id": "harry_potter"}, {"series_id": "harry_potter"}, {"movie_id": "tt0241527"}]
    return [dict(query_id=f"Q{i:02}", params=p) for i, p in enumerate(params, 1)]


class Reference:
    def __init__(self, source, requests):
        self.source = Path(source)
        self.manifest_raw = (self.source / 'manifest.json').read_bytes()
        self.manifest = json.loads(self.manifest_raw)
        self.checked = {}
        self.movies = {r['movie_id']: r for r in self.rows('movie')}
        self.versions = {r['version_id']: r for r in self.rows('version')}
        self.sources = {r['source_item_id']: r for r in self.rows('source_item')}
        self.credits = list(self.rows('credit'))
        self.genres = defaultdict(set)
        for r in self.rows('movie_genre'):
            self.genres[r['movie_id']].add(r['genre_id'])
        self.actors, self.directors = defaultdict(set), defaultdict(set)
        for r in self.credits:
            (self.actors if r['role'] == 'actor' else self.directors)[r['movie_id']].add(r['person_id'])
        self.score_sum, self.review_count, self.positive = Counter(), Counter(), Counter()
        for r in self.rows('review'):
            mid = self.versions[self.sources[r['source_item_id']]['version_id']]['movie_id']
            self.score_sum[mid] += r['score']
            self.review_count[mid] += 1
            self.positive[mid] += int(r['score'] >= 4)
        self.raw_classes = Counter()
        for r in self.rows('source_record'):
            if r['source_item_id'] in self.sources:
                self.raw_classes[self.sources[r['source_item_id']]['classification']] += 1
        self.events = {}
        self.links_in, self.links_out = defaultdict(set), defaultdict(set)
        targets = {r['params']['movie_id'] for r in requests if r['query_id'] == 'Q20'}
        if targets:
            # Keep source-to-version events only, not millions of record decisions.
            for r in self.rows('lineage_event'):
                if r['operation'] == 'source_to_version':
                    self.events[r['event_id']] = r
            target_versions = {v for v, r in self.versions.items() if r['movie_id'] in targets}
            for r in self.rows('lineage_link'):
                eid = r['event_id']
                if eid not in self.events:
                    continue
                if r['direction'] == 'input' and r['entity_type'] == 'source_item':
                    self.links_in[eid].add(r['entity_id'])
                elif r['direction'] == 'output' and r['entity_type'] == 'version' and r['entity_id'] in target_versions:
                    self.links_out[eid].add(r['entity_id'])

    def rows(self, entity):
        info = self.manifest['files'][entity]
        if info['path'] != f'{entity}.jsonl':
            raise ValueError('Noncanonical source path')
        digest, count = hashlib.sha256(), 0
        with (self.source / info['path']).open('rb') as stream:
            for raw in stream:
                digest.update(raw)
                count += 1
                yield json.loads(raw)
        if count != info['rows'] or digest.hexdigest() != info['sha256']:
            raise ValueError(f'{entity}: source integrity mismatch')
        self.checked[entity] = dict(rows=count, sha256=digest.hexdigest())

    def answer(self, request):
        qid, params = request['query_id'], request['params']
        p = validate_params(qid, params, self.manifest['snapshot_id'])
        rows, coverage = [], {}
        movies = sorted(self.movies.items())
        if qid in ('Q01', 'Q02', 'Q03', 'Q04'):
            totals = Counter()
            for mid, m in movies:
                year = m['release_year']
                if qid == 'Q01':
                    if year is not None and (p['year_start'] is None or year >= p['year_start']) and (p['year_end'] is None or year < p['year_end']):
                        totals[(year,)] += 1
                elif qid in ('Q02', 'Q03'):
                    if p['year'] is not None and p['year'] != year:
                        continue
                    if m['release_date'] is None or m['release_precision'] not in ('day', 'month'):
                        coverage['excluded_insufficient_date_precision'] = coverage.get('excluded_insufficient_date_precision', 0) + 1
                    else:
                        month = calendar_date(m['release_date']).month
                        totals[(year, month if qid == 'Q02' else (month - 1) // 3 + 1)] += 1
                else:
                    instant = datetime.fromisoformat(m['first_seen_at'].replace('Z', '+00:00')).astimezone(timezone.utc)
                    if p['start'] is not None and instant < datetime.fromisoformat(p['start']):
                        continue
                    if p['end'] is not None and instant >= datetime.fromisoformat(p['end']):
                        continue
                    weekday = instant.isoweekday()
                    if p['weekday'] is None or weekday == p['weekday']:
                        totals[(weekday,)] += 1
            rows = [[*key, value] for key, value in sorted(totals.items())]
            if qid == 'Q01':
                coverage = dict(excluded_unknown_year=sum(m['release_year'] is None for m in self.movies.values()))
            elif qid in ('Q02', 'Q03'):
                coverage.setdefault('excluded_insufficient_date_precision', 0)
        elif qid == 'Q05':
            counts = Counter(v['movie_id'] for v in self.versions.values())
            rows = [[mid, m['canonical_title'], counts[mid]] for mid, m in movies if p['title'].lower() in m['canonical_title'].lower()]
        elif qid in ('Q06', 'Q07', 'Q08'):
            pid = p['director_id'] if qid == 'Q06' else p['actor_id']
            credits = [c for c in self.credits if c['person_id'] == pid and c['role'] == ('director' if qid == 'Q06' else 'actor')]
            rows = [[pid, sum(c['is_lead'] is True for c in credits) if qid == 'Q07' else len(credits)]]
            if qid == 'Q07':
                coverage = dict(unknown_lead_status=sum(c['is_lead'] is None for c in credits))
        elif qid in ('Q09', 'Q10'):
            for mid in sorted(self.review_count):
                count = self.review_count[mid]
                if qid == 'Q09' and self.score_sum[mid] / count > p['min_score']:
                    rows.append([mid, self.score_sum[mid] / count, count])
                elif qid == 'Q10' and self.positive[mid] >= p['min_positive_count']:
                    rows.append([mid, self.positive[mid]])
            if qid == 'Q09':
                coverage = dict(excluded_movies_without_reviews=len(self.movies.keys() - self.review_count.keys()))
        elif qid in ('Q11', 'Q12', 'Q14', 'Q15'):
            totals = Counter()
            for mid, actors in self.actors.items():
                if qid in ('Q14', 'Q15') and p['genre_id'] not in self.genres[mid]:
                    continue
                if qid == 'Q12':
                    keys = ((d, a) for d in self.directors[mid] for a in actors if d != a)
                else:
                    keys = combinations(sorted(actors), 3 if qid == 'Q15' else 2)
                for key in keys:
                    totals[key] += 1 if qid in ('Q11', 'Q12') else self.review_count[mid]
            rows = [[*k, v] for k, v in sorted(totals.items(), key=lambda item: (-item[1], item[0]))
                    if v >= p.get('min_movies', 0)][:p['top_k']]
        elif qid == 'Q13':
            totals = Counter(g for groups in self.genres.values() for g in groups if p['genre_id'] is None or g == p['genre_id'])
            rows = [[g, count] for g, count in sorted(totals.items())]
        elif qid == 'Q16':
            for mid, m in movies:
                year = m['release_year']
                count = self.review_count[mid]
                average = self.score_sum[mid] / count if count else None
                if p['year_start'] is not None and (year is None or year < p['year_start']):
                    continue
                if p['year_end'] is not None and (year is None or year >= p['year_end']):
                    continue
                if p['genre_id'] is not None and p['genre_id'] not in self.genres[mid]:
                    continue
                if p['director_id'] is not None and p['director_id'] not in self.directors[mid]:
                    continue
                if p['actor_id'] is not None and p['actor_id'] not in self.actors[mid]:
                    continue
                if p['min_score'] is not None and (average is None or average <= p['min_score']):
                    continue
                rows.append([mid, m['canonical_title'], average, count])
        elif qid == 'Q17':
            classes = Counter(s['classification'] for s in self.sources.values())
            rows = [[classes['non_movie'], self.raw_classes['non_movie'], classes['unknown'], self.raw_classes['unknown']]]
        elif qid == 'Q18':
            rows = [[mid, m['canonical_title'], m['evidence_ref']] for mid, m in movies if m['series_id'] == p['series_id']]
        elif qid == 'Q19':
            counts = defaultdict(lambda: [0, 0, 0])
            for v in self.versions.values():
                counts[v['movie_id']][0] += 1
            for s in self.sources.values():
                if s['version_id'] in self.versions:
                    mid = self.versions[s['version_id']]['movie_id']
                    counts[mid][1] += 1
                    counts[mid][2] += int(s['fetched_at'] is not None)
            rows = [[mid, *counts[mid]] for mid, m in movies if m['series_id'] == p['series_id']]
        elif qid == 'Q20':
            for eid, vids in self.links_out.items():
                e = self.events[eid]
                for vid in vids:
                    if self.versions[vid]['movie_id'] != p['movie_id']:
                        continue
                    for sid in self.links_in[eid]:
                        s = self.sources[sid]
                        if s['version_id'] == vid:
                            rows.append([p['movie_id'], vid, sid, s['source_url'], eid, e['rule_version'], e['reason']])
            rows.sort(key=lambda r: (r[1], r[2], r[4]))
        else:
            raise ValueError('Unknown query')
        return dict(query_id=qid, params=params, columns=QUERIES[qid]['columns'], rows=rows, coverage=coverage)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--source', required=True, type=Path)
    parser.add_argument('--requests', type=Path, help='cases or request list; only IDs and parameters are read')
    parser.add_argument('--output', required=True, type=Path)
    parser.add_argument('--receipt', required=True, type=Path)
    args = parser.parse_args()
    started = perf_counter()
    requests = json.loads(args.requests.read_text(encoding='utf-8')) if args.requests else real_requests()
    reference = Reference(args.source, requests)
    cases = [reference.answer(r) for r in requests]
    raw = (json.dumps(cases, ensure_ascii=False, indent=2, allow_nan=False) + '\n').encode('utf-8')
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_bytes(raw)
    receipt = dict(snapshot_id=reference.manifest['snapshot_id'],
                   source_manifest_sha256=hashlib.sha256(reference.manifest_raw).hexdigest(),
                   generator_sha256=hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
                   answer_sha256=hashlib.sha256(raw).hexdigest(), verified_files=reference.checked,
                   method='Independent Python JSONL aggregation; no SQL or query adapter',
                   generated_at=datetime.now(timezone.utc).isoformat(), elapsed_s=perf_counter() - started,
                   cases=[dict(query_id=c['query_id'], params=c['params'], rows=len(c['rows']), coverage=c['coverage']) for c in cases])
    args.receipt.parent.mkdir(parents=True, exist_ok=True)
    args.receipt.write_text(json.dumps(receipt, ensure_ascii=False, indent=2) + '\n', encoding='utf-8')
    print(json.dumps(dict(cases=len(cases), output=str(args.output), elapsed_s=receipt['elapsed_s'])))


if __name__ == '__main__':
    main()
