"""Generate the seven-record integration fixture documented for all three engines."""
import argparse
import json
from pathlib import Path


def create(directory):
    directory = Path(directory)
    directory.mkdir(parents=True, exist_ok=True)
    def film(asin, mid, vid):
        is_first = mid == 'm1'
        credits = [{'person_id': p, 'name': p.upper(), 'role': 'actor',
                    'is_lead': True if is_first and p == 'a' else (False if not is_first and p == 'b' else None)}
                   for p in ('a', 'b', 'c') if is_first or p != 'c']
        credits.append({'person_id': 'd', 'name': 'D', 'role': 'director'})
        return {'asin': asin, 'classification': 'movie', 'evidence': 'Artificial integration fixture',
                'source_url': 'https://example.test/product/' + asin,
                'fetched_at': None if asin == 'B000000002' else '2026-12-01T00:00:00Z',
                'movie_id': mid, 'version_id': vid, 'title': '示例电影甲' if is_first else '示例电影乙',
                'release_year': 2020, 'release_date': '2020-01-15' if is_first else '2020-04-02',
                'release_precision': 'day', 'first_seen_at': '2026-12-01T00:00:00Z' if is_first else '2026-12-02T00:00:00Z',
                'series_id': 'series_demo', 'credits': credits,
                'genres': [{'genre_id': g.lower(), 'name': g} for g in (['Action', 'Adventure'] if is_first else ['Action'])]}
    sources = [film('B000000001', 'm1', 'v1'), film('B000000002', 'm1', 'v1'),
               film('B000000003', 'm1', 'v2'), film('B000000004', 'm2', 'v3'),
               {'asin': 'B000000005', 'classification': 'non_movie', 'evidence': 'Artificial TV fixture'},
               {'asin': 'B000000006', 'classification': 'unknown', 'evidence': 'Artificial unresolved fixture'}]
    directory.joinpath('catalog.json').write_text(json.dumps({'sources': sources}, ensure_ascii=False, indent=2), encoding='utf-8')
    records = []
    for asin, user, score in [('B000000001','u1',5), ('B000000003','u2',3), ('B000000004','u3',4),
                              ('B000000005','u4',4), ('B000000006','u5',4), ('B000000001','u1',5), ('B000000002','u6',9)]:
        records.append(f'product/productId: {asin}\nreview/userId: {user}\nreview/profileName: {user}\nreview/helpfulness: 0/0\nreview/score: {score}.0\nreview/time: 1609459200\nreview/summary: Artificial\nreview/text: Artificial integration fixture.\n\n')
    directory.joinpath('snap.txt').write_text(''.join(records), encoding='utf-8')
    expected = {'records': 7, 'movies': 2, 'versions': 3, 'sources': 6, 'reviews': 3,
                'statuses': {'retained': 3, 'non_movie': 1, 'unknown': 1, 'duplicate': 1, 'invalid': 1},
                'movie_average_score': {'m1': 4.0, 'm2': 4.0},
                'actor_pair_movie_counts': {'a,b': 2, 'a,c': 1, 'b,c': 1},
                'action_pair_review_counts': {'a,b': 3, 'a,c': 2, 'b,c': 2},
                'action_triple_review_counts': {'a,b,c': 2}}
    directory.joinpath('expected.json').write_text(json.dumps(expected, indent=2), encoding='utf-8')


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--output', default='tests/fixtures/integration')
    create(parser.parse_args().output)
