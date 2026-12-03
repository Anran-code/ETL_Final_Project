"""Verify published snapshot integrity and produce quality/provenance reports."""
import argparse
import json
from collections import Counter, defaultdict
from pathlib import Path
from etl.pipeline import file_hash


def rows(root, entity):
    with (root / f'{entity}.jsonl').open(encoding='utf-8') as stream:
        for line in stream:
            yield json.loads(line)


def audit(root, destination):
    root, destination = Path(root), Path(destination)
    manifest = json.loads((root / 'manifest.json').read_text(encoding='utf-8'))
    errors = []
    for name, info in manifest['files'].items():
        path = root / info['path']
        if file_hash(path) != info['sha256']:
            errors.append(f'{name}: checksum mismatch')
        with path.open('rb') as stream:
            count = sum(1 for _ in stream)
        if count != info['rows']:
            errors.append(f'{name}: row count mismatch')
    if errors:
        destination.parent.mkdir(parents=True, exist_ok=True)
        destination.write_text(json.dumps({'passed': False, 'errors': errors}, indent=2), encoding='utf-8')
        raise ValueError('Snapshot file integrity failed before semantic audit')
    def keyed(entity, key):
        result = {}
        for row in rows(root, entity):
            if row[key] in result:
                errors.append(f'{entity}: duplicate key {row[key]}')
            result[row[key]] = row
        return result
    movies = keyed('movie', 'movie_id')
    versions = keyed('version', 'version_id')
    sources = keyed('source_item', 'source_item_id')
    persons = keyed('person', 'person_id')
    genres = keyed('genre', 'genre_id')
    for row in versions.values():
        if row['movie_id'] not in movies:
            errors.append('version missing movie')
    for row in sources.values():
        if row['version_id'] is not None and row['version_id'] not in versions:
            errors.append('source missing version')
    actor_movies, director_movies, lead_movies = set(), set(), set()
    for row in rows(root, 'credit'):
        if row['movie_id'] not in movies or row['person_id'] not in persons:
            errors.append('credit missing movie/person')
        (actor_movies if row['role'] == 'actor' else director_movies).add(row['movie_id'])
        if row.get('is_lead') is True:
            lead_movies.add(row['movie_id'])
    genre_movies = set()
    for row in rows(root, 'movie_genre'):
        if row['movie_id'] not in movies or row['genre_id'] not in genres:
            errors.append('movie_genre missing movie/genre')
        genre_movies.add(row['movie_id'])
    statuses, reasons, raw_classes = Counter(), Counter(), Counter()
    for row in rows(root, 'source_record'):
        statuses[row['final_status']] += 1
        reasons[row['reason_code'].split(';decision=')[-1].split(';')[0]] += 1
        sid = row['source_item_id']
        if sid is not None and sid not in sources:
            errors.append('source_record missing source_item')
        raw_classes[sources.get(sid, {}).get('classification', 'invalid_source')] += 1
    if dict(statuses) != manifest['final_status_counts']:
        errors.append('status count mismatch')
    movie_reviews = Counter()
    for review in rows(root, 'review'):
        source = sources.get(review['source_item_id'])
        if not source or source['classification'] != 'movie' or source['version_id'] not in versions:
            errors.append('review not linked to a movie')
            continue
        movie_reviews[versions[source['version_id']]['movie_id']] += 1
    if sum(movie_reviews.values()) != statuses['retained']:
        errors.append('retained review count mismatch')
    hp = []
    for mid, movie in sorted(movies.items(), key=lambda x: (x[1].get('release_year') or 0, x[0])):
        if movie.get('series_id') != 'harry_potter':
            continue
        vids = {vid for vid, v in versions.items() if v['movie_id'] == mid}
        pages = [s for s in sources.values() if s['version_id'] in vids]
        hp.append({'movie_id': mid, 'title': movie['canonical_title'], 'release_year': movie['release_year'],
                   'version_count': len(vids), 'source_page_count': len(pages),
                   'fetched_page_count': sum(bool(s['fetched_at']) for s in pages),
                   'review_count': movie_reviews[mid], 'sources': pages})
    coverage = {'movie_total': len(movies), 'release_year': sum(m['release_year'] is not None for m in movies.values()),
                'release_date': sum(m['release_date'] is not None for m in movies.values()),
                'actor': len(actor_movies), 'director': len(director_movies), 'genre': len(genre_movies),
                'confirmed_lead': len(lead_movies)}
    report = {'snapshot_id': manifest['snapshot_id'], 'passed': not errors, 'errors': errors[:100],
              'counts': manifest['counts'], 'final_status_counts': dict(statuses),
              'raw_record_classification': dict(raw_classes),
              'source_classification': dict(Counter(s['classification'] for s in sources.values())),
              'coverage': coverage, 'reason_counts': dict(reasons.most_common(30)),
              'harry_potter': hp,
              'limitations': ['ASIN editions are provisional, not confirmed physical-version counts',
                              'Source page IDs do not imply fetched Amazon HTML',
                              'Release dates and confirmed leads have only partial, individually sourced coverage',
                              'Unknown and inferred matches require review; principal cast is incomplete']}
    destination.parent.mkdir(parents=True, exist_ok=True)
    destination.write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding='utf-8')
    print(json.dumps({k: v for k, v in report.items() if k not in {'harry_potter', 'reason_counts'}}, ensure_ascii=False, indent=2))
    if errors:
        raise ValueError('Snapshot audit failed')
    return report


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('snapshot')
    parser.add_argument('--output', required=True)
    args = parser.parse_args()
    audit(args.snapshot, args.output)
