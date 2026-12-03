"""Evidence-based ASIN matching against IMDb; ambiguous matches stay unknown."""
import argparse
import ast
import csv
import gzip
import html
import json
import re
import unicodedata
from collections import Counter, defaultdict
from pathlib import Path
from etl.pipeline import file_hash, now


def normalized(text):
    text = html.unescape(unicodedata.normalize('NFKC', text)).casefold().replace('&', ' and ')
    return ' '.join(re.findall(r'\w+', text))


def title_key(title):
    title = html.unescape(title)
    years = re.findall(r'[\[(]((?:18|19|20)\d{2})[\])]', title)
    # Bracketed text is removed only when it is a year or an edition/format marker.
    def remove(match):
        content = match.group(0)
        return '' if re.search(r'\b(?:dvd|vhs|blu|disc|edition|widescreen|full.?screen|region|import|digital|19\d\d|20\d\d)\b', content, re.I) else content
    title = re.sub(r'\([^)]*\)|\[[^]]*\]', remove, title)
    title = re.sub(r'\s+(?:DVD|VHS|Blu-ray)\s*$', '', title, flags=re.I)
    return normalized(title), int(years[0]) if len(set(years)) == 1 else None


def tsv(path):
    with gzip.open(path, 'rt', encoding='utf-8', newline='') as stream:
        yield from csv.DictReader(stream, delimiter='\t', quoting=csv.QUOTE_NONE)


def selected_tsv(path, wanted):
    """Avoid allocating dictionaries for millions of unrelated credits."""
    with gzip.open(path, 'rt', encoding='utf-8') as stream:
        header = next(stream).rstrip('\n').split('\t')
        for line in stream:
            if line.partition('\t')[0] in wanted:
                yield dict(zip(header, line.rstrip('\n').split('\t')))


def build(raw, output):
    output = Path(output)
    if output.exists():
        raise FileExistsError(output)
    raw = Path(raw)
    meta_path = raw / 'meta_Movies_and_TV.json.gz'
    metadata = []
    with gzip.open(meta_path, 'rt', encoding='utf-8') as stream:
        for number, line in enumerate(stream, 1):
            row = ast.literal_eval(line)  # This archive uses Python literals, never eval.
            metadata.append((number, {key: row[key] for key in ('asin', 'title', 'categories') if key in row}))
    metadata_hash = file_hash(meta_path)
    for number, row in metadata:
        row['_evidence'] = f'metadata_sha256={metadata_hash};line={number};title={row.get("title", "")}'
    extra_path = raw / 'meta_Movies_and_TV_2018.json.gz'
    if extra_path.exists():
        extra_hash = file_hash(extra_path)
        by_asin = {row['asin']: (number, row) for number, row in metadata}
        with gzip.open(extra_path, 'rt', encoding='utf-8') as stream:
            for number, line in enumerate(stream, 1):
                item = json.loads(line)
                if item.get('title'):
                    row = {'asin': item['asin'], 'title': item['title'], 'categories': [item.get('category', [])],
                           '_evidence': f'metadata2018_sha256={extra_hash};line={number};title={item["title"]}'}
                    by_asin[item['asin']] = (number, row)
        metadata = list(by_asin.values())
    keys = {title_key(row.get('title', ''))[0] for _, row in metadata}
    candidates = defaultdict(dict)
    print('Indexing IMDb titles', flush=True)
    for row in tsv(raw / 'title.basics.tsv.gz'):
        # The source is Movies & TV, not games or individual episode listings.
        if row['titleType'] not in {'movie', 'short', 'video', 'tvMovie', 'tvSeries', 'tvMiniSeries'}:
            continue
        # Old product records cannot refer to works first released after 2014.
        if row['startYear'] == '\\N' or int(row['startYear']) > 2012:
            continue
        for key in {normalized(row['primaryTitle']), normalized(row['originalTitle'])}:
            if key in keys:
                candidates[key][row['tconst']] = row
    source_hash = file_hash(meta_path)
    discovered = json.loads(meta_path.with_suffix('.gz.receipt.json').read_text())['retrieved_at']
    sources, pending, matched = [], [], {}
    for number, meta in metadata:
        asin, title = meta['asin'], meta.get('title', '')
        key, year = title_key(title)
        evidence = meta['_evidence']
        item = {'asin': asin, 'classification': 'unknown', 'evidence': evidence,
                'source_url': f'https://www.amazon.com/dp/{asin}', 'fetched_at': None}
        options = list(candidates.get(key, {}).values())
        if year:
            options = [r for r in options if int(r['startYear']) == year]
        tv_category = any('TV' in path[1:] for path in meta.get('categories', []))
        bundle = bool(re.search(r'\b(?:collection|trilogy|double feature|box set|seasons?\s+\d)\b', title, re.I))
        if bundle:
            item['evidence'] += ';decision=bundle_or_season_requires_review'
        elif tv_category:
            item['classification'] = 'non_movie'
            item['evidence'] += ';decision=source_category_TV'
        elif len(options) == 1 and options[0]['titleType'] == 'movie':
            movie = options[0]
            mid = movie['tconst']
            matched[mid] = movie
            item.update(classification='movie', movie_id=mid, version_id='asin-edition:' + asin,
                        version_key='source_product:' + asin, title=movie['primaryTitle'],
                        release_year=int(movie['startYear']), release_precision='year',
                        first_seen_at=discovered, series_id='harry_potter' if re.fullmatch(
                            r'Harry Potter and the (?:Sorcerer.s Stone|Philosopher.s Stone|Chamber of Secrets|Prisoner of Azkaban|Goblet of Fire|Order of the Phoenix|Half-Blood Prince|Deathly Hallows: Part [12])',
                            movie['primaryTitle']) else None,
                        format='VHS' if 'VHS' in title.upper() else ('Blu-ray' if 'BLU' in title.upper() else None),
                        genres=[{'genre_id': normalized(g), 'name': g} for g in movie['genres'].split(',') if g != '\\N'])
            item['evidence'] += f';decision=unique_normalized_title{("_and_year" if year else "")};imdb={mid};match_is_inferred=true'
        elif len(options) == 1 and options[0]['titleType'].startswith('tv'):
            item['classification'] = 'non_movie'
            item['evidence'] += f';decision=unique_imdb_tv_match;imdb={options[0]["tconst"]}'
        else:
            item['evidence'] += f';decision=unresolved;candidate_count={len(options)}'
        if item['classification'] == 'unknown':
            pending.append({'asin': asin, 'title': title, 'candidates': [r['tconst'] for r in options], 'reason': item['evidence']})
        sources.append(item)
    credits = defaultdict(dict)
    print(f'Matched {len(matched)} movies; reading crew and principal cast', flush=True)
    for row in selected_tsv(raw / 'title.crew.tsv.gz', matched):
        if row['tconst'] in matched and row['directors'] != '\\N':
            for person in row['directors'].split(','):
                credits[row['tconst']][(person, 'director')] = None
    print('Reading principal cast', flush=True)
    for row in selected_tsv(raw / 'title.principals.tsv.gz', matched):
        if row['tconst'] in matched and row['category'] in {'actor', 'actress'}:
            # Principals means principal credits, not proof of a leading role.
            credits[row['tconst']][(row['nconst'], 'actor')] = None
    wanted = {p for movie in credits.values() for p, _ in movie}
    names = {}
    print(f'Resolving {len(wanted)} person IDs', flush=True)
    for row in selected_tsv(raw / 'name.basics.tsv.gz', wanted):
        if row['nconst'] in wanted:
            names[row['nconst']] = row['primaryName']
    for item in sources:
        if item['classification'] == 'movie':
            item['credits'] = [{'person_id': p, 'name': names[p], 'role': role, 'is_lead': None}
                               for p, role in credits[item['movie_id']] if p in names]
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(json.dumps({'sources': sources}, ensure_ascii=False), encoding='utf-8')
    output.with_suffix('.review_queue.jsonl').write_text(''.join(json.dumps(r, ensure_ascii=False) + '\n' for r in pending), encoding='utf-8')
    summary = {'created_at': now(), 'classification': dict(Counter(r['classification'] for r in sources)),
               'matched_movie_count': len(matched), 'input_sha256': {p.name: file_hash(p) for p in raw.glob('*.tsv.gz')},
               'version_policy': 'one provisional edition per ASIN; not confirmed physical release deduplication',
               'limitations': ['Exact normalized-title matching is inferred, not human verified',
                               'IMDb principals is not complete cast; leading roles unknown',
                               'Only release year is available; month/day remain null']}
    output.with_suffix('.summary.json').write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding='utf-8')
    print(json.dumps(summary, ensure_ascii=False), flush=True)


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--raw', default='data/raw')
    parser.add_argument('--output', default='data/catalog.json')
    args = parser.parse_args()
    build(args.raw, args.output)
