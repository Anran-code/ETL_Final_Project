"""Apply the explicitly reviewed Harry Potter film identities, never bundles."""
import argparse
import json
import re
from collections import defaultdict
from pathlib import Path
from etl.catalog import selected_tsv, title_key, normalized
from etl.pipeline import file_hash


def apply(catalog_path, output, raw=Path('data/raw')):
    catalog_path, output, raw = Path(catalog_path), Path(output), Path(raw)
    if output.exists():
        raise FileExistsError(output)
    config_path = Path(__file__).resolve().parent.parent / 'contracts/harry_potter.json'
    config = json.loads(config_path.read_text())
    films = {r['id']: r for r in config['films']}
    aliases = {}
    for film in films.values():
        key = normalized(film['title'])
        for alias in [key, key.replace(' and the ', ' and '), key.replace('sorcerer', 'philosopher')]:
            aliases[alias] = film
    for alias, mid in config.get('reviewed_title_aliases', {}).items():
        aliases[alias] = films[mid]
    basics = {r['tconst']: r for r in selected_tsv(raw / 'title.basics.tsv.gz', films)}
    for mid, film in films.items():
        row = basics[mid]
        if row['titleType'] != 'movie' or int(row['startYear']) != film['year'] or row['primaryTitle'] != film['title']:
            raise ValueError('Reviewed film identities do not match source data')
    credits = defaultdict(set)
    for row in selected_tsv(raw / 'title.crew.tsv.gz', films):
        if row['directors'] != '\\N':
            credits[row['tconst']].update((n, 'director') for n in row['directors'].split(','))
    for row in selected_tsv(raw / 'title.principals.tsv.gz', films):
        if row['category'] in {'actor', 'actress'}:
            credits[row['tconst']].add((row['nconst'], 'actor'))
    wanted = {n for c in credits.values() for n, _ in c}
    names = {r['nconst']: r['primaryName'] for r in selected_tsv(raw / 'name.basics.tsv.gz', wanted)}
    discovered = json.loads((raw / 'meta_Movies_and_TV.json.gz.receipt.json').read_text())['retrieved_at']
    newer_receipt = raw / 'meta_Movies_and_TV_2018.json.gz.receipt.json'
    discovered_newer = json.loads(newer_receipt.read_text())['retrieved_at'] if newer_receipt.exists() else discovered
    data = json.loads(catalog_path.read_text(encoding='utf-8'))
    changed = []
    for source in data['sources']:
        evidence = source['evidence']
        title = evidence.split(';title=', 1)[-1].split(';decision=', 1)[0]
        key, year = title_key(title)
        film = aliases.get(key)
        if not film or (year is not None and year != film['year']):
            continue
        if re.search(r'collection|trilogy|rifftrax|double feature|box set', title, re.I):
            continue
        mid = film['id']
        source.update(classification='movie', movie_id=mid, version_id='asin-edition:' + source['asin'],
                      version_key='source_product:' + source['asin'], title=film['title'],
                      release_year=film['year'], release_precision='year', first_seen_at=discovered,
                      series_id=config['series_id'],
                      credits=[{'person_id': n, 'name': names[n], 'role': role, 'is_lead': None}
                               for n, role in sorted(credits[mid]) if n in names],
                      genres=[{'genre_id': normalized(g), 'name': g} for g in basics[mid]['genres'].split(',') if g != '\\N'])
        source['evidence'] = evidence + f';series_rule=hp-reviewed-identities-v1;imdb={mid};config_sha256={file_hash(config_path)}'
        changed.append({'asin': source['asin'], 'movie_id': mid, 'source_title': title})
    first_seen = {}
    for source in data['sources']:
        if source['classification'] == 'movie':
            mid = source['movie_id']
            stamp = discovered_newer if source['evidence'].startswith('metadata2018_') else discovered
            first_seen[mid] = min(first_seen.get(mid, stamp), stamp)
    for source in data['sources']:
        if source['classification'] == 'movie':
            source['first_seen_at'] = first_seen[source['movie_id']]
    output.write_text(json.dumps(data, ensure_ascii=False), encoding='utf-8')
    output.with_suffix('.series-review.json').write_text(json.dumps(changed, ensure_ascii=False, indent=2), encoding='utf-8')
    print(f'Applied reviewed identity rules to {len(changed)} source products', flush=True)


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('catalog')
    parser.add_argument('output')
    args = parser.parse_args()
    apply(args.catalog, args.output)
