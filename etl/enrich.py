"""Apply a small set of individually sourced corrections before snapshot creation."""
import argparse
import json
from pathlib import Path


def enrich(source, output):
    output = Path(output)
    if output.exists():
        raise FileExistsError(output)
    config = json.loads((Path(__file__).resolve().parent.parent / 'contracts/verified_enrichment.json').read_text())
    data = json.loads(Path(source).read_text(encoding='utf-8'))
    count = 0
    for item in data['sources']:
        mid = item.get('movie_id')
        if mid not in config['films']:
            continue
        correction = config['films'][mid]
        if int(correction['date'][:4]) != item['release_year']:
            raise ValueError('Verified date conflicts with movie identity')
        item['release_date'] = correction['date']
        item['release_precision'] = 'day'
        for credit in item.get('credits', []):
            if credit['role'] == 'actor' and credit['name'] == config['lead_name']:
                credit['is_lead'] = True
        item['evidence'] += ';release_date_source=' + correction['url'] + ';lead_source=' + config['lead_evidence']
        count += 1
    output.write_text(json.dumps(data, ensure_ascii=False), encoding='utf-8')
    print(f'Applied individually sourced date/lead facts to {count} source products', flush=True)


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('source')
    parser.add_argument('output')
    args = parser.parse_args()
    enrich(args.source, args.output)
