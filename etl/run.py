"""Reproduce source acquisition, catalog, ETL and quality report in order."""
import argparse
import json
from pathlib import Path
from etl.download import download
from etl.catalog import build
from etl.pipeline import build_snapshot
from etl.audit import audit
from etl.inventory import inventory
from etl.series import apply as apply_series
from etl.enrich import enrich

SOURCES = {
    'movies.txt.gz': 'https://snap.stanford.edu/data/movies.txt.gz',
    'meta_Movies_and_TV.json.gz': 'https://snap.stanford.edu/data/amazon/productGraph/categoryFiles/meta_Movies_and_TV.json.gz',
    'meta_Movies_and_TV_2018.json.gz': 'https://mcauleylab.ucsd.edu/public_datasets/data/amazon_v2/metaFiles2/meta_Movies_and_TV.json.gz',
    **{name: 'https://datasets.imdbws.com/' + name for name in
       ['title.basics.tsv.gz', 'title.crew.tsv.gz', 'title.principals.tsv.gz', 'name.basics.tsv.gz']},
}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--data', type=Path, default=Path('data'))
    parser.add_argument('--snapshot-id', default='snap-full-v4')
    args = parser.parse_args()
    raw = args.data / 'raw'
    for name, url in SOURCES.items():
        download(url, raw / name)
    source_inventory = raw / 'movies.txt.gz.inventory.json'
    if not source_inventory.exists() or json.loads(source_inventory.read_text()).get('parser_version') != 'product-boundary-v2':
        inventory(raw / 'movies.txt.gz')
    base_catalog = args.data / 'catalog-v3.json'
    if not base_catalog.exists():
        build(raw, base_catalog)
    reviewed_catalog = args.data / 'catalog-reviewed-v4.json'
    if not reviewed_catalog.exists():
        apply_series(base_catalog, reviewed_catalog, raw)
    catalog = args.data / 'catalog-final-v5.json'
    if not catalog.exists():
        enrich(reviewed_catalog, catalog)
    snapshot = args.data / 'snapshots' / args.snapshot_id
    if not snapshot.exists():
        build_snapshot(raw / 'movies.txt.gz', catalog, snapshot, args.snapshot_id)
    audit(snapshot, args.data / 'reports' / f'{args.snapshot_id}.json')


if __name__ == '__main__':
    main()
