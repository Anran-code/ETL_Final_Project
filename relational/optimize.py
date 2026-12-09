"""Apply or revert A04 indices and an immutable, snapshot-bound movie review summary."""
import argparse
import json
from datetime import datetime, timezone
from pathlib import Path
from time import perf_counter

from psycopg2 import sql

from relational.load import read_receipt
from relational.query_sql import MOVIE_REVIEWS
from relational.runtime import connect, schema_name

INDEXES = {
    'a04_credit_person': 'credit (person_id, role, movie_id)',
    'a04_genre_movie': 'movie_genre (genre_id, movie_id)',
    'a04_source_version': 'source_item (version_id)',
    'a04_record_source': 'source_record (source_item_id)',
    'a04_lineage_entity': 'lineage_link (entity_type, direction, entity_id, event_id)',
}


def current_layout(cursor, snapshot_id):
    cursor.execute("SELECT 1 FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace "
                   "WHERE n.nspname=%s AND c.relname='warehouse_layout' AND c.relkind='r'", (schema_name(snapshot_id),))
    if not cursor.fetchone():
        return 'baseline'
    cursor.execute(sql.SQL('SELECT layout FROM {}.warehouse_layout').format(sql.Identifier(schema_name(snapshot_id))))
    row = cursor.fetchone()
    return row[0] if row else 'baseline'


def analyze_snapshot(connection, snapshot_id):
    """openGauss requires ANALYZE outside an explicit transaction block."""
    original = connection.autocommit
    connection.autocommit = True
    try:
        with connection.cursor() as cursor:
            cursor.execute('SELECT tablename FROM pg_tables WHERE schemaname=%s ORDER BY tablename', (schema_name(snapshot_id),))
            tables = [r[0] for r in cursor.fetchall()]
            for table in tables:
                cursor.execute(sql.SQL('ANALYZE {}.{}').format(sql.Identifier(schema_name(snapshot_id)), sql.Identifier(table)))
    finally:
        connection.autocommit = original


def configure(connection, snapshot_id, layout):
    if layout not in ('baseline', 'optimized'):
        raise ValueError('Unknown layout')
    started = perf_counter()
    with connection, connection.cursor() as cursor:
        receipt = read_receipt(cursor, snapshot_id)
        cursor.execute(sql.SQL('SET LOCAL search_path TO {}, pg_catalog').format(sql.Identifier(schema_name(snapshot_id))))
        before = current_layout(cursor, snapshot_id)
        if before == layout:
            return dict(snapshot_id=snapshot_id, layout=layout, changed=False)
        if layout == 'optimized':
            # The entire snapshot is frozen. A summary is built once, never updated independently.
            cursor.execute('CREATE TABLE a04_movie_review_summary AS ' + MOVIE_REVIEWS)
            cursor.execute('ALTER TABLE a04_movie_review_summary ADD PRIMARY KEY (movie_id)')
            cursor.execute('SELECT coalesce(sum(review_count),0) FROM a04_movie_review_summary')
            if cursor.fetchone()[0] != receipt['counts']['review']:
                raise ValueError('Summary review count differs from published snapshot')
            for name, definition in INDEXES.items():
                cursor.execute('CREATE INDEX ' + name + ' ON ' + definition)
            cursor.execute('CREATE OR REPLACE VIEW movie_reviews AS SELECT movie_id, score_sum, review_count, '
                           'positive_review_count FROM a04_movie_review_summary')
            cursor.execute('CREATE TABLE IF NOT EXISTS warehouse_layout (layout TEXT NOT NULL, evidence_json TEXT NOT NULL)')
        else:
            cursor.execute('CREATE OR REPLACE VIEW movie_reviews AS ' + MOVIE_REVIEWS)
            for name in INDEXES:
                cursor.execute(sql.SQL('DROP INDEX IF EXISTS {}').format(sql.Identifier(name)))
            cursor.execute('DROP TABLE a04_movie_review_summary')
        result = dict(snapshot_id=snapshot_id, layout=layout, changed=True,
                      source_manifest_sha256=receipt['source_manifest_sha256'],
                      changed_at=datetime.now(timezone.utc).isoformat(), elapsed_s=perf_counter() - started,
                      indices=list(INDEXES) if layout == 'optimized' else [],
                      summary='a04_movie_review_summary' if layout == 'optimized' else None,
                      consistency='immutable snapshot; validated sum(review_count); atomically switched view')
        cursor.execute('DELETE FROM warehouse_layout')
        cursor.execute('INSERT INTO warehouse_layout VALUES (%s, %s)', (layout, json.dumps(result)))
    analyze_snapshot(connection, snapshot_id)
    result['including_statistics_elapsed_s'] = perf_counter() - started
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--snapshot-id', required=True)
    parser.add_argument('--layout', choices=('baseline', 'optimized'), required=True)
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    connection = connect()
    try:
        result = configure(connection, args.snapshot_id, args.layout)
    finally:
        connection.close()
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(result, indent=2) + '\n', encoding='utf-8')
    print(json.dumps(result))


if __name__ == '__main__':
    main()
