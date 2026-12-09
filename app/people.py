"""Bounded name-to-ID lookup against the relational snapshot, never arbitrary SQL."""
from psycopg2 import sql

from relational.load import read_receipt
from relational.runtime import connect, schema_name


def search_people(snapshot_id, query, role):
    connection = connect()
    try:
        with connection, connection.cursor() as cursor:
            cursor.execute('SET TRANSACTION READ ONLY')
            cursor.execute("SET LOCAL statement_timeout = '3000ms'")
            receipt = read_receipt(cursor, snapshot_id)
            cursor.execute(sql.SQL('SET LOCAL search_path TO {}, pg_catalog').format(sql.Identifier(schema_name(snapshot_id))))
            cursor.execute("""SELECT p.person_id, p.canonical_name, count(DISTINCT c.movie_id) AS movie_count
                              FROM person p JOIN credit c ON c.person_id=p.person_id
                              WHERE strpos(lower(p.canonical_name), lower(%s)) > 0 AND c.role=%s
                              GROUP BY p.person_id, p.canonical_name
                              ORDER BY p.canonical_name COLLATE "C", p.person_id LIMIT 21""", (query, role))
            rows = cursor.fetchall()
        return dict(snapshot_id=snapshot_id, source_manifest_sha256=receipt['source_manifest_sha256'],
                    role=role, candidates=[dict(person_id=i, canonical_name=n, movie_count=c) for i, n, c in rows[:20]],
                    truncated=len(rows) > 20)
    finally:
        connection.close()
