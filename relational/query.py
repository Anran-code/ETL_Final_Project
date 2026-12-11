"""Execute Q01–Q20 through the common snapshot query interface."""
import argparse
import json
import re
from decimal import Decimal
from threading import Lock
from time import perf_counter

import psycopg2
from psycopg2 import sql

from relational.load import read_receipt
from relational.params import INT_MAX, validate_params
from relational.query_sql import COVERAGE, QUERIES
from relational.runtime import check_snapshot_id, connect, schema_name


def bind(statement):
    return re.sub(r":([a-z_]+)", r"%(\1)s", statement)


def prepare_values(cursor, query_id, values):
    if query_id == 'Q05':
        # Match Python/Spark Unicode lower semantics even when LC_CTYPE is C.
        # Only the movie dimension is scanned; version counts and limits remain SQL.
        needle = values['title'].lower()
        values['title_movie_ids'] = None
        if needle:
            cursor.execute('SELECT movie_id, canonical_title FROM movie')
            matches = []
            while True:
                rows = cursor.fetchmany(1000)
                if not rows:
                    break
                matches.extend(mid for mid, title in rows if needle in title.lower())
            values['title_movie_ids'] = matches


class RelationalAdapter:
    """Own one idle connection per adapter; serialize calls on that connection."""

    def __init__(self, connection, snapshot_id, *, timeout_ms=30000, expected_layout=None):
        self.connection = connection
        self.snapshot_id = check_snapshot_id(snapshot_id)
        if type(timeout_ms) is not int or not 1 <= timeout_ms <= INT_MAX:
            raise ValueError("timeout_ms must be a positive integer")
        self.timeout_ms = timeout_ms
        self.expected_layout = expected_layout
        self._lock = Lock()
        self.receipt = None

    def execute(self, query_id, params, snapshot_id, limit=100):
        self.receipt = None
        result = dict(engine="relational", query_id=query_id, snapshot_id=snapshot_id,
                      schema_version=None, status="error", columns=[], rows=[], row_count=0,
                      truncated=False, execution_ms=None, coverage={}, error=None)
        if snapshot_id != self.snapshot_id:
            result["error"] = dict(code="SNAPSHOT_NOT_FOUND", message="Snapshot is not bound to this adapter")
            return result
        try:
            if type(limit) is not int or not 1 <= limit < INT_MAX:
                raise ValueError("limit must be a positive integer below 2147483647")
            values = validate_params(query_id, params, snapshot_id)
        except (ValueError, OverflowError) as error:
            result["error"] = dict(code="INVALID_PARAMS", message=str(error))
            return result
        try:
            with self._lock, self.connection:
                with self.connection.cursor() as cursor:
                    cursor.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
                    cursor.execute("SET LOCAL TIME ZONE 'UTC'")
                    cursor.execute("SELECT set_config('statement_timeout', %s, true)", (str(self.timeout_ms),))
                    cursor.execute("SELECT 1 FROM information_schema.schemata WHERE schema_name = %s",
                                   (schema_name(snapshot_id),))
                    if not cursor.fetchone():
                        result["error"] = dict(code="SNAPSHOT_NOT_FOUND", message="Missing published snapshot")
                        return result
                    receipt = read_receipt(cursor, snapshot_id)
                    result["schema_version"] = receipt["schema_version"]
                    if self.expected_layout is not None:
                        from relational.optimize import current_layout
                        if current_layout(cursor, snapshot_id) != self.expected_layout:
                            result["error"] = dict(code="LAYOUT_MISMATCH",
                                                   message="Published layout changed during benchmark")
                            return result
                    cursor.execute(sql.SQL("SET LOCAL search_path TO {}, pg_catalog")
                                   .format(sql.Identifier(schema_name(snapshot_id))))
                    started = perf_counter()
                    prepare_values(cursor, query_id, values)
                    # Preserve the top-level ORDER BY and fetch one extra row.
                    statement = QUERIES[query_id]
                    if "top_k" in values:
                        values["top_k"] = min(values["top_k"], limit + 1)
                    else:
                        statement += " LIMIT :result_limit"
                        values["result_limit"] = limit + 1
                    cursor.execute(bind(statement), values)
                    columns = [field[0] for field in cursor.description]
                    rows = cursor.fetchall()
                    truncated = len(rows) > limit
                    coverage = {}
                    if query_id in COVERAGE:
                        cursor.execute(bind(COVERAGE[query_id]), values)
                        coverage = dict(zip((field[0] for field in cursor.description), cursor.fetchone()))
                    elapsed = (perf_counter() - started) * 1000
                    rows = [[float(v) if isinstance(v, Decimal) else v for v in row] for row in rows[:limit]]
            result.update(status="ok", columns=columns, rows=rows, row_count=len(rows),
                          truncated=truncated, execution_ms=elapsed, coverage=coverage)
            self.receipt = receipt
        except psycopg2.errors.QueryCanceled:
            result.update(status="timeout", error=dict(code="QUERY_TIMEOUT", message="Query timed out"))
        except (psycopg2.OperationalError, psycopg2.InterfaceError):
            result["error"] = dict(code="ENGINE_UNAVAILABLE", message="Database is unavailable")
        except Exception:
            result["error"] = dict(code="INTERNAL_ERROR", message="Database could not complete the query")
        return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--snapshot-id", required=True)
    parser.add_argument("--query-id", required=True, choices=sorted(QUERIES))
    parser.add_argument("--params", default="{}", type=json.loads)
    parser.add_argument("--limit", type=int, default=100)
    parser.add_argument("--timeout-ms", type=int, default=30000)
    args = parser.parse_args()
    connection = connect()
    try:
        result = RelationalAdapter(connection, args.snapshot_id, timeout_ms=args.timeout_ms).execute(
            args.query_id, args.params, args.snapshot_id, args.limit)
    finally:
        connection.close()
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return 0 if result["status"] == "ok" else 1


if __name__ == "__main__":
    raise SystemExit(main())
