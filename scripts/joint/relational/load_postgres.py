"""Load a fresh PostgreSQL snapshot and build the large keys after COPY."""
import argparse
import hashlib
import json
import re
import sys
from contextlib import closing
from datetime import datetime, timezone
from pathlib import Path
from time import perf_counter
from uuid import uuid4

import psycopg2
from psycopg2 import sql
from psycopg2.extensions import TRANSACTION_STATUS_IDLE, cursor as PgCursor

from relational import load
from relational.runtime import connect, schema_name
from relational.source import inspect_manifest


SCHEMA = Path(load.__file__).with_name("schema.sql")
LARGE_TABLES = ("source_record", "review", "lineage_event", "lineage_link")


def split_keys(ddl):
    """Only recognize the four repository table definitions, never user SQL."""
    keys = []
    tables = set()

    def split_table(match):
        table, body = match.groups()
        tables.add(table)
        columns = []
        for line in body.splitlines():
            clause = line.strip().rstrip(",")
            if clause.startswith(("PRIMARY KEY ", "FOREIGN KEY ", "UNIQUE ")):
                keys.append((table, clause))
            else:
                columns.append(line)
        return f'CREATE TABLE "{table}" (\n' + "\n".join(columns).rstrip(",") + "\n);"

    pattern = r'CREATE TABLE "(' + "|".join(LARGE_TABLES) + r')" \(\n(.*?)\n\);'
    staged = re.sub(pattern, split_table, ddl, flags=re.S)
    if tables != set(LARGE_TABLES) or len(keys) != 11:
        raise ValueError("Unexpected schema. Review key definitions before using the bulk loader.")
    return staged, sorted(keys, key=lambda item: item[1].startswith("FOREIGN KEY "))


def constraints(cursor):
    cursor.execute("""SELECT t.relname, c.conname, c.contype, c.convalidated, pg_get_constraintdef(c.oid)
                      FROM pg_constraint c JOIN pg_class t ON t.oid = c.conrelid
                      JOIN pg_namespace n ON n.oid = t.relnamespace
                      WHERE n.nspname = current_schema() ORDER BY 1, 2""")
    return cursor.fetchall()


def expected_constraints(connection, schema, ddl):
    """Derive the catalog from the unmodified schema and roll back the empty tables."""
    temporary = sql.Identifier("bulk_check_" + uuid4().hex)
    try:
        with connection.cursor() as cursor:
            cursor.execute("SELECT 1 FROM pg_namespace WHERE nspname = %s", (schema,))
            if cursor.fetchone():
                raise ValueError("Snapshot schema exists. Use relational.load for verified replay.")
            cursor.execute(sql.SQL("CREATE SCHEMA {}").format(temporary))
            cursor.execute(sql.SQL("SET LOCAL search_path TO {}, pg_catalog").format(temporary))
            cursor.execute(ddl)
            return constraints(cursor)
    finally:
        connection.rollback()


def build_keys(cursor, keys, expected, timings, progress):
    cursor.execute("SET LOCAL maintenance_work_mem TO '192MB'")
    cursor.execute("SET LOCAL work_mem TO '64MB'")
    cursor.execute("SET LOCAL max_parallel_workers_per_gather TO 0")
    cursor.execute("SET LOCAL max_parallel_maintenance_workers TO 0")
    for table in load.ORDER:
        cursor.execute(sql.SQL("ANALYZE {}").format(sql.Identifier(table)))
    for table, clause in keys:
        if progress:
            progress(dict(table=table, creating=clause))
        started = perf_counter()
        cursor.execute(sql.SQL("ALTER TABLE {} ADD {}").format(sql.Identifier(table), sql.SQL(clause)))
        timings.append(dict(table=table, key=clause, elapsed_s=round(perf_counter() - started, 3)))
    actual = constraints(cursor)
    if not actual or actual != expected or not all(row[3] for row in actual):
        raise ValueError("Published constraints would differ from the original schema")
    if progress:
        progress(dict(constraints_verified=len(actual)))


def load_postgres(connection, source, progress=None):
    """The caller owns a fresh, idle connection. The standard loader owns publication."""
    if connection.autocommit or connection.get_transaction_status() != TRANSACTION_STATUS_IDLE:
        raise ValueError("Use a fresh, idle connection without autocommit")
    source = Path(source).resolve()
    manifest, digest, _ = inspect_manifest(source)
    ddl = SCHEMA.read_text(encoding="utf-8")
    staged, keys = split_keys(ddl)
    expected = expected_constraints(connection, schema_name(manifest["snapshot_id"]), ddl)
    timings = []

    class BulkCursor(PgCursor):
        # load_snapshot streams all batches via copy_expert after the DDL. Restore
        # keys before the next execute, which starts the standard relation checks.
        pending = False

        def execute(self, query, vars=None):
            if self.pending:
                self.pending = False
                if hashlib.sha256((source / "manifest.json").read_bytes()).hexdigest() != digest:
                    raise ValueError("Source manifest changed during COPY")
                build_keys(self, keys, expected, timings, progress)
            if query == ddl:
                self.pending = True
                query = staged
            return super().execute(query, vars)

        def __exit__(self, exc_type, exc, traceback):
            if self.pending and exc_type is None:
                raise ValueError("Refusing to publish without validated keys")
            return super().__exit__(exc_type, exc, traceback)

    original = connection.cursor_factory
    try:
        connection.cursor_factory = BulkCursor
        result = load.load_snapshot(connection, source, method="copy", progress=progress)
    finally:
        connection.cursor_factory = original
    if result["source_manifest_sha256"] != digest or len(timings) != len(keys):
        raise ValueError("Unexpected source change or loader execution path. Inspect the receipt.")
    result["local_bulk_import"] = dict(
        method="COPY, then primary, unique and foreign keys in the same transaction before lineage checks",
        helper_sha256=hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
        original_loader_sha256=hashlib.sha256(Path(load.__file__).read_bytes()).hexdigest(),
        schema_sha256=hashlib.sha256(ddl.encode()).hexdigest(),
        constraints_verified=len(expected), keys_built=timings)
    return result


def log(event):
    print(json.dumps(dict(at=datetime.now(timezone.utc).isoformat(), **event)), file=sys.stderr, flush=True)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", type=Path, required=True)
    parser.add_argument("--receipt", type=Path, required=True)
    parser.add_argument("--progress", action="store_true")
    args = parser.parse_args(argv)
    if args.receipt.exists() or args.receipt.resolve().is_relative_to(args.source.resolve()):
        parser.error("Select a new receipt path outside the source directory")
    try:
        args.receipt.parent.mkdir(parents=True, exist_ok=True)
        with closing(connect()) as connection:
            result = load_postgres(connection, args.source, log if args.progress else None)
        with args.receipt.open("x", encoding="utf-8") as stream:
            json.dump(result, stream, ensure_ascii=False, indent=2)
            stream.write("\n")
        print(json.dumps(dict(snapshot_id=result["snapshot_id"], rows=sum(result["counts"].values()),
                              constraints_verified=result["local_bulk_import"]["constraints_verified"])))
        return 0
    except psycopg2.Error as error:
        # Driver messages can include private input rows or connection data.
        parser.exit(1, f"PostgreSQL operation failed (SQLSTATE {error.pgcode or 'unavailable'})\n")
    except (ValueError, OSError) as error:
        parser.exit(1, f"{error}\n")


if __name__ == "__main__":
    raise SystemExit(main())
