"""Atomically load all handoff entities into an immutable snapshot schema."""
import argparse
import hashlib
import json
import io
import sys
from datetime import datetime, timezone
from pathlib import Path
from time import perf_counter

from psycopg2 import sql
from psycopg2 import OperationalError
from psycopg2.extras import execute_values

from relational.query_sql import MOVIE_REVIEWS
from relational.runtime import check_database, connect, schema_name
from relational.source import inspect_manifest, validate_row

ORDER = ("batch", "movie", "person", "genre", "user", "version", "source_item", "credit",
         "movie_genre", "source_record", "review", "lineage_event", "lineage_link")


def read_receipt(cursor, snapshot_id):
    cursor.execute(sql.SQL("SELECT receipt_json FROM {}.warehouse_receipt WHERE snapshot_id = %s")
                   .format(sql.Identifier(schema_name(snapshot_id))), (snapshot_id,))
    row = cursor.fetchone()
    if row is None:
        raise ValueError("Missing snapshot receipt")
    return json.loads(row[0])


def validate_relations(cursor, definitions, manifest):
    cursor.execute('SELECT snapshot_id, batch_id, schema_version, rule_version, status FROM batch')
    batches = cursor.fetchall()
    if batches != [tuple(manifest[k] for k in ("snapshot_id", "batch_id", "schema_version", "rule_version")) + ("complete",)]:
        raise ValueError("Batch and manifest identities differ")
    cursor.execute("""SELECT 1 FROM review r JOIN source_item s USING (source_item_id)
                      JOIN source_record o ON o.source_record_id = r.source_record_id
                      WHERE s.classification <> 'movie' OR s.version_id IS NULL
                         OR o.final_status <> 'retained' OR o.source_item_id IS DISTINCT FROM r.source_item_id
                      LIMIT 1""")
    if cursor.fetchone():
        raise ValueError("Review source and retained record disagree")
    cursor.execute("SELECT final_status, count(*) FROM source_record GROUP BY final_status")
    statuses = dict(cursor.fetchall())
    if statuses != manifest["final_status_counts"]:
        raise ValueError("Final status counts differ from manifest")
    cursor.execute('SELECT count(*), count(DISTINCT source_record_id) FROM review')
    if cursor.fetchone() != (statuses.get("retained", 0), statuses.get("retained", 0)):
        raise ValueError("Retained record and review counts differ")
    # Polymorphic lineage links cannot use one ordinary SQL foreign key.
    for name in ("movie", "version", "source_item", "source_record", "review", "person", "genre", "user", "batch"):
        key, = definitions[name]["primary_key"]
        cursor.execute(sql.SQL("""SELECT 1 FROM lineage_link l LEFT JOIN {} p ON p.{} = l.entity_id
                                WHERE l.entity_type = %s AND p.{} IS NULL LIMIT 1""")
                       .format(sql.Identifier(name), sql.Identifier(key), sql.Identifier(key)), (name,))
        if cursor.fetchone():
            raise ValueError(f"Lineage link missing {name}")


def load_snapshot(connection, source, *, method="copy", progress=None):
    """Owns a transaction; caller supplies a fresh, idle connection.

    A bad package never publishes a partial snapshot. Errors identify an entity
    and input line without including private review text or connection secrets.
    """
    if method not in ("copy", "insert"):
        raise ValueError("Unknown load method")
    started = perf_counter()
    source = Path(source).resolve()
    manifest, manifest_hash, definitions = inspect_manifest(source)
    snapshot_id = manifest["snapshot_id"]
    schema = schema_name(snapshot_id)
    with connection:
        with connection.cursor() as cursor:
            cursor.execute("SET TIME ZONE 'UTC'")
            version = check_database(cursor)
            cursor.execute("SELECT 1 FROM information_schema.schemata WHERE schema_name = %s", (schema,))
            if cursor.fetchone():
                receipt = read_receipt(cursor, snapshot_id)
                if receipt["source_manifest_sha256"] != manifest_hash:
                    raise ValueError("Snapshot already published with a different manifest")
                # Re-verify the package, even when its manifest is unchanged.
                for name in ORDER:
                    for _ in verified_rows(source, name, manifest, definitions):
                        pass
                cursor.execute(sql.SQL("SET LOCAL search_path TO {}, pg_catalog").format(sql.Identifier(schema)))
                for name, count in receipt["counts"].items():
                    cursor.execute(sql.SQL("SELECT count(*) FROM {}").format(sql.Identifier(name)))
                    if cursor.fetchone()[0] != count:
                        raise ValueError("Published snapshot counts changed")
                validate_relations(cursor, definitions, manifest)
                return receipt
            cursor.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(schema)))
            cursor.execute(sql.SQL("SET LOCAL search_path TO {}, pg_catalog").format(sql.Identifier(schema)))
            cursor.execute(Path(__file__).with_name("schema.sql").read_text(encoding="utf-8"))
            counts, timings = {}, {}
            for name in ORDER:
                entity_started = perf_counter()
                fields = list(definitions[name]["fields"])
                statement = sql.SQL("INSERT INTO {} ({}) VALUES %s" if method == "insert" else
                                    "COPY {} ({}) FROM STDIN").format(
                    sql.Identifier(name), sql.SQL(", ").join(map(sql.Identifier, fields))).as_string(connection)
                chunk, count = [], 0
                for row in verified_rows(source, name, manifest, definitions):
                    chunk.append(tuple(row[field] for field in fields))
                    count += 1
                    if len(chunk) == 5000:
                        write_chunk(cursor, statement, chunk, name, count, method)
                        chunk = []
                        if progress and count % 100000 == 0:
                            progress(dict(entity=name, rows=count, total=manifest["counts"][name],
                                          elapsed_s=round(perf_counter() - entity_started, 3)))
                if chunk:
                    write_chunk(cursor, statement, chunk, name, count, method)
                counts[name] = count
                timings[name] = round(perf_counter() - entity_started, 3)
                if progress:
                    progress(dict(entity=name, rows=count, total=count, elapsed_s=timings[name], complete=True))
            validate_relations(cursor, definitions, manifest)
            cursor.execute("CREATE VIEW movie_reviews AS " + MOVIE_REVIEWS)
            receipt = {
                "snapshot_id": snapshot_id, "schema_version": manifest["schema_version"],
                "rule_version": manifest["rule_version"], "batch_id": manifest["batch_id"],
                "source_manifest_sha256": manifest_hash, "schema": schema,
                "loaded_at": datetime.now(timezone.utc).isoformat(), "database_version": version,
                "counts": counts, "rejected_rows": 0, "primary_foreign_keys": "passed",
                "lineage_references": "passed", "final_status_counts": manifest["final_status_counts"],
                "publication": "atomic; reject entire snapshot on any error",
                "load_method": method, "entity_load_seconds": timings,
                "load_seconds_before_commit": round(perf_counter() - started, 3),
            }
            cursor.execute("INSERT INTO warehouse_receipt VALUES (%s, %s, %s)",
                           (snapshot_id, manifest_hash, json.dumps(receipt)))
            return receipt


def insert_chunk(cursor, statement, chunk, name, end_line):
    try:
        execute_values(cursor, statement, chunk, page_size=1000)
    except Exception:
        raise ValueError(f"{name}: database rejected input lines {end_line - len(chunk) + 1}–{end_line}") from None


def copy_value(value):
    """PostgreSQL/openGauss COPY text: distinguish NULL, empty text and literal \\N."""
    if value is None:
        return r"\N"
    if type(value) is bool:
        return "t" if value else "f"
    return str(value).replace("\\", "\\\\").replace("\t", r"\t").replace("\n", r"\n").replace("\r", r"\r")


def write_chunk(cursor, statement, chunk, name, end_line, method):
    if method == "insert":
        return insert_chunk(cursor, statement, chunk, name, end_line)
    buffer = io.StringIO("".join("\t".join(map(copy_value, row)) + "\n" for row in chunk))
    try:
        cursor.copy_expert(statement, buffer)
    except Exception:
        raise ValueError(f"{name}: database rejected input lines {end_line - len(chunk) + 1}–{end_line}") from None
    finally:
        buffer.close()


def verified_rows(source, name, manifest, definitions):
    info = manifest["files"][name]
    digest, count = hashlib.sha256(), 0
    with (source / info["path"]).open("rb") as stream:
        for count, raw in enumerate(stream, 1):
            digest.update(raw)
            try:
                row = json.loads(raw.decode("utf-8"))
                validate_row(row, definitions[name])
            except (ValueError, TypeError, OverflowError):
                raise ValueError(f"{name}: invalid record at line {count}") from None
            yield row
    if count != info["rows"] or digest.hexdigest() != info["sha256"]:
        raise ValueError(f"{name}: source hash or row count mismatch")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", required=True, type=Path)
    parser.add_argument("--receipt", type=Path)
    parser.add_argument("--method", choices=("copy", "insert"), default="copy")
    parser.add_argument("--progress", action="store_true", help="JSON progress on stderr; no record contents")
    args = parser.parse_args()
    connection = None
    try:
        connection = connect()
        progress = (lambda event: print(json.dumps(event), file=sys.stderr, flush=True)) if args.progress else None
        receipt = load_snapshot(connection, args.source, method=args.method, progress=progress)
    except (ValueError, OperationalError, OSError) as error:
        receipt = dict(status="rejected", imported_rows=0, publication="not published",
                       error=dict(code=type(error).__name__, message=(str(error) if isinstance(error, ValueError)
                                                                    else "Connection or source unavailable")))
    finally:
        if connection is not None:
            connection.close()
    rendered = json.dumps(receipt, ensure_ascii=False, indent=2) + "\n"
    if args.receipt:
        args.receipt.parent.mkdir(parents=True, exist_ok=True)
        args.receipt.write_text(rendered, encoding="utf-8")
    print(rendered)
    return 1 if receipt.get("status") == "rejected" else 0


if __name__ == "__main__":
    raise SystemExit(main())
