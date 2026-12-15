"""Publish a verified Parquet warehouse snapshot on a shared mounted filesystem."""
import argparse
import errno
import json
from datetime import datetime, timezone
from pathlib import Path
from tempfile import TemporaryDirectory

from pyspark.sql import functions as F

from etl.pipeline import file_hash
from spark.runtime import open_session
from spark.snapshot_schema import check_snapshot_id, entity_schema, inspect_source


REFERENCES = (
    ("version", "movie"), ("source_item", "version"),
    ("credit", "movie"), ("credit", "person"), ("movie_genre", "movie"), ("movie_genre", "genre"),
    ("source_record", "source_item"), ("review", "source_record"), ("review", "source_item"),
    ("review", "user"), ("lineage_link", "lineage_event"), ("lineage_event", "batch"),
)


def read_receipt(warehouse, snapshot_id):
    root = Path(warehouse) / check_snapshot_id(snapshot_id)
    receipt = json.loads((root / "receipt.json").read_text(encoding="utf-8"))
    if receipt["snapshot_id"] != snapshot_id:
        raise ValueError("Published snapshot ID mismatch")
    return receipt


def parquet_inventory(root):
    return [{"path": path.relative_to(root).as_posix(), "bytes": path.stat().st_size,
             "sha256": file_hash(path)} for path in sorted(root.glob("*/*.parquet"))]


def verified_replay(warehouse, snapshot_id, manifest_hash):
    receipt = read_receipt(warehouse, snapshot_id)
    if receipt["source_manifest_sha256"] != manifest_hash:
        raise ValueError(f"{snapshot_id}: published with a different source manifest")
    if receipt["files"] != parquet_inventory(warehouse / snapshot_id):
        raise ValueError(f"{snapshot_id}: published Parquet inventory mismatch")
    return receipt


def validate_relations(tables, definitions, manifest):
    for child, parent in REFERENCES:
        key, = definitions[parent]["primary_key"]
        target = tables[parent]
        if (child, parent) == ("review", "source_item"):
            target = target.where("classification = 'movie' AND version_id IS NOT NULL")
        child_keys = tables[child].select(key).where(F.col(key).isNotNull())
        if child_keys.join(target.select(key), key, "left_anti").limit(1).count():
            raise ValueError(f"{child}.{key}: missing reference to {parent}")
    batch = tables["batch"].select("batch_id", "snapshot_id", "rule_version", "schema_version",
                                   "status").take(2)
    if (len(batch) != 1 or batch[0].status != "complete"
            or any(batch[0][key] != manifest[key]
                   for key in ("snapshot_id", "batch_id", "rule_version", "schema_version"))):
        raise ValueError("Batch and source manifest identities differ")


def load_snapshot(session, source, warehouse, *, expected_manifest=None):
    source, warehouse = Path(source).resolve(), Path(warehouse).resolve()
    manifest, manifest_hash, definitions = inspect_source(source, expected_manifest=expected_manifest)
    snapshot_id = manifest["snapshot_id"]
    published = warehouse / snapshot_id
    if published.exists():
        return verified_replay(warehouse, snapshot_id, manifest_hash)
    warehouse.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(prefix=".building-", dir=warehouse) as tmp:
        staged = Path(tmp) / "snapshot"
        tables, counts = {}, {}
        for name, definition in definitions.items():
            info = manifest["files"][name]
            frame = (session.read.schema(entity_schema(definition)).option("mode", "FAILFAST")
                     .json((source / info["path"]).as_uri()))
            location = (staged / name).as_uri()
            frame.write.option("compression", "snappy").parquet(location)
            table = session.read.parquet(location)
            counts_row = table.agg(F.count("*").alias("rows"),
                                   F.countDistinct(*definition["primary_key"]).alias("keys")).first()
            if counts_row.rows != info["rows"] or counts_row.keys != counts_row.rows:
                raise ValueError(f"{name}: Parquet row or primary key count mismatch")
            tables[name], counts[name] = table, counts_row.rows
        validate_relations(tables, definitions, manifest)
        receipt = {
            "snapshot_id": snapshot_id, "schema_version": manifest["schema_version"],
            "rule_version": manifest["rule_version"], "source_manifest_sha256": manifest_hash,
            "loaded_at": datetime.now(timezone.utc).isoformat(), "spark_version": session.version,
            "format": "parquet", "compression": "snappy", "counts": counts,
            "rejected_rows": 0, "files": parquet_inventory(staged),
        }
        (staged / "receipt.json").write_text(json.dumps(receipt, indent=2) + "\n", encoding="utf-8")
        try:
            staged.rename(published)
        except OSError as error:
            if error.errno not in (errno.EEXIST, errno.ENOTEMPTY) or not published.is_dir():
                raise
            return verified_replay(warehouse, snapshot_id, manifest_hash)
        return receipt


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", required=True, type=Path)
    parser.add_argument("--warehouse", required=True, type=Path)
    parser.add_argument("--expected-manifest", type=Path,
                        help="verify the source manifest against this frozen copy before reading any JSONL")
    parser.add_argument("--master")
    args = parser.parse_args()
    with open_session(args.master, "movie-snapshot-load") as session:
        receipt = load_snapshot(session, args.source, args.warehouse, expected_manifest=args.expected_manifest)
    print(json.dumps(receipt, indent=2))


if __name__ == "__main__":
    main()
