"""Immutable, snapshot-scoped materialization of the movie review aggregate."""
import errno
import hashlib
import json
import re
from pathlib import Path
from tempfile import TemporaryDirectory
from time import perf_counter

from pyspark.sql import functions as F

from spark.load import parquet_inventory
from spark.query_sql import MOVIE_REVIEWS
from spark.snapshot_schema import check_snapshot_id


def summary_directory(warehouse, receipt):
    snapshot = check_snapshot_id(receipt["snapshot_id"])
    manifest = receipt["source_manifest_sha256"]
    if not isinstance(manifest, str) or not re.fullmatch(r"[a-f0-9]{64}", manifest):
        raise ValueError("Invalid source manifest SHA-256 in load receipt")
    definition = hashlib.sha256(MOVIE_REVIEWS.encode()).hexdigest()
    return Path(warehouse) / ".aggregates" / snapshot / manifest / definition


def read_summary(warehouse, source):
    root = summary_directory(warehouse, source)
    if not (root / "receipt.json").is_file():
        raise ValueError("Build the movie review aggregate for this snapshot first")
    receipt = json.loads((root / "receipt.json").read_text(encoding="utf-8"))
    if (receipt["snapshot_id"] != source["snapshot_id"]
            or receipt["source_manifest_sha256"] != source["source_manifest_sha256"]
            or receipt["definition_sha256"] != root.name
            or not receipt["files"] or receipt["files"] != parquet_inventory(root)):
        raise ValueError("Movie review aggregate failed verification")
    return receipt


def build_summary(adapter):
    """Build from immutable base relations, then publish the verified directory."""
    adapter.prepare()
    source = adapter.receipt
    root = summary_directory(adapter.warehouse, source)
    if root.exists():
        return read_summary(adapter.warehouse, source)
    root.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(prefix=".building-", dir=root.parent) as tmp:
        started = perf_counter()
        staged = Path(tmp) / "aggregate"
        uri = (staged / "movie_reviews").as_uri()
        frame = adapter.session.sql(MOVIE_REVIEWS)
        frame.write.option("compression", "snappy").parquet(uri)
        counts = adapter.session.read.parquet(uri).agg(
            F.count("*").alias("movies"),
            F.countDistinct("movie_id").alias("unique_movies"),
            F.coalesce(F.sum("review_count"), F.lit(0)).alias("reviews"),
        ).first()
        if counts.movies != counts.unique_movies or counts.reviews != source["counts"]["review"]:
            raise ValueError("Aggregate changed the number of reviews or duplicated a movie")
        files = parquet_inventory(staged)
        receipt = {
            "snapshot_id": source["snapshot_id"],
            "source_manifest_sha256": source["source_manifest_sha256"],
            "definition_sha256": root.name, "movie_rows": counts.movies,
            "reviews": counts.reviews, "files": files,
            "build_and_check_ms": (perf_counter() - started) * 1000,
        }
        (staged / "receipt.json").write_text(json.dumps(receipt, indent=2), encoding="utf-8")
        try:
            staged.rename(root)
        except OSError as error:
            if error.errno not in (errno.EEXIST, errno.ENOTEMPTY) or not root.is_dir():
                raise
            return read_summary(adapter.warehouse, source)
        return receipt
