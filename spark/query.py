"""Execute a registered query on one published snapshot."""
import argparse
import json
import logging
import math
import re
from datetime import datetime, timezone
from pathlib import Path
from threading import Lock
from time import perf_counter

from spark.load import read_receipt
from spark.query_sql import COVERAGE, MOVIE_REVIEWS, QUERIES
from spark.runtime import open_session
from spark.snapshot_schema import check_snapshot_id
from spark.summary import read_summary, summary_directory


OPTIONAL = {"year", "year_start", "year_end", "weekday", "start", "end"}
COUNT_PARAMS = {"min_movies", "min_positive_count", "top_k"}
INT_MAX = 2**31 - 1


def validate_params(query_id, params, snapshot_id):
    if not isinstance(query_id, str) or query_id not in QUERIES or not isinstance(params, dict):
        raise ValueError("Expected a registered query_id and a parameter object")
    allowed = set(re.findall(r":([a-z_]+)", QUERIES[query_id]))
    if query_id == "Q17":
        allowed.add("snapshot_id")
    if params.keys() - allowed:
        raise ValueError("Unexpected parameter for this query")
    defaults = {"min_movies": 1, "min_positive_count": 1, "min_score": 3, "top_k": 100}
    optional = OPTIONAL.copy()
    if query_id in ("Q13", "Q16"):
        optional.add("genre_id")
    if query_id == "Q16":
        optional.update(("director_id", "actor_id", "min_score"))
        defaults.pop("min_score")
    values = {}
    for key in allowed:
        value = params.get(key, defaults.get(key))
        if key == "snapshot_id":
            if params.get(key, snapshot_id) != snapshot_id:
                raise ValueError("Conflicting snapshot_id")
            continue
        if value is None and key in optional:
            values[key] = None
            continue
        if key in COUNT_PARAMS or key in ("year", "year_start", "year_end", "weekday"):
            maximum = 7 if key == "weekday" else INT_MAX
            if type(value) is not int or not 1 <= value <= maximum:
                raise ValueError(f"{key} must be a positive integer in range")
        elif key == "min_score":
            if type(value) not in (int, float) or not math.isfinite(value):
                raise ValueError("min_score must be finite")
            value = float(value)
        elif key in ("start", "end"):
            if not isinstance(value, str):
                raise ValueError(f"{key} must be an ISO date or timestamp")
            instant = datetime.fromisoformat(value.replace("Z", "+00:00"))
            if instant.tzinfo is None:
                instant = instant.replace(tzinfo=timezone.utc)
            value = instant.astimezone(timezone.utc).isoformat()
        elif not isinstance(value, str) or (not value and key != "title"):
            raise ValueError(f"{key} requires a string value")
        values[key] = value
    for lower, upper in (("start", "end"), ("year_start", "year_end")):
        if values.get(lower) is not None and values.get(upper) is not None and values[lower] > values[upper]:
            raise ValueError(f"{lower} exceeds {upper}")
    return values


class SparkAdapter:
    """One adapter per snapshot; independent SQL views share the caller's SparkContext."""

    def __init__(self, session, warehouse, snapshot_id, *, layout="baseline"):
        if layout not in ("baseline", "materialized"):
            raise ValueError("Unknown Spark warehouse layout")
        self.layout = layout
        self.session = session.newSession()
        self.session.conf.set("spark.sql.session.timeZone", "UTC")
        self.warehouse = Path(warehouse).resolve()
        self.snapshot_id = check_snapshot_id(snapshot_id)
        self.receipt = None
        self._setup = Lock()

    def prepare(self):
        with self._setup:
            if self.receipt is not None:
                return
            receipt = read_receipt(self.warehouse, self.snapshot_id)
            for name in ("movie", "version", "source_item", "review", "credit", "movie_genre",
                         "source_record", "lineage_link", "lineage_event"):
                location = self.warehouse / self.snapshot_id / name
                self.session.read.parquet(location.as_uri()).createOrReplaceTempView(name)
            if self.layout == "materialized":
                read_summary(self.warehouse, receipt)
                location = summary_directory(self.warehouse, receipt) / "movie_reviews"
                reviews = self.session.read.parquet(location.as_uri())
            else:
                reviews = self.session.sql(MOVIE_REVIEWS)
            reviews.createOrReplaceTempView("movie_reviews")
            self.receipt = receipt

    def execute(self, query_id, params, snapshot_id, limit=100):
        result = {"engine": "spark", "query_id": query_id, "snapshot_id": snapshot_id, "schema_version": None,
                  "status": "error", "columns": [], "rows": [], "row_count": 0, "truncated": False,
                  "execution_ms": None, "coverage": {}, "error": None}
        if snapshot_id != self.snapshot_id:
            result["error"] = {"code": "SNAPSHOT_NOT_FOUND", "message": "Snapshot is not bound to this adapter"}
            return result
        try:
            if type(limit) is not int or not 1 <= limit < INT_MAX:
                raise ValueError("limit must be a positive integer below 2147483647")
            values = validate_params(query_id, params, snapshot_id)
        except (ValueError, OverflowError) as exc:
            result["error"] = {"code": "INVALID_PARAMS", "message": str(exc)}
            return result
        try:
            self.prepare()
            result["schema_version"] = self.receipt["schema_version"]
            started = perf_counter()
            frame = self.session.sql(QUERIES[query_id], args=values)
            columns = frame.columns
            rows = frame.limit(limit + 1).collect()
            coverage = {}
            if query_id in COVERAGE:
                coverage = self.session.sql(COVERAGE[query_id], args=values).first().asDict()
            result.update(status="ok", columns=columns, rows=[list(r) for r in rows[:limit]],
                          truncated=len(rows) > limit, row_count=min(len(rows), limit), coverage=coverage,
                          execution_ms=(perf_counter() - started) * 1000)
        except FileNotFoundError:
            result["error"] = {"code": "SNAPSHOT_NOT_FOUND", "message": "Missing published snapshot"}
        except TimeoutError:
            result.update(status="timeout", error={"code": "QUERY_TIMEOUT", "message": "Query timed out"})
        except ConnectionError:
            result["error"] = {"code": "ENGINE_UNAVAILABLE", "message": "Spark is unavailable"}
        except Exception:
            result["error"] = {"code": "INTERNAL_ERROR", "message": "Spark could not complete the query"}
            # The response is safe to publish; retain engine diagnostics in the driver's log.
            logging.getLogger(__name__).exception("Failed executing %s", query_id)
        return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--warehouse", required=True)
    parser.add_argument("--snapshot-id", required=True)
    parser.add_argument("--query-id", required=True, choices=sorted(QUERIES))
    parser.add_argument("--params", default="{}", type=json.loads)
    parser.add_argument("--limit", type=int, default=100)
    parser.add_argument("--master")
    parser.add_argument("--layout", choices=("baseline", "materialized"), default="baseline")
    args = parser.parse_args()
    with open_session(args.master, "movie-query") as session:
        adapter = SparkAdapter(session, args.warehouse, args.snapshot_id, layout=args.layout)
        result = adapter.execute(args.query_id, args.params, args.snapshot_id, args.limit)
        print(json.dumps(result, ensure_ascii=False, indent=2))
        return 0 if result["status"] == "ok" else 1


if __name__ == "__main__":
    raise SystemExit(main())
