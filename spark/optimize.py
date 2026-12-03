"""Build a movie-level review summary for one published Spark snapshot."""
import argparse
import json

from spark.query import SparkAdapter
from spark.runtime import open_session
from spark.summary import build_summary


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--warehouse", required=True)
    parser.add_argument("--snapshot-id", required=True)
    parser.add_argument("--master")
    args = parser.parse_args()
    with open_session(args.master, "movie-review-aggregate") as session:
        adapter = SparkAdapter(session, args.warehouse, args.snapshot_id)
        print(json.dumps(build_summary(adapter), indent=2))


if __name__ == "__main__":
    main()
