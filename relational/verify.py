"""Save environment, load receipt and all 20 fixture comparisons as reviewable evidence."""
import argparse
import json
import platform
import sys
from datetime import datetime, timezone
from pathlib import Path

import psycopg2

from relational.load import load_snapshot
from relational.query import RelationalAdapter
from relational.runtime import connect


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", required=True, type=Path)
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()
    cases = json.loads((Path(__file__).resolve().parents[1] / "tests/fixtures/integration/query_cases.json")
                      .read_text(encoding="utf-8"))
    connection = connect()
    try:
        receipt = load_snapshot(connection, args.source)
        adapter = RelationalAdapter(connection, receipt["snapshot_id"])
        results = []
        for case in cases:
            actual = adapter.execute(case["query_id"], case["params"], receipt["snapshot_id"])
            passed = (actual["status"] == "ok" and not actual["truncated"]
                      and all(actual[k] == case[k] for k in ("columns", "rows", "coverage")))
            results.append(dict(query_id=case["query_id"], params=case["params"], passed=passed, actual=actual))
    finally:
        connection.close()
    report = dict(checked_at=datetime.now(timezone.utc).isoformat(), dataset="artificial integration fixture",
                  python=sys.version, platform=platform.platform(), driver=psycopg2.__version__,
                  receipt=receipt, cases=results, passed=all(r["passed"] for r in results))
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(dict(passed=report["passed"], queries=len(results), output=str(args.output))))
    return 0 if report["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
