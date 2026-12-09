"""Record database/runtime capability checks without exposing connection details."""
import argparse
import hashlib
import json
import platform
import sys
from datetime import datetime, timezone
from pathlib import Path

import psycopg2

from relational.runtime import check_database, connect


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--image-digest", default=None)
    args = parser.parse_args()
    connection = connect()
    try:
        with connection, connection.cursor() as cursor:
            cursor.execute("SET TIME ZONE 'UTC'")
            check_database(cursor)
            cursor.execute("SELECT version(), current_setting('server_encoding'), current_setting('TimeZone')")
            version, encoding, tz = cursor.fetchone()
            compatibility = "PostgreSQL native"
            if "opengauss" in version.lower():
                cursor.execute("SHOW sql_compatibility")
                compatibility = cursor.fetchone()[0]
            cursor.execute("SELECT CAST(EXTRACT(ISODOW FROM TIMESTAMP '2026-12-01 00:00:00') AS INTEGER)")
            weekday = cursor.fetchone()[0]
        report = dict(checked_at=datetime.now(timezone.utc).isoformat(), database_version=version,
                      encoding=encoding, query_timezone=tz, iso_tuesday=weekday,
                      python=sys.version, platform=platform.platform(), driver=psycopg2.__version__,
                      image_digest=args.image_digest, empty_strings_preserved=True,
                      sql_compatibility=compatibility,
                      passed=encoding == "UTF8" and weekday == 2)
    finally:
        connection.close()
    args.output.parent.mkdir(parents=True, exist_ok=True)
    root = Path(__file__).resolve().parents[1]
    paths = sorted(p for p in (root / "relational").iterdir() if p.is_file()
                   and (p.suffix in {".py", ".sql", ".yaml", ".txt"} or p.name == ".env.example"))
    paths += [root / "contracts/entities.json", root / "tests/test_relational.py",
              root / "tests/fixtures/integration/query_cases.json"]
    report["source_sha256"] = {p.relative_to(root).as_posix(): hashlib.sha256(p.read_bytes()).hexdigest()
                               for p in paths}
    args.output.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(report))
    return 0 if report["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
