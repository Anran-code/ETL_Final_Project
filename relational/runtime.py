"""Connections are configured through libpq environment variables, never logged."""
import hashlib
import os
import re

import psycopg2


def check_snapshot_id(value):
    if not isinstance(value, str) or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,79}", value):
        raise ValueError("Invalid snapshot_id")
    return value


def schema_name(snapshot_id):
    return "rel_" + hashlib.sha256(check_snapshot_id(snapshot_id).encode()).hexdigest()[:32]


def connect():
    # libpq also supports PGHOST/PGPORT/PGDATABASE/PGUSER/PGPASSWORD/PGSSLMODE.
    return psycopg2.connect(os.getenv("RELATIONAL_DSN", ""), connect_timeout=10,
                            application_name="etl-relational")


def check_database(cursor):
    cursor.execute("SELECT version(), current_setting('server_encoding'), '' IS NULL")
    version, encoding, empty_is_null = cursor.fetchone()
    if encoding != "UTF8" or empty_is_null:
        raise ValueError("Requires UTF8 and preserved empty strings; create openGauss database with DBCOMPATIBILITY 'PG'")
    return version
