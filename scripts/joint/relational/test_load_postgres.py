"""PostgreSQL-only smoke tests. Supply a disposable RELATIONAL_TEST_DSN."""
import hashlib
import json
import os
import tempfile
import unittest
from pathlib import Path
from uuid import uuid4

from etl.pipeline import build_snapshot


FIXTURE = Path(__file__).resolve().parents[3] / "tests" / "fixtures" / "integration"


@unittest.skipUnless(os.getenv("RELATIONAL_TEST_DSN"), "requires an isolated PostgreSQL database")
class BulkPostgresTests(unittest.TestCase):
    def setUp(self):
        import psycopg2
        from relational.runtime import schema_name

        work = tempfile.TemporaryDirectory()
        self.addCleanup(work.cleanup)
        self.sid = "fixture-bulk-" + uuid4().hex
        self.schema = schema_name(self.sid)
        self.source = Path(work.name) / self.sid
        build_snapshot(FIXTURE / "snap.txt", FIXTURE / "catalog.json", self.source, self.sid)
        self.conn = psycopg2.connect(os.environ["RELATIONAL_TEST_DSN"])
        self.addCleanup(self.conn.close)

    def change(self, table, mutate):
        path = self.source / (table + ".jsonl")
        rows = [json.loads(line) for line in path.read_bytes().splitlines()]
        mutate(rows)
        path.write_bytes("".join(json.dumps(row) + "\n" for row in rows).encode())
        manifest = self.source / "manifest.json"
        data = json.loads(manifest.read_bytes())
        data["files"][table]["sha256"] = hashlib.sha256(path.read_bytes()).hexdigest()
        manifest.write_text(json.dumps(data), encoding="utf-8")

    def assert_unpublished(self):
        with self.conn, self.conn.cursor() as cursor:
            cursor.execute("SELECT 1 FROM pg_namespace WHERE nspname = %s", (self.schema,))
            self.assertIsNone(cursor.fetchone())

    def remove_test_schema(self):
        from psycopg2 import sql

        with self.conn, self.conn.cursor() as cursor:
            cursor.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(self.schema)))

    def test_same_constraints_replay_and_all_queries(self):
        from relational.load import load_snapshot
        from relational.query import RelationalAdapter
        from scripts.joint.relational.load_postgres import load_postgres

        result = load_postgres(self.conn, self.source)
        self.addCleanup(self.remove_test_schema)
        extra = result.pop("local_bulk_import")
        self.assertEqual(len(extra["keys_built"]), 11)
        self.assertGreaterEqual(extra["constraints_verified"], 38)
        self.assertEqual(result, load_snapshot(self.conn, self.source))
        with self.assertRaisesRegex(ValueError, "schema exists"):
            load_postgres(self.conn, self.source)
        adapter = RelationalAdapter(self.conn, self.sid)
        cases = json.loads((FIXTURE / "query_cases.json").read_bytes())
        self.assertEqual(len(cases), 20)
        for case in cases:
            with self.subTest(query_id=case["query_id"]):
                actual = adapter.execute(case["query_id"], case["params"], self.sid)
                self.assertEqual(actual["status"], "ok")
                for field in ("columns", "rows", "coverage"):
                    self.assertEqual(actual[field], case[field])

    def test_duplicate_primary_key_rolls_back(self):
        from psycopg2.errors import UniqueViolation
        from scripts.joint.relational.load_postgres import load_postgres

        self.change("source_record", lambda rows: rows[0].update(source_record_id=rows[1]["source_record_id"]))
        with self.assertRaises(UniqueViolation):
            load_postgres(self.conn, self.source)
        self.assert_unpublished()

    def test_missing_foreign_key_rolls_back(self):
        from psycopg2.errors import ForeignKeyViolation
        from scripts.joint.relational.load_postgres import load_postgres

        self.change("lineage_link", lambda rows: rows[0].update(event_id="missing-event"))
        with self.assertRaises(ForeignKeyViolation):
            load_postgres(self.conn, self.source)
        self.assert_unpublished()

    def test_missing_lineage_target_rolls_back(self):
        from scripts.joint.relational.load_postgres import load_postgres

        self.change("lineage_link", lambda rows: rows[0].update(entity_id="missing-entity"))
        with self.assertRaisesRegex(ValueError, "Lineage link missing"):
            load_postgres(self.conn, self.source)
        self.assert_unpublished()

    def test_changed_manifest_rolls_back(self):
        from scripts.joint.relational.load_postgres import load_postgres

        def modify_manifest(event):
            if event.get("entity") == "batch":
                with (self.source / "manifest.json").open("ab") as stream:
                    stream.write(b"\n")

        with self.assertRaisesRegex(ValueError, "manifest changed"):
            load_postgres(self.conn, self.source, modify_manifest)
        self.assert_unpublished()
