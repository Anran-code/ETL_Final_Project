"""Run against an isolated real openGauss database (RELATIONAL_TEST_DSN)."""
import hashlib
import json
import os
import tempfile
import unittest
import uuid
from pathlib import Path
from unittest.mock import patch

from etl.pipeline import build_snapshot

FIXTURE = Path(__file__).parent / "fixtures/integration"


@unittest.skipUnless(os.getenv("RELATIONAL_TEST_DSN"), "requires RELATIONAL_TEST_DSN and openGauss")
class RelationalTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        import psycopg2
        from relational.load import load_snapshot
        from relational.query import RelationalAdapter

        cls.connection = psycopg2.connect(os.environ["RELATIONAL_TEST_DSN"])
        cls.addClassCleanup(cls.connection.close)
        cls.temporary = tempfile.TemporaryDirectory()
        cls.addClassCleanup(cls.temporary.cleanup)
        cls.root = Path(cls.temporary.name)
        cls.snapshots = []
        cls.addClassCleanup(cls.clean_schemas)
        cls.source, cls.sid = cls.make_source()
        cls.receipt = load_snapshot(cls.connection, cls.source)
        cls.adapter = RelationalAdapter(cls.connection, cls.sid)

    @classmethod
    def clean_schemas(cls):
        from psycopg2 import sql
        from relational.runtime import schema_name
        with cls.connection, cls.connection.cursor() as cursor:
            for sid in cls.snapshots:
                cursor.execute(sql.SQL("DROP SCHEMA IF EXISTS {} CASCADE").format(sql.Identifier(schema_name(sid))))

    @classmethod
    def make_source(cls):
        sid = "test-a-" + uuid.uuid4().hex
        cls.snapshots.append(sid)
        source = cls.root / sid
        build_snapshot(FIXTURE / "snap.txt", FIXTURE / "catalog.json", source, sid)
        return source, sid

    @staticmethod
    def rewrite(source, name, mutate):
        path = source / f"{name}.jsonl"
        rows = [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines()]
        mutate(rows)
        raw = "".join(json.dumps(row, ensure_ascii=False) + "\n" for row in rows).encode("utf-8")
        path.write_bytes(raw)
        manifest_path = source / "manifest.json"
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        manifest["files"][name].update(rows=len(rows), sha256=hashlib.sha256(raw).hexdigest())
        manifest["counts"][name] = len(rows)
        manifest_path.write_text(json.dumps(manifest), encoding="utf-8")

    def test_all_twenty_queries(self):
        cases = json.loads((FIXTURE / "query_cases.json").read_text(encoding="utf-8"))
        self.assertEqual(len(cases), 20)
        for case in cases:
            with self.subTest(query=case["query_id"]):
                result = self.adapter.execute(case["query_id"], case["params"], self.sid)
                self.assertEqual(result["status"], "ok", result)
                for key in ("columns", "rows", "coverage"):
                    self.assertEqual(result[key], case[key])
                self.assertEqual(result["row_count"], len(case["rows"]))
                self.assertFalse(result["truncated"])
                self.assertGreater(result["execution_ms"], 0)
                for row in result["rows"]:
                    for column, value in zip(result["columns"], row):
                        if column.endswith("_count"):
                            self.assertIs(type(value), int, (column, value))
                json.dumps(result)

    def test_replay_and_tampered_source(self):
        from relational.load import load_snapshot
        self.assertEqual(load_snapshot(self.connection, self.source), self.receipt)
        source, sid = self.make_source()
        load_snapshot(self.connection, source)
        original_person = (source / "person.jsonl").read_bytes()
        (source / "person.jsonl").write_bytes(original_person + b"\n")
        with self.assertRaises(ValueError):
            load_snapshot(self.connection, source)
        (source / "person.jsonl").write_bytes(original_person)
        self.rewrite(source, "person", lambda rows: rows[0].update(canonical_name="changed"))
        with self.assertRaisesRegex(ValueError, "different manifest"):
            load_snapshot(self.connection, source)

    def test_unicode_title_search_and_basic_date_match_independent_answers(self):
        from benchmarks.reference import Reference
        from relational.load import load_snapshot
        from relational.query import RelationalAdapter
        source, sid = self.make_source()
        def mutate(rows):
            for row in rows:
                if row['movie_id'] == 'm1':
                    row.update(canonical_title='AMÉLIE', release_date='20201201')
        self.rewrite(source, 'movie', mutate)
        load_snapshot(self.connection, source)
        adapter = RelationalAdapter(self.connection, sid)
        reference = Reference(source, [])
        for request in [dict(query_id='Q02', params={}), dict(query_id='Q03', params={}),
                        dict(query_id='Q05', params={'title': 'amélie'}),
                        dict(query_id='Q05', params={'title': ''}),
                        dict(query_id='Q05', params={'title': '%'}),
                        dict(query_id='Q05', params={'title': "' OR 1=1 --"})]:
            with self.subTest(request=request):
                result = adapter.execute(request['query_id'], request['params'], sid)
                self.assertEqual(result['status'], 'ok', result)
                self.assertEqual(result['rows'], reference.answer(request)['rows'])
        self.assertEqual(adapter.execute('Q05', {'title': 'amélie'}, sid)['rows'], [['m1', 'AMÉLIE', 2]])
        limited = adapter.execute('Q05', {'title': ''}, sid, 1)
        self.assertEqual(limited['row_count'], 1)
        self.assertTrue(limited['truncated'])

    def test_copy_and_insert_preserve_text_and_nulls(self):
        from psycopg2 import sql
        from relational.load import load_snapshot
        from relational.runtime import schema_name
        special = "中文\tquote'\"\\N\\.\nsecond\rline\\end"
        for method in ("copy", "insert"):
            with self.subTest(method=method):
                source, sid = self.make_source()
                self.rewrite(source, "review", lambda rows: rows[0].update(
                    summary=special, text="", profile_name_raw=None))
                receipt = load_snapshot(self.connection, source, method=method)
                self.assertEqual(receipt["load_method"], method)
                with self.connection, self.connection.cursor() as cursor:
                    cursor.execute(sql.SQL("SELECT summary, text, profile_name_raw FROM {}.review WHERE summary=%s")
                                   .format(sql.Identifier(schema_name(sid))), (special,))
                    self.assertEqual(cursor.fetchone(), (special, "", None))

    def test_optimization_roundtrip_matches_all_twenty_answers(self):
        from relational.load import load_snapshot
        from relational.optimize import configure, current_layout
        from relational.query import RelationalAdapter
        source, sid = self.make_source()
        load_snapshot(self.connection, source)
        adapter = RelationalAdapter(self.connection, sid)
        cases = json.loads((FIXTURE / 'query_cases.json').read_text(encoding='utf-8'))
        for layout in ('optimized', 'baseline', 'optimized'):
            evidence = configure(self.connection, sid, layout)
            self.assertTrue(evidence['changed'])
            with self.connection, self.connection.cursor() as cursor:
                self.assertEqual(current_layout(cursor, sid), layout)
            self.assertFalse(configure(self.connection, sid, layout)['changed'])
            for case in cases:
                result = adapter.execute(case['query_id'], case['params'], sid)
                self.assertEqual(result['status'], 'ok', result)
                for key in ('columns', 'rows', 'coverage'):
                    self.assertEqual(result[key], case[key], (layout, case['query_id'], key))

    def test_empty_entities_and_self_collaboration(self):
        from relational.load import load_snapshot
        from relational.query import RelationalAdapter
        source, sid = self.make_source()
        self.rewrite(source, "credit", lambda rows: rows.append(
            dict(movie_id="m1", person_id="a", role="director", is_lead=None)))
        load_snapshot(self.connection, source)
        rows = RelationalAdapter(self.connection, sid).execute("Q12", {}, sid)["rows"]
        self.assertNotIn(["a", "a", 1], rows)
        self.assertIn(["a", "b", 1], rows)
        sid = "test-a-" + uuid.uuid4().hex
        self.snapshots.append(sid)
        empty_input, empty_catalog = self.root / "empty.txt", self.root / "empty.json"
        empty_input.write_text("", encoding="utf-8")
        empty_catalog.write_text('{"sources": []}', encoding="utf-8")
        empty_source = self.root / sid
        build_snapshot(empty_input, empty_catalog, empty_source, sid)
        receipt = load_snapshot(self.connection, empty_source)
        self.assertEqual(receipt["counts"]["movie"], 0)
        adapter = RelationalAdapter(self.connection, sid)
        self.assertEqual(adapter.execute("Q17", {}, sid)["rows"], [[0, 0, 0, 0]])
        self.assertEqual(adapter.execute("Q09", {}, sid)["rows"], [])

    def test_bad_packages_rollback_and_leave_existing_snapshot_usable(self):
        from relational.load import load_snapshot
        from relational.runtime import schema_name
        for name, mutate in [
            ("movie", lambda rows: rows.append(rows[0].copy())),
            ("version", lambda rows: rows[0].update(movie_id="missing")),
            ("credit", lambda rows: rows.append(rows[0].copy())),
            ("movie_genre", lambda rows: rows.append(rows[0].copy())),
            ("review", lambda rows: rows[0].update(score=9)),
            ("review", lambda rows: rows[0].update(user_id="missing")),
            ("review", lambda rows: rows[0].update(source_record_id=rows[1]["source_record_id"])),
            ("lineage_link", lambda rows: rows[0].update(entity_id="missing")),
            ("movie", lambda rows: rows[0].update(first_seen_at="2026-01-01")),
            ("movie", lambda rows: rows[0].update(movie_id=1)),
        ]:
            with self.subTest(entity=name, mutate=mutate):
                source, sid = self.make_source()
                self.rewrite(source, name, mutate)
                with self.assertRaises(ValueError):
                    load_snapshot(self.connection, source)
                with self.connection, self.connection.cursor() as cursor:
                    cursor.execute("SELECT 1 FROM information_schema.schemata WHERE schema_name=%s", (schema_name(sid),))
                    self.assertIsNone(cursor.fetchone())
        self.assertEqual(self.adapter.execute("Q01", {}, self.sid)["status"], "ok")

    def test_missing_precision_no_reviews_threshold_utc_and_exclusive_end(self):
        from relational.load import load_snapshot
        from relational.query import RelationalAdapter
        source, sid = self.make_source()
        def extra(rows):
            rows.append(dict(rows[0], movie_id="m3", canonical_title="No reviews", release_year=2021,
                             release_date=None, release_precision="year",
                             first_seen_at="2026-12-03T00:30:00+08:00"))
            rows.append(dict(rows[0], movie_id="m4", canonical_title="Unknown date", release_year=None,
                             release_date=None, release_precision=None))
        self.rewrite(source, "movie", extra)
        self.rewrite(source, "review", lambda rows: rows[1].update(score=1))
        load_snapshot(self.connection, source)
        adapter = RelationalAdapter(self.connection, sid)
        q = lambda query, params: adapter.execute(query, params, sid)
        self.assertEqual(q("Q02", {})["coverage"], {"excluded_insufficient_date_precision": 2})
        self.assertEqual(q("Q01", {"year_start": 2020, "year_end": 2021})["rows"], [[2020, 2]])
        self.assertEqual(q("Q09", {})["rows"], [["m2", 4.0, 1]])
        self.assertEqual(q("Q09", {})["coverage"], {"excluded_movies_without_reviews": 2})
        rows = q("Q16", {})["rows"]
        self.assertEqual(rows[2][2:], [None, 0])
        self.assertEqual(q("Q04", {"start": "2026-12-02", "end": "2026-12-03"})["rows"], [[3, 2]])
        self.assertEqual(q("Q04", {"start": "2026-12-03", "end": "2026-12-04"})["rows"], [])

    def test_classification_counts_and_multiple_provenance_events(self):
        from relational.load import load_snapshot
        from relational.query import RelationalAdapter
        source, sid = self.make_source()
        def reclassify_duplicate(rows):
            next(row for row in rows if row["final_status"] == "duplicate").update(
                source_item_id="snap:B000000005")
        self.rewrite(source, "source_record", reclassify_duplicate)
        events = [json.loads(line) for line in (source / "lineage_event.jsonl").read_text(encoding="utf-8").splitlines()]
        event = next(row for row in events if row["operation"] == "source_to_version")
        links = [json.loads(line) for line in (source / "lineage_link.jsonl").read_text(encoding="utf-8").splitlines()]
        links = [dict(row, event_id="event:second-evidence") for row in links if row["event_id"] == event["event_id"]]
        self.rewrite(source, "lineage_event", lambda rows: rows.append(dict(event, event_id="event:second-evidence")))
        self.rewrite(source, "lineage_link", lambda rows: rows.extend(links))
        load_snapshot(self.connection, source)
        adapter = RelationalAdapter(self.connection, sid)
        self.assertEqual(adapter.execute("Q17", {}, sid)["rows"], [[1, 2, 1, 1]])
        provenance = adapter.execute("Q20", {"movie_id": "m1"}, sid)["rows"]
        self.assertEqual(len(provenance), 4)
        self.assertEqual(len({row[2] for row in provenance}), 3)
        self.assertEqual(adapter.execute("Q19", {"series_id": "series_demo"}, sid)["rows"][0], ["m1", 2, 3, 2])

    def test_params_literal_search_limits_timeout_and_offline(self):
        import psycopg2
        from relational.query import RelationalAdapter
        from relational.query_sql import QUERIES
        q = lambda query, params, limit=100: self.adapter.execute(query, params, self.sid, limit)
        for query, params in [("QXX", {}), ("Q05", {"title": 3}), ("Q01", {"year_start": True}),
                              ("Q09", {"min_score": float("nan")}), ("Q11", {"top_k": 0}),
                              ("Q17", {"snapshot_id": "other"}), ("Q05", {"title": "x", "sql": "x"}),
                              ("Q04", {"start": "bad"}), ("Q01", {"year_start": 2021, "year_end": 2020})]:
            result = q(query, params)
            self.assertEqual(result["error"]["code"], "INVALID_PARAMS", result)
            self.assertIsNone(result["execution_ms"])
        self.assertEqual(q("Q01", {}, True)["error"]["code"], "INVALID_PARAMS")
        self.assertEqual(q("Q05", {"title": "%' OR 1=1 --"})["rows"], [])
        self.assertTrue(q("Q05", {"title": ""}, 1)["truncated"])
        self.assertFalse(q("Q11", {"top_k": 1}, 1)["truncated"])
        self.assertEqual(q("Q09", {"min_score": 4})["rows"], [])
        self.assertEqual(self.adapter.execute("Q01", {}, "other")["error"]["code"], "SNAPSHOT_NOT_FOUND")
        absent = RelationalAdapter(self.connection, "absent-a-" + uuid.uuid4().hex)
        self.assertEqual(absent.execute("Q01", {}, absent.snapshot_id)["error"]["code"], "SNAPSHOT_NOT_FOUND")
        with patch.dict(QUERIES, Q05="SELECT CAST(:title AS TEXT) AS title FROM pg_sleep(0.1)"):
            timed = RelationalAdapter(self.connection, self.sid, timeout_ms=1).execute("Q05", {"title": "x"}, self.sid)
        self.assertEqual(timed["status"], "timeout", timed)
        self.assertIsNone(timed["execution_ms"])
        self.assertEqual(timed["rows"], [])
        self.assertEqual(q("Q01", {})["status"], "ok")
        closed = psycopg2.connect(os.environ["RELATIONAL_TEST_DSN"])
        closed.close()
        failed = RelationalAdapter(closed, self.sid).execute("Q01", {}, self.sid)
        self.assertEqual(failed["error"]["code"], "ENGINE_UNAVAILABLE")


if __name__ == "__main__":
    unittest.main()
