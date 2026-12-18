import json
import tempfile
import unittest
from contextlib import redirect_stdout
from io import StringIO
from pathlib import Path

from scripts.verify_spark_workers import main


def application(app_id, name, workers, successful):
    events = [{"Event": "SparkListenerLogStart", "Spark Version": "3.5.5"},
              {"Event": "SparkListenerApplicationStart", "App ID": app_id, "App Name": name,
               "User": "private-user"},
              {"Event": "SparkListenerEnvironmentUpdate", "Spark Properties": {"private-key": "private-value"}}]
    for executor, host in workers:
        events.append({"Event": "SparkListenerExecutorAdded", "Executor ID": executor, "Executor Info": {"Host": host}})
    for executor in successful:
        events.append(task(executor, "Success"))
    return events + [{"Event": "SparkListenerApplicationEnd"}]


def task(executor, reason):
    return {"Event": "SparkListenerTaskEnd", "Task Info": {"Executor ID": executor},
            "Task End Reason": {"Reason": reason}}


class SparkWorkerTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.events = Path(temp.name) / "events"
        self.events.mkdir()
        self.output = Path(temp.name) / "evidence.json"

    def publish(self, name, events):
        (self.events / name).write_text("".join(json.dumps(event) + "\n" for event in events), encoding="utf-8")

    def check(self, *extra):
        with redirect_stdout(StringIO()):
            result = main(["--event-dir", str(self.events), "--output", str(self.output), *extra])
        return result, json.loads(self.output.read_bytes())

    def test_evidence_joins_successes_to_each_registered_host_and_omits_private_fields(self):
        workers = [("0", "worker-a"), ("1", "worker-b"), ("2", "idle")]
        for app, name in [("app-1", "load"), ("app-2", "query")]:
            events = application(app, name, workers, ["0", "1", "1", "driver"])
            events.insert(-1, task("0", "ExceptionFailure"))
            self.publish(app, events)
        (self.events / ".app-1.crc").write_bytes(b"checksum")
        result, report = self.check("--require-app-name", "load", "--require-app-name", "query")
        self.assertEqual(result, 0)
        self.assertNotIn("private", self.output.read_text(encoding="utf-8"))
        for row in report["applications"]:
            self.assertEqual(row["successful_host_count"], 2)
            self.assertEqual({e["host"]: e["successful_tasks"] for e in row["executors"]},
                             {"worker-a": 1, "worker-b": 2, "idle": 0})
        self.assertEqual(self.check("--require-app-name", "missing")[0], 1)

    def test_tasks_cannot_be_combined_across_apps_or_executors_on_one_host(self):
        self.publish("app-1", application("app-1", "load", [("0", "a"), ("1", "a")], ["0", "1"]))
        self.publish("app-2", application("app-2", "query", [("0", "b"), ("1", "c")], ["0", "missing"]))
        result, report = self.check()
        self.assertEqual(result, 1)
        self.assertTrue(all(not app["passed"] for app in report["applications"]))
        self.assertEqual([a["successful_host_count"] for a in report["applications"]], [1, 1])

    def test_each_benchmark_report_needs_its_own_completed_application(self):
        args = []
        for app_id in ("app-1", "app-2"):
            report = self.output.parent / f"{app_id}.json"
            report.write_text(json.dumps({"spark_environment": {"application_id": app_id}}), encoding="utf-8")
            args.extend(["--benchmark-report", str(report)])
            self.publish(app_id, application(app_id, "three-engine-benchmark", [("0", "a"), ("1", "b")], ["0", "1"]))
        self.assertEqual(self.check(*args)[0], 0)
        self.assertEqual(self.check(*args[:2], *args[:2])[0], 1)
        (self.events / "app-2").unlink()
        self.assertEqual(self.check(*args)[0], 1)
        report.write_text("{}", encoding="utf-8")
        self.assertEqual(self.check(*args)[0], 1)

    def test_spark_only_report_must_match_its_own_application_type_and_id(self):
        self.publish("app-1", application("app-1", "movie-benchmark", [("0", "a"), ("1", "b")], ["0", "1"]))
        report = self.output.parent / "spark-full.json"
        args = ["--benchmark-report", str(report)]
        env = {"application_id": "app-1"}
        report.write_text(json.dumps({"environment": env}), encoding="utf-8")
        self.assertEqual(self.check(*args)[0], 0)
        self.assertEqual(self.check(*args, *args)[0], 1)
        for invalid in ({"spark_environment": env}, {"spark_environment": env, "environment": env},
                        {"environment": {"application_id": "app-2"}}):
            report.write_text(json.dumps(invalid), encoding="utf-8")
            self.assertEqual(self.check(*args)[0], 1)

    def test_probe_or_failed_task_cannot_stand_in_for_query_work(self):
        events = application("app-1", "movie-benchmark", [("0", "a"), ("1", "b")], [])
        events[-1:-1] = [
            {"Event": "SparkListenerJobStart", "Stage IDs": [1], "Properties": {}},
            {**task("1", "Success"), "Stage ID": 1},
            {"Event": "SparkListenerJobStart", "Stage IDs": [2, 3],
             "Properties": {"spark.jobGroup.id": "benchmark-123"}},
            {**task("0", "Success"), "Stage ID": 2},
            {**task("1", "ExceptionFailure"), "Stage ID": 3},
        ]
        self.publish("app-1", events)
        self.assertEqual(self.check()[0], 0)
        self.assertEqual(self.check("--require-query-workers")[0], 1)
        events.insert(-1, {**task("1", "Success"), "Stage ID": 3})
        self.publish("app-1", events)
        result, report = self.check("--require-query-workers")
        self.assertEqual(result, 0)
        self.assertEqual([e["successful_query_tasks"] for e in report["applications"][0]["executors"]], [1, 1])

    def test_incomplete_rolling_and_truncated_logs_fail(self):
        events = application("app-1", "load", [("0", "a"), ("1", "b")], ["0", "1"])
        self.publish("app-1", events[:-1])
        self.publish("app-2.inprogress", events)
        (self.events / "eventlog_v2_app-3").mkdir()
        (self.events / "app-4").write_text("partial json", encoding="utf-8")
        result, report = self.check()
        self.assertEqual(result, 1)
        self.assertEqual(len(report["errors"]), 2)
        self.assertTrue(all(not app["passed"] for app in report["applications"]))
