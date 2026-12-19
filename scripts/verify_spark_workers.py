"""Verify successful tasks on distinct executor hosts in completed, uncompressed Spark event logs."""
import argparse
import json
from collections import Counter
from pathlib import Path
from tempfile import NamedTemporaryFile


def inspect_log(path, *, require_query_workers=False):
    hosts, successes = {}, Counter()
    query_stages, query_successes = set(), Counter()
    app_id = app_name = attempt_id = version = None
    ended = False
    errors = []
    line_number = 0
    try:
        with path.open(encoding="utf-8") as stream:
            for line_number, line in enumerate(stream, 1):
                event = json.loads(line)
                kind = event["Event"]
                if kind == "SparkListenerLogStart":
                    version = event["Spark Version"]
                    if not isinstance(version, str):
                        raise ValueError("Invalid Spark version")
                elif kind == "SparkListenerApplicationStart":
                    if app_id is not None:
                        raise ValueError("Multiple applications in one log")
                    app_id = event["App ID"]
                    app_name = event["App Name"]
                    attempt_id = event.get("App Attempt ID")
                    if (not isinstance(app_id, str) or not app_id or not isinstance(app_name, str)
                            or attempt_id is not None and not isinstance(attempt_id, str)):
                        app_id = app_name = attempt_id = None
                        raise ValueError("Invalid application identity")
                elif kind == "SparkListenerApplicationEnd":
                    if ended or app_id is None:
                        raise ValueError("Unexpected application end")
                    ended = True
                elif kind == "SparkListenerJobStart" and require_query_workers:
                    properties = event.get("Properties") or {}
                    group = properties.get("spark.jobGroup.id", "")
                    # Only spark_target.execute sets this group. Exclude the probe and adapter setup.
                    if isinstance(group, str) and group.startswith("benchmark-"):
                        query_stages.update(event["Stage IDs"])
                elif kind == "SparkListenerExecutorAdded":
                    executor = event["Executor ID"]
                    host = event["Executor Info"]["Host"]
                    if not all(isinstance(v, str) and v for v in (executor, host)):
                        raise ValueError("Invalid executor identity")
                    if hosts.setdefault(executor, host) != host:
                        raise ValueError("Conflicting worker hosts for the same executor")
                elif kind == "SparkListenerTaskEnd" and event["Task End Reason"]["Reason"] == "Success":
                    info = event["Task Info"]
                    executor = info["Executor ID"]
                    if not isinstance(executor, str) or not executor:
                        raise ValueError("Missing task executor")
                    if ended:
                        raise ValueError("Task ended after application end")
                    if executor != "driver" and not (info.get("Failed") or info.get("Killed")):
                        successes[executor] += 1
                        if require_query_workers and event["Stage ID"] in query_stages:
                            query_successes[executor] += 1
    except (KeyError, TypeError, ValueError, OSError, AttributeError):
        # Event bodies can contain SQL, credentials, local paths and exception text.
        errors.append(f"Invalid or unreadable Spark event at line {line_number}")

    if not app_id or not ended:
        errors.append("Missing application start or end")
    if successes.keys() - hosts.keys():
        errors.append("A successful task has no matching executor registration")
    executors = [dict(executor_id=executor, host=host, successful_tasks=successes[executor])
                 for executor, host in sorted(hosts.items()) if executor != "driver"]
    used = [e for e in executors if e["successful_tasks"]]
    host_count = len({e["host"].lower().rstrip(".") for e in used})
    if len(used) < 2 or host_count < 2:
        errors.append("Successful tasks must run on at least two executors on distinct worker hosts")
    if require_query_workers:
        for executor in executors:
            executor["successful_query_tasks"] = query_successes[executor["executor_id"]]
        if len({e["host"].lower().rstrip(".") for e in used if e["successful_query_tasks"]}) < 2:
            errors.append("Benchmark queries must complete tasks on two distinct worker hosts")
    return dict(app_id=app_id, app_name=app_name, attempt_id=attempt_id, spark_version=version,
                application_ended=ended, executors=executors, successful_executor_count=len(used),
                successful_host_count=host_count, passed=not errors, errors=errors)


def verify(event_dir, required_names=(), benchmark_reports=(), *, require_query_workers=False):
    errors, applications, identities = [], [], set()
    if not event_dir.is_dir():
        errors.append("Event directory does not exist")
    else:
        for path in sorted(event_dir.iterdir()):
            if (path.name.startswith(".") and path.name.endswith(".crc")) or path.name in ("_SUCCESS", ".DS_Store"):
                continue
            if path.is_dir() or path.suffix in {".inprogress", ".lz4", ".lzf", ".snappy", ".zstd", ".gz"}:
                errors.append(f"Expected a completed, uncompressed, non-rolling event file: {path.name}")
                continue
            app = inspect_log(path, require_query_workers=require_query_workers)
            app["event_file"] = path.name
            identity = (app["app_id"], app["attempt_id"])
            if app["app_id"] and identity in identities:
                errors.append("Duplicate logs for the same application attempt")
            identities.add(identity)
            applications.append(app)
        if not applications:
            errors.append("No completed application event files")
    missing = set(required_names) - {app["app_name"] for app in applications}
    if missing:
        errors.append("Missing required applications: " + ", ".join(sorted(missing)))
    benchmark_ids = {(app["app_name"], app["app_id"]) for app in applications if app["passed"]}
    for report in benchmark_reports:
        try:
            data = json.loads(report.read_bytes())
            if "spark_environment" in data and "environment" not in data:
                name, env = "three-engine-benchmark", data["spark_environment"]
            elif "environment" in data and "spark_environment" not in data:
                name, env = "movie-benchmark", data["environment"]
            else:
                raise ValueError("Ambiguous or missing environment")
            app_id = env["application_id"]
            if not isinstance(app_id, str) or (name, app_id) not in benchmark_ids:
                errors.append(f"No distinct verified Spark application for {report.name}")
            else:
                benchmark_ids.remove((name, app_id))
        except (OSError, ValueError, TypeError, KeyError):
            errors.append(f"Invalid benchmark report: {report.name}")
    return dict(format="spark-worker-verification-v1", passed=not errors and all(a["passed"] for a in applications),
                applications=applications, errors=errors)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--event-dir", type=Path, required=True, help="isolated event logs for this validation run")
    parser.add_argument("--output", type=Path, required=True, help="output JSON evidence")
    parser.add_argument("--require-app-name", action="append", default=[], help="require a named application (repeatable)")
    parser.add_argument("--require-query-workers", action="store_true",
                        help="require successful benchmark job group tasks on both workers in every app")
    parser.add_argument("--benchmark-report", type=Path, action="append", default=[],
                        help="require a distinct verified application for each Spark or three-engine report")
    args = parser.parse_args(argv)
    if args.output.resolve().is_relative_to(args.event_dir.resolve()) or any(
            args.output.resolve() == report.resolve() for report in args.benchmark_report):
        parser.error("Keep the output separate from event logs and benchmark reports")
    tmp = None
    try:
        report = verify(args.event_dir, args.require_app_name, args.benchmark_report,
                        require_query_workers=args.require_query_workers)
        args.output.parent.mkdir(parents=True, exist_ok=True)
        with NamedTemporaryFile(mode="w", encoding="utf-8", dir=args.output.parent, delete=False) as stream:
            tmp = Path(stream.name)
            json.dump(report, stream, ensure_ascii=False, indent=2)
            stream.write("\n")
        tmp.replace(args.output)
    except (OSError, UnicodeError) as exc:
        parser.exit(2, f"Could not read events or write verification report ({type(exc).__name__})\n")
    finally:
        if tmp is not None:
            tmp.unlink(missing_ok=True)
    print(json.dumps(dict(passed=report["passed"], applications=len(report["applications"]))))
    return 0 if report["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
