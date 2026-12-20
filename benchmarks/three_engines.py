"""Benchmark the installed relational, Spark and graph warehouses in one serial run."""
import argparse
import hashlib
import json
import math
import platform
from contextlib import ExitStack
from pathlib import Path
from tempfile import NamedTemporaryFile
from threading import Thread
from time import perf_counter

from benchmarks.answers import dataset_kind, load_answers
from benchmarks.output import validate_report_output
from benchmarks.runner import Target, run_suite
from benchmarks.verification import verify_full
from contracts.queries import QUERIES, check_snapshot_id


ROOT = Path(__file__).resolve().parents[1]
ENGINES = ("relational", "spark", "graph")
CACHE_STATE = "One warmup per case and engine; persistent clients; no explicit cache flush"
VERIFIED_CACHE_STATE = "Full verification on the same clients before timing. " + CACHE_STATE
CLEANUP_GRACE_S = 5


def relational_target(stack, snapshot_id, timeout_ms):
    import psycopg2
    from relational.load import read_receipt
    from relational.optimize import current_layout
    from relational.query import RelationalAdapter
    from relational.runtime import connect

    try:
        connection = connect()
    except (psycopg2.OperationalError, psycopg2.InterfaceError):
        raise ConnectionError("Cannot connect to the relational database") from None
    stack.callback(connection.close)
    with connection, connection.cursor() as cursor:
        receipt = read_receipt(cursor, snapshot_id)
        layout = current_layout(cursor, snapshot_id)
        cursor.execute("SELECT version(), current_setting('shared_buffers'), current_setting('work_mem')")
        version, shared_buffers, work_mem = cursor.fetchone()
    adapter = RelationalAdapter(connection, snapshot_id, timeout_ms=timeout_ms, expected_layout=layout)
    resources = dict(shared_buffers=shared_buffers, work_mem=work_mem, statement_timeout_ms=timeout_ms,
                     client_driver=psycopg2.__version__, connection="one connection per suite")
    return Target("relational", version, layout, resources, receipt["source_manifest_sha256"],
                  adapter.execute, connection.cancel, lambda: adapter.receipt)


def graph_target(stack, snapshot_id, timeout_ms):
    from graph.client import GraphError, Neo4jHTTP
    from graph.query import create_adapter

    try:
        client = Neo4jHTTP(timeout=timeout_ms / 1000)
        versions = client.run("CALL dbms.components() YIELD versions, edition RETURN versions, edition")
        snapshots = client.run("MATCH (s:Snapshot {snapshot_id:$id, status:'ready'}) "
                               "RETURN s.manifest_sha256 AS digest", {"id": snapshot_id})
    except GraphError as error:
        raise ConnectionError(f"Cannot inspect the graph database ({error.code})") from None
    if len(snapshots) != 1 or not versions:
        raise ValueError("Graph database has no ready snapshot or version")
    adapter = create_adapter(snapshot_id=snapshot_id, timeout_ms=timeout_ms)
    stack.callback(adapter.close)
    resources = dict(edition=versions[0]["edition"], database=client.database, timeout_ms=timeout_ms,
                     connection="Neo4j transactional HTTP; one read transaction per call")
    return Target("graph", versions[0]["versions"][0], "current", resources, snapshots[0]["digest"],
                  adapter.execute, adapter.cancel, lambda: adapter.receipt)


def release_when_idle(target, resources):
    """On a stuck driver, defer only that client's close to its worker's completion."""
    if target.wait_for_idle(0):
        return
    owned = resources.pop_all()

    def close_after_worker():
        target.wait_for_idle()
        owned.close()

    Thread(target=close_after_worker, daemon=True).start()


def open_targets(stack, args):
    from benchmarks.run import spark_target
    from spark.environment import inspect_environment
    from spark.query import SparkAdapter
    from spark.runtime import open_session

    timeout_ms = max(1, int(args.timeout_s * 1000))
    owners = {engine: stack.enter_context(ExitStack()) for engine in ENGINES}
    relational = relational_target(owners["relational"], args.snapshot_id, timeout_ms)
    graph = graph_target(owners["graph"], args.snapshot_id, timeout_ms)
    start = perf_counter()
    session = owners["spark"].enter_context(open_session(args.master, "three-engine-benchmark"))
    environment = inspect_environment(session, (perf_counter() - start) * 1000)
    adapter = SparkAdapter(session, args.warehouse, args.snapshot_id, layout=args.spark_layout)
    spark = spark_target(adapter, environment)
    targets = {"relational": relational, "spark": spark, "graph": graph}
    for name, target in targets.items():
        stack.callback(release_when_idle, target, owners[name])
    return targets, environment, adapter.receipt["schema_version"]


def source_hashes():
    paths = (p for folder in ("benchmarks", "contracts", "graph", "relational", "spark")
             for p in (ROOT / folder).iterdir() if p.suffix in (".py", ".sql", ".json"))
    return {p.relative_to(ROOT).as_posix(): hashlib.sha256(p.read_bytes()).hexdigest() for p in sorted(paths)}


def write_report(path, report):
    path.parent.mkdir(parents=True, exist_ok=True)
    temp = None
    try:
        with NamedTemporaryFile(mode="w", encoding="utf-8", dir=path.parent, delete=False) as stream:
            temp = Path(stream.name)
            json.dump(report, stream, ensure_ascii=False, indent=2, allow_nan=False)
            stream.write("\n")
        temp.replace(path)
    finally:
        if temp is not None:
            temp.unlink(missing_ok=True)


def run_experiment(args, targets, cases, **common):
    """Keep the selected cases and open clients fixed across both phases."""
    verification = None
    if args.verify_full or args.verify_before_timing:
        verification = verify_full(targets, cases, **common)
        if args.verify_full or not verification["passed"] or verification["aborted"]:
            return verification

    report = run_suite(targets, cases, **common, ordered=True,
                       cache_state=VERIFIED_CACHE_STATE if verification is not None else CACHE_STATE,
                       limit=args.limit, repeats=args.repeats)
    if verification is not None:
        report["full_verification"] = verification
    return report


def benchmark(args):
    check_snapshot_id(args.snapshot_id)
    kind = dataset_kind(args.snapshot_id, args.dataset_kind)
    validate_report_output(args.output, args.warehouse, args.cases, args.reference_receipt, args.resources)
    if (args.repeats < 5 or not 1 <= args.limit < 2**31 - 1
            or not math.isfinite(args.timeout_s) or not 0 < args.timeout_s <= (2**31 - 1) / 1000):
        raise ValueError("Invalid limit, timeout or repeat count (minimum five)")
    requested = set(args.query_id or QUERIES)
    cases, reference = load_answers(args.cases, args.reference_receipt, args.snapshot_id,
                                    required_query_ids=requested)
    cases = [case for case in cases if case["query_id"] in requested]
    allocation = json.loads(args.resources.read_bytes()) if args.resources else {}
    if (not isinstance(allocation, dict) or set(allocation) - set(ENGINES)
            or any(not isinstance(details, dict) for details in allocation.values())):
        raise ValueError("Resource allocations must be objects keyed by engine name")
    code = source_hashes()
    version = hashlib.sha256(json.dumps(code, sort_keys=True).encode()).hexdigest()
    with ExitStack() as stack:
        targets, environment, schema = open_targets(stack, args)
        for engine, target in targets.items():
            if engine in allocation:
                target.resources["allocation"] = allocation[engine]
        common = dict(snapshot_id=args.snapshot_id, schema_version=schema, version=version,
                      manifest_sha256=reference["source_manifest_sha256"], timeout_s=args.timeout_s)
        report = run_experiment(args, targets, cases, **common)
        report.update(dataset_kind=kind, reference_receipt=reference,
                      answer_sha256=reference["answer_sha256"], spark_environment=environment,
                      client_python=platform.python_version(), client_platform=platform.platform(), code_sha256=code)
        if report["aborted"]:
            report["pending_client_cleanup"] = [name for name, target in targets.items()
                                                if not target.wait_for_idle(CLEANUP_GRACE_S)]
        write_report(args.output, report)
    return report


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--warehouse", required=True, type=Path)
    parser.add_argument("--snapshot-id", required=True)
    parser.add_argument("--cases", required=True, type=Path)
    parser.add_argument("--reference-receipt", required=True, type=Path)
    parser.add_argument("--dataset-kind", required=True, choices=("artificial", "snapshot", "unverified"))
    parser.add_argument("--master")
    parser.add_argument("--spark-layout", default="baseline", choices=("baseline", "materialized"))
    parser.add_argument("--query-id", choices=sorted(QUERIES), action="append")
    parser.add_argument("--resources", type=Path, help="JSON with measured deployment allocations by engine name")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--verify-full", action="store_true",
                      help="verify all rows once per engine without running a timing suite")
    mode.add_argument("--verify-before-timing", action="store_true",
                      help="verify all selected results on the same clients before any warmup or timing")
    parser.add_argument("--limit", type=int, help="timing suite return limit (default 1000)")
    parser.add_argument("--repeats", type=int, help="timed repetitions (default 5)")
    parser.add_argument("--timeout-s", type=float, default=120)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args(argv)
    if args.verify_full and (args.limit is not None or args.repeats is not None):
        parser.error("--verify-full cannot be combined with --limit or --repeats")
    args.limit = 1000 if args.limit is None else args.limit
    args.repeats = 5 if args.repeats is None else args.repeats
    try:
        report = benchmark(args)
    except (OSError, ValueError, ImportError) as exc:
        parser.exit(2, f"{parser.prog}: {exc}\n")
    counts = {}
    verification = report if report.get("mode") == "full_verification" else report.get("full_verification")
    if verification is not None:
        counts["checks"] = sum(len(case["checks"]) for case in verification["cases"])
    if "runs" in report:
        counts["runs"] = len(report["runs"])
    print(json.dumps(dict(passed=report["passed"], aborted=report["aborted"],
                          **counts, output=str(args.output))))
    return 0 if report["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
