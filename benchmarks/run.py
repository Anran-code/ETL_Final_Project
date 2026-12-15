"""Run the shared benchmark protocol with the installed Spark adapter."""
import argparse
import hashlib
import json
from pathlib import Path
from tempfile import NamedTemporaryFile
from time import perf_counter
from uuid import uuid4

from benchmarks.answers import FIXTURE, dataset_kind, load_answers
from benchmarks.output import validate_report_output
from benchmarks.runner import Target, run_suite
from etl.pipeline import file_hash


ROOT = Path(__file__).resolve().parents[1]


def spark_target(adapter, environment):
    adapter.prepare()
    context = adapter.session.sparkContext
    group = "benchmark-" + uuid4().hex

    def execute(*args):
        # Spark associates jobs with the thread submitting them.
        context.setJobGroup(group, "Serial benchmark query", interruptOnCancel=True)
        return adapter.execute(*args)

    resources = {key: environment[key] for key in (
        "master", "deploy_mode", "process_resources", "observed_host_count_including_driver",
        "driver_heap_max_bytes", "session_time_zone", "default_filesystem", "shuffle_partitions")}
    return Target("spark", adapter.session.version, adapter.layout, resources,
                  adapter.receipt["source_manifest_sha256"], execute, lambda: context.cancelJobGroup(group))


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--warehouse", required=True, type=Path)
    parser.add_argument("--snapshot-id", required=True)
    parser.add_argument("--cases", type=Path, help="complete independent answers for this snapshot")
    parser.add_argument("--reference-receipt", type=Path, help="receipt from benchmarks.reference for --cases")
    parser.add_argument("--dataset-kind", choices=("artificial", "snapshot", "unverified"), default="unverified")
    parser.add_argument("--query-id", action="append", help="select one or more registered cases")
    parser.add_argument("--layout", choices=("baseline", "materialized"), action="append")
    parser.add_argument("--master")
    parser.add_argument("--limit", type=int, default=100)
    parser.add_argument("--repeats", type=int, default=5)
    parser.add_argument("--timeout-s", type=float, default=120)
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args(argv)
    try:
        validate_report_output(args.output, args.warehouse, args.cases or FIXTURE, args.reference_receipt)
    except ValueError as error:
        parser.error(str(error))

    from spark.environment import inspect_environment
    from spark.load import read_receipt
    from spark.query import SparkAdapter
    from spark.runtime import open_session

    kind = dataset_kind(args.snapshot_id, args.dataset_kind)
    receipt = read_receipt(args.warehouse, args.snapshot_id)
    manifest = receipt["source_manifest_sha256"]
    cases, reference = load_answers(args.cases, args.reference_receipt, args.snapshot_id, manifest_sha256=manifest)
    if args.query_id:
        selected = set(args.query_id)
        cases = [c for c in cases if c["query_id"] in selected]
        if selected != {c["query_id"] for c in cases}:
            parser.error("no supplied answer for a requested query")
    sources = (sorted((ROOT / "benchmarks").glob("*.py")) + sorted((ROOT / "spark").glob("*.py"))
               + [ROOT / "contracts/queries.py", ROOT / "contracts/queries.json"])
    code_files = {p.relative_to(ROOT).as_posix(): file_hash(p) for p in sources}
    revision = hashlib.sha256(json.dumps(code_files, sort_keys=True).encode()).hexdigest()
    started = perf_counter()
    with open_session(args.master, "movie-benchmark") as session:
        env = inspect_environment(session, (perf_counter() - started) * 1000)
        targets = {}
        for layout in dict.fromkeys(args.layout or ["baseline"]):
            adapter = SparkAdapter(session, args.warehouse, args.snapshot_id, layout=layout)
            targets[layout] = spark_target(adapter, env)
        report = run_suite(targets, cases, snapshot_id=args.snapshot_id,
                           schema_version=receipt["schema_version"], manifest_sha256=receipt["source_manifest_sha256"],
                           version=revision, cache_state="persistent session, no explicit cache; OS cache retained",
                           repeats=args.repeats, limit=args.limit, timeout_s=args.timeout_s)
        report.update(environment=env, code_sha256=code_files, dataset_kind=kind,
                      reference_receipt=reference, answer_sha256=reference["answer_sha256"])
    args.output.parent.mkdir(parents=True, exist_ok=True)
    with NamedTemporaryFile(mode="w", encoding="utf-8", dir=args.output.parent, delete=False) as output:
        json.dump(report, output, ensure_ascii=False, indent=2, allow_nan=False)
        output.write("\n")
    Path(output.name).replace(args.output)
    return 0 if report["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
