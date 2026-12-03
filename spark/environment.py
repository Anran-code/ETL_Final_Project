"""Run a Spark SQL action and capture the environment that executed it."""
import argparse
import json
import platform
from datetime import datetime, timezone
from pathlib import Path
from time import perf_counter

import pyspark
from pyspark.sql import SparkSession

from spark.runtime import open_session


def inspect_environment(session: SparkSession, startup_ms: float) -> dict:
    context = session.sparkContext
    started = perf_counter()
    sample = session.sql("""
        SELECT count(*) AS rows, sum(id) AS checksum,
               CAST(CAST('2021-01-01T00:30:00+01:00' AS TIMESTAMP) AS DATE) AS utc_day
        FROM range(0, 8, 1, 2)
    """).first()
    action_ms = (perf_counter() - started) * 1000
    if (sample.rows, sample.checksum, sample.utc_day.isoformat()) != (8, 28, "2020-12-31"):
        raise RuntimeError(f"Unexpected sample result: {sample}")

    # The Python status tracker does not expose the live executor summaries.
    jvm = context._jvm
    conf = context.getConf()
    active = context._jsc.sc().statusStore().executorList(True)
    processes = [active.apply(i) for i in range(active.size())]
    hosts = {process.hostPort().rsplit(":", 1)[0] for process in processes}
    filesystem = jvm.org.apache.hadoop.fs.FileSystem.getDefaultUri(
        context._jsc.hadoopConfiguration()
    )
    fs_host = filesystem.getHost() or ""
    if filesystem.getPort() != -1:
        fs_host += f":{filesystem.getPort()}"
    return {
        "observed_at": datetime.now(timezone.utc).isoformat(),
        "application_id": context.applicationId,
        "master": context.master,
        "deploy_mode": conf.get("spark.submit.deployMode", "client"),
        "spark_version": session.version,
        "pyspark_version": pyspark.__version__,
        "java_version": jvm.java.lang.System.getProperty("java.version"),
        "driver_python_version": platform.python_version(),
        "driver_os": platform.system(),
        "hadoop_version": jvm.org.apache.hadoop.util.VersionInfo.getVersion(),
        "default_filesystem": f"{filesystem.getScheme()}://{fs_host}/",
        "catalog": session.conf.get("spark.sql.catalogImplementation"),
        "session_time_zone": session.conf.get("spark.sql.session.timeZone"),
        "observed_host_count_including_driver": len(hosts),
        "active_executor_count_excluding_driver": sum(p.id() != "driver" for p in processes),
        "process_resources": [
            {"id": p.id(), "cores": p.totalCores(), "storage_memory_bytes": p.maxMemory()}
            for p in processes
        ],
        "driver_heap_max_bytes": jvm.java.lang.Runtime.getRuntime().maxMemory(),
        "default_parallelism": context.defaultParallelism,
        "shuffle_partitions": session.conf.get("spark.sql.shuffle.partitions"),
        "session_startup_ms": startup_ms,
        "sample_action_ms": action_ms,
        "sample": {"rows": sample.rows, "checksum": sample.checksum, "utc_day": str(sample.utc_day)},
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--master", help="e.g. local[2], or use the deployment's Spark defaults")
    parser.add_argument("--output", type=Path, help="write the JSON receipt to this path")
    args = parser.parse_args()
    started = perf_counter()
    with open_session(args.master, app_name="movie-environment") as session:
        startup_ms = (perf_counter() - started) * 1000
        receipt = inspect_environment(session, startup_ms)
    content = json.dumps(receipt, ensure_ascii=False, indent=2) + "\n"
    if args.output:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(content, encoding="utf-8")
    else:
        print(content, end="")


if __name__ == "__main__":
    main()
