#!/usr/bin/env bash
# Confirm both executor hosts processed the published snapshot, using the same file: paths.
set -euo pipefail
out=$(mktemp -d /out/snap-full-v4.XXXXXXXX)
events=$(mktemp -d /tmp/spark-events.XXXXXXXX)
echo "Evidence directory: $out"
driver=$(python -c 'import socket; print(socket.gethostbyname(socket.gethostname()))')
export PYSPARK_SUBMIT_ARGS="--driver-memory 2g --conf spark.driver.host=$driver --conf spark.driver.bindAddress=0.0.0.0 \
--conf spark.cores.max=2 --conf spark.executor.cores=1 --conf spark.executor.memory=896m \
--conf spark.scheduler.minRegisteredResourcesRatio=1 --conf spark.dynamicAllocation.enabled=false \
--conf spark.sql.shuffle.partitions=64 --conf spark.default.parallelism=2 --conf spark.ui.enabled=false \
--conf spark.ui.showConsoleProgress=false --conf spark.eventLog.enabled=true --conf spark.eventLog.compress=false \
--conf spark.eventLog.dir=file://$events pyspark-shell"

python -m benchmarks.run --verify-full --master spark://master:7077 \
  --warehouse /warehouse --snapshot-id snap-full-v4 --dataset-kind snapshot \
  --cases /reports/b-local-answers-29.json --reference-receipt /reports/b-local-reference-29.json \
  --layout baseline --layout materialized --timeout-s 600 --output "$out/spark-full.json"
python scripts/verify_spark_workers.py --event-dir "$events" --require-app-name movie-benchmark --require-query-workers \
  --benchmark-report "$out/spark-full.json" --output "$out/workers.json"
