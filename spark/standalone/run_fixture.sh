#!/usr/bin/env bash
set -euo pipefail

# Each invocation owns its event logs and immutable warehouse.
work=$(mktemp -d /shared/fixture.XXXXXXXX)
snapshot=fixture-${work##*.}
out=/out/${work##*/}
mkdir -p "$out" "$work/events"
echo "Evidence directory: $out"
master=spark://master:7077
driver=$(python -c 'import socket; print(socket.gethostbyname(socket.gethostname()))')
export PYSPARK_SUBMIT_ARGS="--conf spark.driver.host=$driver --conf spark.driver.bindAddress=0.0.0.0 \
--conf spark.cores.max=2 --conf spark.executor.cores=1 --conf spark.executor.memory=768m \
--conf spark.scheduler.minRegisteredResourcesRatio=1 --conf spark.dynamicAllocation.enabled=false \
--conf spark.sql.shuffle.partitions=2 --conf spark.default.parallelism=2 \
--conf spark.eventLog.enabled=true --conf spark.eventLog.compress=false \
--conf spark.eventLog.dir=file://$work/events pyspark-shell"

fixture=tests/fixtures/integration
python -m etl.pipeline --input "$fixture/snap.txt" --catalog "$fixture/catalog.json" \
    --snapshot-id "$snapshot" --output "$work/source" > /dev/null
cp "$work/source/manifest.json" "$out/manifest.json"
python -m benchmarks.reference --source "$work/source" --requests "$fixture/query_cases.json" \
    --output "$out/answers.json" --receipt "$out/reference.json"
python -m relational.load --source "$work/source" --receipt "$out/relational-load.json" > /dev/null
python -m graph import "$work/source" > "$out/graph-load.json"
python -m spark.load --source "$work/source" --warehouse "$work/warehouse" --master "$master"
cp "$work/warehouse/$snapshot/receipt.json" "$out/spark-load.json"

# Fix the limit above every independent answer so the ordered checks cover all rows.
python - "$out/answers.json" <<'PY'
import json
import sys
from pathlib import Path

answers = json.loads(Path(sys.argv[1]).read_bytes())
if [case["query_id"] for case in answers] != [f"Q{i:02d}" for i in range(1, 21)]:
    sys.exit("Expected exactly one fixture case for each of Q01-Q20")
if any(len(case["rows"]) > 100 for case in answers):
    sys.exit("Fixture exceeds the full-result limit of 100 rows")
PY
args=(--warehouse "$work/warehouse" --master "$master" --snapshot-id "$snapshot"
      --cases "$out/answers.json" --reference-receipt "$out/reference.json"
      --dataset-kind artificial --limit 100)
python -m spark.compare_layouts "${args[@]}" --output "$out/layouts.json"
for layout in baseline materialized; do
    python -m benchmarks.three_engines "${args[@]}" --spark-layout "$layout" --output "$out/$layout.json"
done
python scripts/verify_spark_workers.py --event-dir "$work/events" --output "$out/workers.json" \
    --require-app-name movie-snapshot-load --require-app-name compare-movie-review-layouts \
    --benchmark-report "$out/baseline.json" --benchmark-report "$out/materialized.json"
python -m benchmarks.summarize --report "$out/baseline.json" --compare-report "$out/materialized.json" \
    --output "$out/summary.json" --chart "$out/latency.svg"
echo "Completed $snapshot in $out"
