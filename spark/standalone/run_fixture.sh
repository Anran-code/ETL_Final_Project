#!/usr/bin/env bash
set -euo pipefail
if (( $# > 1 )) || [[ $# == 1 && $1 != --handoff ]]; then
    echo "Usage: $0 [--handoff]" >&2
    exit 2
fi
mode=${1:-benchmark}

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
input="$fixture/snap.txt"
requests="$fixture/query_cases.json"
if [[ $mode == --handoff ]]; then
    python spark/standalone/score_fixture.py "$input" > "$work/snap.txt"
    input="$work/snap.txt"
    python -m benchmarks.handoff --requests > "$out/requests.json"
    requests="$out/requests.json"
fi
python -m etl.pipeline --input "$input" --catalog "$fixture/catalog.json" \
    --snapshot-id "$snapshot" --output "$work/source" > /dev/null
cp "$work/source/manifest.json" "$out/manifest.json"
python -m benchmarks.reference --source "$work/source" --requests "$requests" \
    --output "$out/answers.json" --receipt "$out/reference.json"
python -m relational.load --source "$work/source" --receipt "$out/relational-load.json" > /dev/null
python -m graph import "$work/source" > "$out/graph-load.json"
warehouse=(--warehouse "$work/warehouse" --master "$master")
python -m spark.load --source "$work/source" --expected-manifest "$out/manifest.json" "${warehouse[@]}"
cp "$work/warehouse/$snapshot/receipt.json" "$out/spark-load.json"

args=("${warehouse[@]}" --snapshot-id "$snapshot" --cases "$out/answers.json"
      --reference-receipt "$out/reference.json" --dataset-kind artificial)
if [[ $mode == --handoff ]]; then
    python -m spark.optimize "${warehouse[@]}" --snapshot-id "$snapshot" > "$out/aggregate.json"
    required=movie-review-aggregate
    args+=(--verify-full)
else
    # Keep the timed fixture within the requested limit.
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
    required=compare-movie-review-layouts
    args+=(--limit 100)
    python -m spark.compare_layouts "${args[@]}" --output "$out/layouts.json"
    args+=(--verify-before-timing)
fi
for layout in baseline materialized; do
    python -m benchmarks.three_engines "${args[@]}" --spark-layout "$layout" --output "$out/$layout.json"
done
python scripts/verify_spark_workers.py --event-dir "$work/events" --output "$out/workers.json" \
    --require-app-name movie-snapshot-load --require-app-name "$required" \
    --benchmark-report "$out/baseline.json" --benchmark-report "$out/materialized.json"
if [[ $mode == benchmark ]]; then
    python -m benchmarks.summarize --report "$out/baseline.json" --compare-report "$out/materialized.json" \
        --output "$out/summary.json" --chart "$out/latency.svg"
fi
echo "Completed $snapshot in $out"
