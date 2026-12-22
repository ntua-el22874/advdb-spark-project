#!/usr/bin/env bash
# Run Q5 three times in each 4-core, 8 GiB executor layout, one application at a time.
set -euo pipefail

if [[ $# -ne 1 || ! -f "$1/q5-zips.rows.json" ]]; then
    echo "Usage: bash scripts/run_q5_experiments.sh BASELINE_RUN_DIR" >&2
    exit 2
fi
: "${SPARK_HOME:?Run 'source scripts/start_spark.sh' first}"

repo_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
baseline="$(cd "$1" && pwd)"
python="${PYSPARK_PYTHON:-python3}"
parquet="${ADVDB_DATA_DIR:-$HOME/advdb}/parquet"
worker_ui="${SPARK_WORKER_UI:-http://127.0.0.1:8081}"
history_port="${Q5_HISTORY_PORT:-18099}"
parent="${ADVDB_RESULTS_DIR:-$repo_dir/results}"
mkdir -p "$parent"
checkpoint="$(mktemp -d "$(cd "$parent" && pwd)/q5-executors.XXXXXXXX")"
export ADVDB_RESULTS_DIR="$checkpoint" PYTHONDONTWRITEBYTECODE=1
export DRIVER_MEMORY=2g TOTAL_EXECUTOR_CORES=4
echo "Q5 checkpoint: $checkpoint"

mkdir "$checkpoint/reference" "$checkpoint/source"
cp "$baseline"/q5-*.json "$checkpoint/reference/"
cp "$repo_dir"/queries/{query5,benchmark_q0,config}.py "$repo_dir"/scripts/run.sh "$checkpoint/source/"
git -C "$repo_dir" rev-parse HEAD > "$checkpoint/source/git-head.txt"

# Rotate the order so that no layout always runs first.
layouts=("1 4 8g" "2 2 4g" "4 1 2g")
for repeat in 1 2 3; do
    for offset in 0 1 2; do
        read -r executors cores memory <<<"${layouts[(repeat - 1 + offset) % 3]}"
        # Every run starts with the input files in the operating system's cache.
        cat "$parquet"/{business,acs}/*.parquet "$parquet"/reviews/year={2017,2018,2019}/*.parquet >/dev/null
        EXECUTOR_CORES="$cores" EXECUTOR_MEMORY="$memory" \
            bash "$repo_dir/scripts/run.sh" "q5-${executors}x${cores}-$repeat" 1 queries/query5.py --audit
    done
done
curl -fsS "$worker_ui/json/" > "$checkpoint/worker.json"

# A temporary History Server turns the saved event logs into stage and executor details.
SPARK_HISTORY_OPTS="-Dspark.history.fs.logDirectory=file://$checkpoint/event-logs -Dspark.history.ui.port=$history_port -Djava.net.preferIPv4Stack=true" \
    "$SPARK_HOME/bin/spark-class" org.apache.spark.deploy.history.HistoryServer > "$checkpoint/history-server.log" 2>&1 &
history_pid=$!
trap 'kill "$history_pid" 2>/dev/null || true' EXIT
"$python" "$repo_dir/scripts/report_q5_experiments.py" "$checkpoint" --history "http://127.0.0.1:$history_port"
