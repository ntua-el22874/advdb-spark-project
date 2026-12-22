#!/usr/bin/env bash

if [[ "${BASH_SOURCE[0]}" == "$0" ]]; then
    echo "Run 'source scripts/start_spark.sh' to keep the Spark settings in your shell." >&2
    exit 2
fi

advdb_repo_dir=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd) || return
if [[ -f "$advdb_repo_dir/spark-local.env" ]]; then
    source "$advdb_repo_dir/spark-local.env" || return
fi
if [[ -z "${SPARK_HOME:-}" || ! -x "$SPARK_HOME/bin/spark-submit" ]]; then
    echo "Set SPARK_HOME to the full Spark distribution." >&2
    return 2
fi

export SPARK_HOME
export SPARK_LOCAL_IP=127.0.0.1
export SPARK_MASTER=spark://127.0.0.1:7077
export PYSPARK_PYTHON="${PYSPARK_PYTHON:-python3}"
export ADVDB_DATA_DIR="${ADVDB_DATA_DIR:-$HOME/advdb}"
export ADVDB_RESULTS_DIR="${ADVDB_RESULTS_DIR:-$advdb_repo_dir/results}"
unset advdb_repo_dir

mkdir -p "$ADVDB_DATA_DIR/raw" "$ADVDB_DATA_DIR/parquet" "$ADVDB_RESULTS_DIR/event-logs" || return
advdb_event_log_uri=$("$PYSPARK_PYTHON" -c \
    'import sys; from pathlib import Path; print(Path(sys.argv[1]).resolve().as_uri())' \
    "$ADVDB_RESULTS_DIR/event-logs") || return

advdb_ipv4_option=
if [[ -n "${WSL_DISTRO_NAME:-}" ]]; then
    advdb_ipv4_option=' -Djava.net.preferIPv4Stack=true'
fi

if ! "$SPARK_HOME/sbin/spark-daemon.sh" status org.apache.spark.deploy.master.Master 1; then
    SPARK_MASTER_OPTS="${SPARK_MASTER_OPTS:-}$advdb_ipv4_option" \
        env -u SPARK_MASTER "$SPARK_HOME/sbin/start-master.sh" --host 127.0.0.1 --port 7077 || return
fi
if ! "$SPARK_HOME/sbin/spark-daemon.sh" status org.apache.spark.deploy.worker.Worker 1; then
    SPARK_WORKER_OPTS="${SPARK_WORKER_OPTS:-}$advdb_ipv4_option" \
        env -u SPARK_MASTER "$SPARK_HOME/sbin/start-worker.sh" --host 127.0.0.1 \
        --cores 4 --memory 10g "$SPARK_MASTER" || return
fi
if ! "$SPARK_HOME/sbin/spark-daemon.sh" status org.apache.spark.deploy.history.HistoryServer 1; then
    SPARK_HISTORY_OPTS="${SPARK_HISTORY_OPTS:+$SPARK_HISTORY_OPTS }-Dspark.history.fs.logDirectory=$advdb_event_log_uri$advdb_ipv4_option" \
        env -u SPARK_MASTER "$SPARK_HOME/sbin/start-history-server.sh" || return
fi

unset advdb_event_log_uri advdb_ipv4_option
