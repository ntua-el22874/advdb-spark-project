#!/usr/bin/env bash
set -euo pipefail

usage() {
    echo "Usage: bash scripts/run_q3_experiments.sh [--baseline RUN_DIR | --resume CHECKPOINT | --fixture-only]"
}

absolute_dir() {
    (cd "$1" && pwd -P)
}

repo_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
python="${PYSPARK_PYTHON:-python3}"
mode=full
baseline=
checkpoint=
case "${1:-}" in
    "") [[ $# -eq 0 ]] || { usage >&2; exit 2; } ;;
    --help|-h) usage; exit 0 ;;
    --fixture-only) [[ $# -eq 1 ]] || { usage >&2; exit 2; }; mode=fixture ;;
    --baseline) [[ $# -eq 2 ]] || { usage >&2; exit 2; }; baseline=$(absolute_dir "$2") ;;
    --resume) [[ $# -eq 2 ]] || { usage >&2; exit 2; }; checkpoint=$(absolute_dir "$2") ;;
    *) usage >&2; exit 2 ;;
esac

checkpoint_tool="$repo_dir/scripts/q3_checkpoint.py"
export PYTHONDONTWRITEBYTECODE=1
if [[ -n "$checkpoint" ]]; then
    "$python" "$checkpoint_tool" "$repo_dir" "$checkpoint" --resume
    mode=$("$python" -c 'import json, sys; print(json.load(open(sys.argv[1]))["mode"])' "$checkpoint/manifest.json")
    baseline=$("$python" -c 'import json, sys; print(json.load(open(sys.argv[1]))["baseline_source"] or "")' "$checkpoint/manifest.json")
else
    parent="${ADVDB_RESULTS_DIR:-$repo_dir/results}"
    mkdir -p "$parent"
    checkpoint=$(mktemp -d "$(absolute_dir "$parent")/q3-experiment.XXXXXXXX")
    "$python" "$checkpoint_tool" "$repo_dir" "$checkpoint" --mode "$mode" --baseline "$baseline"
fi

export ADVDB_RESULTS_DIR="$checkpoint"
echo "Q3 checkpoint: $checkpoint"
exec > >(tee -a "$checkpoint/run.log") 2>&1
mkdir -p "$checkpoint/completed" "$checkpoint/submissions"

submit() {
    local label=$1
    shift
    local log saved_dir
    if [[ -s "$checkpoint/completed/$label" ]]; then
        echo "Reusing $label"
        return
    fi
    log=$(mktemp "$checkpoint/submissions/$label.XXXXXXXX")
    if bash "$repo_dir/scripts/run.sh" "$label" 1 "$@" | tee "$log"; then
        saved_dir=$(sed -n 's/^Saving results to //p' "$log")
        printf '%s\n' "${saved_dir#"$checkpoint"/}" > "$checkpoint/completed/$label"
    else
        echo "Failed: $label" >&2
        return 1
    fi
}

run_dir() {
    local saved_dir
    saved_dir=$(cat "$checkpoint/completed/$1")
    [[ "$saved_dir" = /* ]] || saved_dir="$checkpoint/$saved_dir"
    printf '%s/repeat-1\n' "$saved_dir"
}

set -x
if [[ "$mode" == fixture ]]; then
    if [[ ! -f "$checkpoint/fixture-data.path" ]]; then
        fixture_data=$(mktemp -d "$checkpoint/fixture-data.XXXXXXXX")
        "$python" "$repo_dir/scripts/verify_q3.py" fixture "$fixture_data"
        printf '%s\n' "${fixture_data##*/}" > "$checkpoint/fixture-data.path"
    fi
    export ADVDB_DATA_DIR
    ADVDB_DATA_DIR=$(cat "$checkpoint/fixture-data.path")
    [[ "$ADVDB_DATA_DIR" = /* ]] || ADVDB_DATA_DIR="$checkpoint/$ADVDB_DATA_DIR"
    submit fixture-convert-reviews queries/convert_reviews.py
    submit fixture-convert-dimensions queries/convert_business_user.py
    for api in dataframe sql; do
        submit "fixture-$api" queries/query3.py --api "$api"
    done
    "$python" "$repo_dir/scripts/verify_q3.py" check \
        "$(run_dir fixture-dataframe)" "$(run_dir fixture-sql)" --fixture \
        | tee "$checkpoint/fixture-verification.txt"
    exit
fi

reference="$checkpoint/reference"
if [[ ! -f "$reference/ready" ]]; then
    if [[ -z "$baseline" ]]; then
        submit baseline queries/query3.py --api dataframe --hint default --aqe on --audit
        baseline=$(run_dir baseline)
    fi
    "$python" "$repo_dir/scripts/verify_q3.py" baseline "$baseline"
    mkdir -p "$reference"
    cp "$baseline"/q3.{rows,metrics}.json "$baseline"/q3-audit.{rows,metrics}.json "$reference/"
    printf '%s\n' "$baseline" > "$reference/source.path"
    touch "$reference/ready"
fi

failed=0
for api in dataframe sql; do
    submit "q3-$api-nl-plan" queries/query3.py --api "$api" \
        --hint SHUFFLE_REPLICATE_NL --aqe on --explain-only || failed=1
done
for repeat in 1 2 3; do
    for api in dataframe sql; do
        for hint in default BROADCAST MERGE SHUFFLE_HASH; do
            lower_hint=$(printf '%s' "$hint" | tr '[:upper:]' '[:lower:]')
            submit "q3-$api-$lower_hint-on-$repeat" queries/query3.py --api "$api" \
                --hint "$hint" --aqe on --capture-ui || failed=1
        done
    done
done

report="$repo_dir/scripts/report_q3_experiments.py"
reference_rows="$reference/q3.rows.json"
if "$python" "$report" "$checkpoint" "$reference_rows" --winner > "$checkpoint/winner.txt"; then
    read -r api hint < "$checkpoint/winner.txt"
    lower_hint=$(printf '%s' "$hint" | tr '[:upper:]' '[:lower:]')
    for repeat in 1 2 3; do
        submit "q3-$api-$lower_hint-off-$repeat" queries/query3.py --api "$api" \
            --hint "$hint" --aqe off --capture-ui || failed=1
    done
else
    failed=1
fi
"$python" "$report" "$checkpoint" "$reference_rows"
exit "$failed"
