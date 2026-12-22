"""Verify the Q5 executor experiments against the Q5 baseline and summarize them."""

import argparse
import json
import re
import time
from pathlib import Path
from statistics import median
from urllib.error import URLError
from urllib.request import urlopen

from verify_q5 import check_rows, verify


LAYOUTS = {"1x4": (1, 4, 8), "2x2": (2, 2, 4), "4x1": (4, 1, 2)}
OUTPUTS = ("q5-correlations", "q5-zips", "q5-postal-codes", "q5-inputs")


def read_json(path):
    return json.loads(path.read_text(encoding="utf-8"))


def fetch(url, attempts=60):
    for attempt in range(attempts):
        try:
            with urlopen(url, timeout=30) as response:
                return json.load(response)
        except (URLError, ConnectionError):  # The server is starting or still scanning logs.
            if attempt == attempts - 1:
                raise
            time.sleep(0.5)


def join_operators(plan):
    joins = re.findall(r"(\w+Join) (\w+)(?: (Build\w+))?", plan.split("\n(1) ", 1)[0])
    return [" ".join(filter(None, join)) for join in joins]


def summarize_run(root, directory, worker, history):
    layout = re.match(r"q5-(\dx\d)-\d\.", directory.parent.name).group(1)
    count, cores, memory = LAYOUTS[layout]
    metrics = read_json(directory / "q5-correlations.metrics.json")
    app_id = metrics["application_id"]
    command = (directory / "command.sh").read_text(encoding="utf-8")
    assert "--driver-memory 2g" in command, command

    for name in OUTPUTS:
        check_rows(read_json(directory / f"{name}.rows.json"), read_json(root / "reference" / f"{name}.rows.json"))
    verify(directory, fixture=False)

    # History Server: what registered with the driver. Worker: what it launched.
    evidence = {}
    for name, path in (("executors", "allexecutors"), ("stages", "stages"), ("jobs", "jobs"),
                       ("sql", "sql?details=true&length=100")):
        evidence[name] = fetch(f"{history}/api/v1/applications/{app_id}/{path}")
        (directory / f"history-{name}.json").write_text(json.dumps(evidence[name], indent=1) + "\n", encoding="utf-8")
    executors = [item for item in evidence["executors"] if item["id"] != "driver"]
    assert [item["totalCores"] for item in executors] == [cores] * count, executors
    launched = [item["memory"] for item in worker["finishedexecutors"] if item["appid"] == app_id]
    assert launched == [memory * 1024] * count, launched

    # The first SQL execution is the timed correlation query.
    query = min(evidence["sql"], key=lambda item: item["id"])
    assert query["status"] == "COMPLETED" and not query["failedJobIds"], query["status"]
    job_ids = set(query["successJobIds"])
    stage_ids = {stage for job in evidence["jobs"] if job["jobId"] in job_ids for stage in job["stageIds"]}
    stages = sorted((stage for stage in evidence["stages"]
                     if stage["stageId"] in stage_ids and stage["status"] != "SKIPPED"),
                    key=lambda stage: stage["stageId"])
    assert stages and all(s["status"] == "COMPLETE" and not s["numFailedTasks"] for s in stages), stages
    scans = [{metric["name"]: metric["value"] for metric in node["metrics"]}
             for node in query["nodes"] if "Scan parquet" in node["nodeName"]]
    partitioned = [scan for scan in scans if "number of partitions read" in scan]
    assert len(partitioned) == 1 and partitioned[0]["number of partitions read"] == "3", scans

    plan = (directory / "q5-correlations.plan.txt").read_text(encoding="utf-8")
    final, initial = plan.split("== Final Plan ==", 1)[1].split("== Initial Plan ==", 1)
    event_log = root / "event-logs" / f"eventlog_v2_{app_id}"
    events = sorted(event_log.glob("events_*.zstd"))
    assert events, event_log
    return {
        "layout": layout,
        "directory": directory.relative_to(root).as_posix(),
        "application_id": app_id,
        "action_seconds": metrics["action_seconds"],
        "executors": [{"id": item["id"], "cores": item["totalCores"], "launched_memory_mib": megabytes,
                       "storage_memory_mib": round(item["maxMemory"] / 2**20)}
                      for item, megabytes in zip(executors, launched)],
        "stages": [{"stage": s["stageId"], "tasks": s["numTasks"], "input_rows": s["inputRecords"],
                    "input_mib": round(s["inputBytes"] / 2**20, 1),
                    "shuffle_read_kib": round(s["shuffleReadBytes"] / 2**10, 1),
                    "shuffle_write_kib": round(s["shuffleWriteBytes"] / 2**10, 1),
                    "executor_run_seconds": s["executorRunTime"] / 1000,
                    "executor_cpu_seconds": round(s["executorCpuTime"] / 1e9, 3),
                    "gc_seconds": s["jvmGcTime"] / 1000,
                    "disk_spill_bytes": s["diskBytesSpilled"]} for s in stages],
        "review_scan": partitioned[0],
        "review_partition_filters": next(line for line in plan.splitlines()
                                         if line.startswith("PartitionFilters:") and "year" in line),
        "initial_joins": join_operators(initial),
        "final_joins": join_operators(final),
        "event_logs": [path.relative_to(root).as_posix() for path in events],
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("checkpoint", type=Path)
    parser.add_argument("--history", required=True, help="History Server URL for the checkpoint's event logs")
    args = parser.parse_args()
    root = args.checkpoint.resolve()
    worker = read_json(root / "worker.json")
    runs = [summarize_run(root, path, worker, args.history) for path in sorted(root.glob("q5-*/repeat-1"))]
    runs.sort(key=lambda run: run["application_id"])
    assert len({run["application_id"] for run in runs}) == 9, len(runs)

    lines = ["| Layout | Median (s) | Min–max (s) | Tasks per stage | Task run time (s) | CPU (s) | GC (s) |",
             "| --- | ---: | ---: | --- | ---: | ---: | ---: |"]
    for layout, (count, cores, memory) in LAYOUTS.items():
        group = [run for run in runs if run["layout"] == layout]
        assert len(group) == 3, (layout, len(group))
        times = [run["action_seconds"] for run in group]
        tasks = sorted({" + ".join(str(stage["tasks"]) for stage in run["stages"]) for run in group})
        totals = [median(sum(stage[key] for stage in run["stages"]) for run in group)
                  for key in ("executor_run_seconds", "executor_cpu_seconds", "gc_seconds")]
        core_label = "core" if cores == 1 else "cores"
        lines.append(f"| {count} × {cores} {core_label}, {memory} GiB | {median(times):.2f} | {min(times):.2f}–{max(times):.2f} | "
                     f"{' / '.join(tasks)} | " + " | ".join(f"{total:.1f}" for total in totals) + " |")
    lines += ["", "| Application | Layout | Seconds | Executors (cores, MiB) | Final joins | Partitions read |",
              "| --- | --- | ---: | --- | --- | ---: |"]
    for run in runs:
        resources = ", ".join(f"({item['cores']}, {item['launched_memory_mib']})" for item in run["executors"])
        lines.append(f"| {run['application_id']} | {run['layout']} | {run['action_seconds']:.2f} | {resources} | "
                     f"{', '.join(run['final_joins'])} | {run['review_scan']['number of partitions read']} |")
    summary = "\n".join(lines) + "\n"
    (root / "summary.json").write_text(json.dumps(runs, indent=2) + "\n", encoding="utf-8")
    (root / "summary.md").write_text(summary, encoding="utf-8")
    (root / "commands.sh").write_text("".join(
        f"# {run['application_id']} {run['directory']}\n{(root / run['directory'] / 'command.sh').read_text()}"
        for run in runs), encoding="utf-8")
    print(summary)
    print(f"All 9 runs matched the baseline. Saved {root}/summary.md")


if __name__ == "__main__":
    main()
