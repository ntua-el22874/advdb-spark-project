"""Verify Q3 experiments against Q3A and report plans, tasks and timings."""

import argparse
import json
import re
from collections import defaultdict
from pathlib import Path
from statistics import median

from verify_q1 import check_rows
from verify_q3 import verify_audit


def read_json(path):
    return json.loads(path.read_text(encoding="utf-8"))


def join_operators(plan):
    joins = re.findall(r"\b(\w*Join|CartesianProduct) (Inner|LeftAnti)( Build(?:Left|Right))?", plan)
    return {
        label: sorted({operator + build for operator, join_type, build in joins if join_type == kind})
        for label, kind in (("review_user", "Inner"), ("anti", "LeftAnti"))
    }


def summarize_run(root, directory, reference, reference_bytes):
    label = directory.parent.name.rsplit(".", 1)[0]
    relative = directory.relative_to(root)
    run = {"label": label, "directory": relative.as_posix()}
    failed = {"status": "failed", "error_log": (relative / "stderr.log").as_posix()}
    completed = root / "completed"
    marker = completed / label
    if completed.is_dir():
        run["selected_attempt"] = marker.is_file() and (root / marker.read_text().strip()).resolve() == directory.parent.resolve()
        if not run["selected_attempt"]:
            return {**run, **failed}
    metadata = directory / "q3.run.json"
    if not metadata.exists():
        return {**run, **failed}
    run.update(read_json(metadata))
    initial_path = directory / "q3.initial.plan.txt"
    if initial_path.exists():
        run["initial_joins"] = join_operators(initial_path.read_text(encoding="utf-8"))
    application_id = run["application_id"]
    log_root = root / "event-logs"
    event_dir = log_root / f"eventlog_v2_{application_id}"
    event_logs = sorted(event_dir.glob("events_*")) or sorted(log_root.glob(f"{application_id}*"))
    run["event_logs"] = [path.relative_to(root).as_posix() for path in event_logs if path.is_file()]
    result_path = directory / "q3.rows.json"
    metrics_path = directory / "q3.metrics.json"
    if run["explain_only"]:
        return {**run, "status": "explain-only"} if initial_path.is_file() else {**run, **failed}
    if not result_path.is_file() or not metrics_path.is_file():
        return {**run, **failed}
    metrics = read_json(metrics_path)
    rows = read_json(result_path)
    check_rows(rows, reference)
    run.update(
        status="verified",
        row_count=len(rows),
        exact_file_match=result_path.read_bytes() == reference_bytes,
        action_seconds=metrics["action_seconds"],
    )
    assert metrics["row_count"] == len(rows), metrics
    assert run["event_logs"], run
    final_plan = (directory / "q3.plan.txt").read_text(encoding="utf-8")
    if run["aqe"]:
        assert "== Final Plan ==" in final_plan and "== Initial Plan ==" in final_plan, run
        final_plan = final_plan.split("== Final Plan ==", 1)[1].split("== Initial Plan ==", 1)[0]
    run["final_joins"] = join_operators(final_plan)
    expected_join = {"BROADCAST": "BroadcastHashJoin", "MERGE": "SortMergeJoin",
                     "SHUFFLE_HASH": "ShuffledHashJoin"}.get(run["hint"])
    if expected_join:
        run["hint_applied"] = all(
            any(operator.startswith(expected_join) for operator in run[phase]["review_user"])
            for phase in ("initial_joins", "final_joins")
        )

    jobs_path = directory / "ui-jobs.json"
    stages_path = directory / "ui-stages.json"
    if not jobs_path.exists() or not stages_path.exists():
        return {**run, "status": "missing UI evidence"}
    jobs = [job for job in read_json(jobs_path) if job.get("jobGroup") == "q3"]
    assert jobs and all(job["status"] == "SUCCEEDED" for job in jobs), jobs
    stages = {stage_id for job in jobs for stage_id in job["stageIds"]}
    executed = [
        stage for stage in sorted(read_json(stages_path), key=lambda stage: (stage["stageId"], stage["attemptId"]))
        if stage["stageId"] in stages and stage["status"] in ("COMPLETE", "FAILED")
    ]
    run["stage_tasks"] = [
        {"stage": stage["stageId"], "attempt": stage["attemptId"],
         "status": stage["status"], "tasks": stage["numTasks"]}
        for stage in executed
    ]
    assert run["stage_tasks"], run
    run["total_tasks"] = sum(stage["tasks"] for stage in run["stage_tasks"])
    run["shuffle_write_bytes"] = sum(stage["shuffleWriteBytes"] for stage in executed)
    run["disk_spill_bytes"] = sum(stage["diskBytesSpilled"] for stage in executed)
    run["ui_plan_pages"] = [path.relative_to(root).as_posix() for path in sorted(directory.glob("ui-sql-*.html"))]
    if not run["ui_plan_pages"]:
        return {**run, "status": "missing UI evidence"}
    executor_log = (directory / "stderr.log").read_text(encoding="utf-8", errors="replace")
    run["hint_warnings"] = [line for line in executor_log.splitlines() if "HintErrorLogger" in line]
    executors = [item for item in read_json(directory / "ui-executors.json") if item["id"] != "driver"]
    run["executor_ids"] = sorted(f"{application_id}/{item['id']}" for item in executors)
    run["executor_total_cores"] = sum(item["totalCores"] for item in executors)
    return run


def summarize_configs(runs):
    groups = defaultdict(list)
    for run in runs:
        if run["status"] == "verified" and run.get("selected_attempt", True):
            groups[run["api"], run["hint"], run["aqe"]].append(run)
    configs = []
    for (api, hint, aqe), group in groups.items():
        times = [run["action_seconds"] for run in group]
        configs.append({
            "api": api,
            "hint": hint,
            "aqe": aqe,
            "repetitions": len(group),
            "median_seconds": median(times),
            "min_seconds": min(times),
            "max_seconds": max(times),
            "tasks": [run["total_tasks"] for run in group],
            "executed_stages": [len(run["stage_tasks"]) for run in group],
            "application_ids": [run["application_id"] for run in group],
        })
    return sorted(configs, key=lambda config: (not config["aqe"], config["median_seconds"]))


def select_aqe_off_candidate(runs):
    verified = defaultdict(list)
    for run in runs:
        if run["status"] == "verified" and run["aqe"] and run.get("selected_attempt", True):
            verified[run["label"]].append(run)

    missing = []
    candidates = []
    for api in ("dataframe", "sql"):
        for hint in ("default", "BROADCAST", "MERGE", "SHUFFLE_HASH"):
            times = []
            for repeat in range(1, 4):
                label = f"q3-{api}-{hint.lower()}-on-{repeat}"
                matching = verified[label]
                if len(matching) != 1 or (matching[0]["api"], matching[0]["hint"]) != (api, hint):
                    missing.append(label)
                else:
                    times.append(matching[0]["action_seconds"])
            if len(times) == 3:
                candidates.append((median(times), api, hint))

    if missing:
        raise ValueError("AQE-off selection requires all 24 AQE-on runs to verify. "
                         f"Missing or invalid: {', '.join(missing)}")
    _, api, hint = min(candidates)
    return api, hint


def show_joins(joins):
    return " / ".join(", ".join(joins[key]) or "absent" for key in ("review_user", "anti"))


def markdown(configs, runs, candidate_pairs):
    lines = [
        "# Q3 join strategy and AQE",
        "",
        "| API | Hint | AQE | Runs | Median s | Min–max s | Executed stages by run | Stage tasks by run |",
        "| --- | --- | --- | ---: | ---: | ---: | --- | --- |",
    ]
    for config in configs:
        stages = ", ".join(map(str, config["executed_stages"]))
        tasks = ", ".join(map(str, config["tasks"]))
        aqe = "on" if config["aqe"] else "off"
        lines.append(
            f"| {config['api']} | {config['hint']} | {aqe} | {config['repetitions']} | "
            f"{config['median_seconds']:.2f} | {config['min_seconds']:.2f}–{config['max_seconds']:.2f} | "
            f"{stages} | {tasks} |"
        )
    lines += [
        "",
        f"Nested-loop candidate pairs before the join predicate: {candidate_pairs:,}.",
        "",
        "Operator order in each plan column is review–user join / left anti join.",
        "",
        "| Run | Application ID | Result | Initial operators | Final operators | Tasks per executed stage |",
        "| --- | --- | --- | --- | --- | --- |",
    ]
    for run in runs:
        status = run["status"]
        if run.get("hint_applied") is False:
            status += ", requested operator absent from at least one plan"
        stage_tasks = ", ".join(str(stage["tasks"]) for stage in run.get("stage_tasks", []))
        lines.append(
            f"| [{run['label']}]({run['directory']}/) | {run.get('application_id', 'unavailable')} "
            f"| {status} | {show_joins(run['initial_joins']) if 'initial_joins' in run else 'unavailable'} "
            f"| {show_joins(run['final_joins']) if 'final_joins' in run else 'unavailable'} | {stage_tasks} |"
        )
    return "\n".join(lines) + "\n"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("result_root", type=Path)
    parser.add_argument("q3a_rows", type=Path)
    parser.add_argument("--winner", action="store_true")
    args = parser.parse_args()
    root = args.result_root
    reference_bytes = args.q3a_rows.read_bytes()
    reference = json.loads(reference_bytes)
    runs = [
        summarize_run(root, directory, reference, reference_bytes)
        for directory in sorted(root.glob("q3-*/repeat-*"))
    ]
    app_ids = [run["application_id"] for run in runs if "application_id" in run]
    assert len(app_ids) == len(set(app_ids)), app_ids
    audit, _, _ = verify_audit(args.q3a_rows.parent)
    if args.winner:
        try:
            print(*select_aqe_off_candidate(runs))
        except ValueError as error:
            parser.exit(1, f"{error}\n")
        return
    configs = summarize_configs(runs)
    # The Q3A audit reconciled all review rows and user rows to distinct, non-null IDs.
    reviews, users = audit["distinct_review_ids"], audit["distinct_user_ids"]
    assert audit["review_rows_after_lookup"] == reviews and audit["user_rows"] == users, audit
    ui_page = next(
        (run["ui_plan_pages"][0] for run in runs
         if run["status"] == "verified" and run["aqe"] and run["hint"] == "default"), None
    )
    input_evidence = None
    if ui_page:
        sql_details = (root / ui_page).with_suffix(".json")
        filtered_counts = {
            int(metric["value"].replace(",", ""))
            for node in read_json(sql_details)["nodes"]
            if node["nodeName"] == "Filter"
            for metric in node["metrics"]
            if metric["name"] == "number of output rows"
        }
        assert {reviews, users} <= filtered_counts, filtered_counts
        input_evidence = sql_details.relative_to(root).as_posix()
    candidate_pairs = reviews * users
    summary = {"q3a_rows": str(args.q3a_rows), "candidate_pairs": candidate_pairs,
               "review_rows": reviews, "user_rows": users,
               "candidate_pair_input_evidence": input_evidence,
               "configurations": configs, "runs": runs}
    (root / "summary.json").write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")
    (root / "summary.md").write_text(markdown(configs, runs, candidate_pairs), encoding="utf-8")


if __name__ == "__main__":
    main()
