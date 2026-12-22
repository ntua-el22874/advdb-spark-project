"""Write Q3 checkpoint manifests and check the provenance of resumed runs."""

import argparse
import hashlib
import json
import os
import shutil
import subprocess
import sys
import tempfile
from datetime import datetime, timezone
from pathlib import Path


def git(repo, *args):
    return subprocess.check_output(["git", "-C", str(repo), *args])


def fingerprint(path):
    return hashlib.sha256(path.read_bytes()).hexdigest() if path.is_file() else None


def source_files(repo):
    paths = git(repo, "ls-files", "-z", "--cached", "--others", "--exclude-standard", "--", "queries", "scripts")
    return {os.fsdecode(name): fingerprint(repo / os.fsdecode(name))
            for name in sorted(set(paths.split(b"\0")) - {b""})}


def experiment_settings():
    env = os.environ
    settings = {
        "ADVDB_DATA_DIR": str(Path(env.get("ADVDB_DATA_DIR") or "~/advdb").expanduser().resolve()),
        "SPARK_MASTER": env.get("SPARK_MASTER", "spark://127.0.0.1:7077"),
        "PYSPARK_PYTHON": env.get("PYSPARK_PYTHON", "python3"),
        "EXECUTOR_CORES": env.get("EXECUTOR_CORES", "1"),
        "EXECUTOR_MEMORY": env.get("EXECUTOR_MEMORY", "2g"),
        "TOTAL_EXECUTOR_CORES": env.get("TOTAL_EXECUTOR_CORES", "4"),
        "DRIVER_MEMORY": env.get("DRIVER_MEMORY", "2g"),
    }
    for key in ("JAVA_HOME", "SPARK_HOME", "SPARK_CONF_DIR", "SPARK_LOCAL_IP", "SPARK_LOCAL_DIRS"):
        settings[key] = env.get(key) or None

    submit = (str(Path(settings["SPARK_HOME"]) / "bin" / "spark-submit")
              if settings["SPARK_HOME"] else shutil.which("spark-submit"))
    submit_path = Path(submit).resolve() if submit else None
    conf_dir = settings["SPARK_CONF_DIR"]
    if not conf_dir and submit_path:
        conf_dir = submit_path.parent.parent / "conf"
    settings["spark_submit"] = str(submit_path) if submit_path else None
    settings["spark_submit_digest"] = fingerprint(submit_path) if submit_path else None
    settings["spark_config_files"] = {
        name: fingerprint(Path(conf_dir) / name)
        for name in ("spark-defaults.conf", "spark-env.sh", "log4j2.properties")
    } if conf_dir else {}
    settings["python_executable"] = str(Path(sys.executable).resolve())
    settings["python_version"] = sys.version
    # JVM and Spark options can contain credentials. Compare their digests.
    settings["environment_digests"] = {
        key: hashlib.sha256(os.fsencode(env[key])).hexdigest()
        for key in ("JAVA_TOOL_OPTIONS", "JDK_JAVA_OPTIONS", "_JAVA_OPTIONS", "PYTHONPATH",
                    "PYSPARK_DRIVER_PYTHON", "PYSPARK_SUBMIT_ARGS", "SPARK_SUBMIT_OPTS",
                    "SPARK_REMOTE", "SPARK_CONNECT_MODE_ENABLED")
        if key in env
    }
    return settings


def changed_keys(previous, current):
    return sorted(key for key in previous.keys() | current.keys() if previous.get(key) != current.get(key))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("repo", type=Path)
    parser.add_argument("checkpoint", type=Path)
    parser.add_argument("--mode", choices=("full", "fixture"), default="full")
    parser.add_argument("--baseline")
    parser.add_argument("--resume", action="store_true")
    args = parser.parse_args()

    revision = git(args.repo, "rev-parse", "HEAD").decode().strip()
    sources = source_files(args.repo)
    settings = experiment_settings()
    manifest_path = args.checkpoint / "manifest.json"
    mode, baseline = args.mode, args.baseline or None
    if args.resume:
        if not manifest_path.is_file():
            parser.exit(2, f"Missing Q3 checkpoint manifest in {args.checkpoint}\n")
        original = json.loads(manifest_path.read_text(encoding="utf-8"))
        if "source_files" not in original:
            parser.exit(2, "This checkpoint predates source fingerprints. Start a new checkpoint.\n")
        changes = []
        if original["git_revision"] != revision:
            changes.append(f"Git revision changed ({original['git_revision']} -> {revision})")
        if files := changed_keys(original["source_files"], sources):
            changes.append(f"source files changed ({', '.join(files)})")
        if keys := changed_keys(original["settings"], settings):
            changes.append(f"experiment settings changed ({', '.join(keys)})")
        if changes:
            parser.exit(2, "Cannot resume Q3 checkpoint: " + "; ".join(changes) + "\n")
        mode, baseline = original["mode"], original["baseline_source"]
        resumes = args.checkpoint / "resumes"
        resumes.mkdir(exist_ok=True)
        manifest_path = Path(tempfile.mkdtemp(prefix="resume.", dir=resumes)) / "manifest.json"

    status_args = ("status", "--porcelain=v1", "--untracked-files=no")
    status = os.fsdecode(git(args.repo, *status_args)).splitlines()
    manifest = {
        "started_utc": datetime.now(timezone.utc).isoformat(),
        "mode": mode,
        "baseline_source": baseline,
        "git_revision": revision,
        "tracked_files_modified": bool(status),
        "tracked_source_files_modified": bool(git(args.repo, *status_args, "--", "queries", "scripts")),
        "tracked_status": status,
        "source_files": sources,
        "settings": settings,
    }
    manifest_path.write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()
