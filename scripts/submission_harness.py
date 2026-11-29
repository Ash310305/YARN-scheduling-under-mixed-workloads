#!/usr/bin/env python3
"""Submit competing Python Hadoop Streaming jobs and record execution timestamps."""

import argparse
import csv
import json
import re
import subprocess
import threading
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, List, Optional


APP_ID_RE = re.compile(r"(application_\d+_\d+)")
JOB_ID_RE = re.compile(r"(job_\d+_\d+)")

MAPPER_PY = """import sys, time
work_ms = int(sys.argv[1]) if len(sys.argv) > 1 else 0
sleep_sec = work_ms / 1000.0
for idx, line in enumerate(sys.stdin):
    tokens = line.strip().split()
    if not tokens:
        continue
    for tok in tokens[1:]:
        sys.stdout.write("%s\\t1\\n" % tok.lower())
    if sleep_sec > 0 and idx % 250 == 0:
        time.sleep(sleep_sec)
"""

REDUCER_PY = """import sys
current_key = None
total = 0
for line in sys.stdin:
    parts = line.rstrip("\\n").split("\\t")
    if len(parts) != 2:
        continue
    key, val = parts
    try:
        count = int(val)
    except ValueError:
        continue
    if key == current_key:
        total += count
    else:
        if current_key is not None:
            sys.stdout.write("%s\\t%d\\n" % (current_key, total))
        current_key = key
        total = count
if current_key is not None:
    sys.stdout.write("%s\\t%d\\n" % (current_key, total))
"""


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def stage_streaming_scripts(container: str, remote_dir: str = "/tmp/yarn_streaming") -> None:
    """Write lightweight Python mapper and reducer scripts inside the RM container."""
    script_payload = (
        f"mkdir -p {remote_dir} && "
        f"cat <<'EOF' > {remote_dir}/mapper.py\n{MAPPER_PY}EOF\n"
        f"cat <<'EOF' > {remote_dir}/reducer.py\n{REDUCER_PY}EOF\n"
        f"chmod +x {remote_dir}/mapper.py {remote_dir}/reducer.py"
    )
    subprocess.run(["docker", "exec", container, "bash", "-c", script_payload], check=True)


def run_single_job(
    job: Dict,
    container: str,
    run_id: str,
    scheduler: str,
    remote_dir: str,
    results: List[Dict],
    lock: threading.Lock,
) -> None:
    delay = float(job.get("delay_sec", 0.0))
    if delay > 0:
        time.sleep(delay)

    queue = job.get("queue", "default")
    num_reducers = int(job.get("num_reducers", 1))
    work_ms = int(job.get("work_ms", 0))
    input_path = job["input_path"]
    output_path = job["output_path"]

    streaming_jar_cmd = (
        "STREAMING_JAR=$(find /opt/hadoop/share/hadoop/tools/lib -name 'hadoop-streaming-*.jar' | head -n 1) && "
        "hadoop jar \"$STREAMING_JAR\" "
        f"-D mapreduce.job.name='{run_id}_{job['name']}' "
        f"-D mapreduce.job.queuename='{queue}' "
        f"-D mapreduce.job.reduces='{num_reducers}' "
        f"-files '{remote_dir}/mapper.py,{remote_dir}/reducer.py' "
        f"-mapper 'python mapper.py {work_ms}' "
        f"-reducer 'python reducer.py' "
        f"-input '{input_path}' "
        f"-output '{output_path}'"
    )

    submit_epoch = time.time()
    submit_iso = utc_now_iso()
    start_monotonic = time.monotonic()

    proc = subprocess.run(
        ["docker", "exec", container, "bash", "-c", streaming_jar_cmd],
        capture_output=True,
        text=True,
        check=False,
    )

    elapsed_sec = round(time.monotonic() - start_monotonic, 3)
    finish_epoch = time.time()
    finish_iso = utc_now_iso()
    combined_out = f"{proc.stdout}\n{proc.stderr}"

    app_match = APP_ID_RE.search(combined_out)
    job_match = JOB_ID_RE.search(combined_out)

    record = {
        "run_id": run_id,
        "scheduler": scheduler,
        "job_name": job["name"],
        "tier": job.get("tier", "unknown"),
        "queue": queue,
        "num_reducers": num_reducers,
        "work_ms": work_ms,
        "input_path": input_path,
        "output_path": output_path,
        "application_id": app_match.group(1) if app_match else None,
        "mapreduce_job_id": job_match.group(1) if job_match else None,
        "submit_time_utc": submit_iso,
        "finish_time_utc": finish_iso,
        "submit_epoch": round(submit_epoch, 3),
        "finish_epoch": round(finish_epoch, 3),
        "client_elapsed_sec": elapsed_sec,
        "return_code": proc.returncode,
        "status": "SUCCEEDED" if proc.returncode == 0 else "FAILED",
        "stderr_tail": "\n".join(proc.stderr.strip().splitlines()[-8:]) if proc.stderr else "",
    }

    with lock:
        results.append(record)
        print(
            f"[{record['status']}] {record['job_name']} "
            f"(queue={queue}, app={record['application_id']}, elapsed={elapsed_sec}s)"
        )


def main() -> int:
    parser = argparse.ArgumentParser(description="Submit jobs from a workload plan to YARN.")
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--scheduler", required=True)
    parser.add_argument("--scenario", required=True)
    parser.add_argument("--plan-file", required=True)
    parser.add_argument("--container", default="hadoop-resourcemanager")
    parser.add_argument("--output-dir", default="runs")
    args = parser.parse_args()

    plan_data = json.loads(Path(args.plan_file).read_text(encoding="utf-8"))
    jobs = plan_data["jobs"]

    run_dir = Path(args.output_dir) / args.run_id
    run_dir.mkdir(parents=True, exist_ok=True)

    stage_streaming_scripts(args.container)

    results: List[Dict] = []
    lock = threading.Lock()
    threads: List[threading.Thread] = []

    run_start_iso = utc_now_iso()
    run_start_mono = time.monotonic()

    for job in jobs:
        t = threading.Thread(
            target=run_single_job,
            args=(job, args.container, args.run_id, args.scheduler, "/tmp/yarn_streaming", results, lock),
        )
        t.start()
        threads.append(t)

    for t in threads:
        t.join()

    total_wall_sec = round(time.monotonic() - run_start_mono, 3)
    run_end_iso = utc_now_iso()

    results.sort(key=lambda r: r["submit_epoch"])

    jsonl_path = run_dir / "jobs.jsonl"
    with jsonl_path.open("w", encoding="utf-8") as fh:
        for row in results:
            fh.write(json.dumps(row) + "\n")

    csv_path = run_dir / "jobs.csv"
    if results:
        fieldnames = list(results[0].keys())
        with csv_path.open("w", newline="", encoding="utf-8") as fh:
            writer = csv.DictWriter(fh, fieldnames=fieldnames)
            writer.writeheader()
            writer.writerows(results)

    summary = {
        "run_id": args.run_id,
        "scheduler": args.scheduler,
        "scenario": args.scenario,
        "start_time_utc": run_start_iso,
        "end_time_utc": run_end_iso,
        "total_wall_sec": total_wall_sec,
        "jobs_total": len(results),
        "jobs_succeeded": sum(1 for r in results if r["status"] == "SUCCEEDED"),
        "jobs_failed": sum(1 for r in results if r["status"] == "FAILED"),
    }
    (run_dir / "harness_summary.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
    print(f"Saved job records to {jsonl_path} and {csv_path} (wall={total_wall_sec}s)")
    return 0 if summary["jobs_failed"] == 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())