#!/usr/bin/env python3
"""Generate repeatable Hadoop Streaming workload specs and invoke submission_harness.py."""

import argparse
import json
import subprocess
import sys
import uuid
from pathlib import Path
from typing import Dict, List


SCRIPT_DIR = Path(__file__).resolve().parent
HARNESS_PATH = SCRIPT_DIR / "submission_harness.py"


def build_jobs(
    scenario: str,
    scheduler: str,
    hdfs_input_base: str = "/benchmarks/input",
    hdfs_output_base: str = "/benchmarks/output",
) -> List[Dict]:
    """Return a list of job specifications for a given experiment scenario."""
    default_queue = "default" if scheduler == "fifo" else "batch"
    fast_queue = "default" if scheduler == "fifo" else "interactive"

    if scenario == "baseline":
        return [
            {
                "name": "base_short_1",
                "tier": "short",
                "queue": default_queue,
                "delay_sec": 0.0,
                "work_ms": 150,
                "num_reducers": 1,
                "input_path": f"{hdfs_input_base}/short/short.txt",
                "output_path": f"{hdfs_output_base}/baseline/base_short_1",
            },
            {
                "name": "base_medium_1",
                "tier": "medium",
                "queue": default_queue,
                "delay_sec": 1.0,
                "work_ms": 200,
                "num_reducers": 2,
                "input_path": f"{hdfs_input_base}/medium/medium.txt",
                "output_path": f"{hdfs_output_base}/baseline/base_medium_1",
            },
        ]

    if scenario == "contention":
        # Heavy/long job submitted first, followed by short jobs competing for containers
        return [
            {
                "name": "heavy_long_job",
                "tier": "long",
                "queue": default_queue,
                "delay_sec": 0.0,
                "work_ms": 400,
                "num_reducers": 2,
                "input_path": f"{hdfs_input_base}/long/long.txt",
                "output_path": f"{hdfs_output_base}/contention/heavy_long_job",
            },
            {
                "name": "short_job_1",
                "tier": "short",
                "queue": fast_queue,
                "delay_sec": 1.5,
                "work_ms": 100,
                "num_reducers": 1,
                "input_path": f"{hdfs_input_base}/short/short.txt",
                "output_path": f"{hdfs_output_base}/contention/short_job_1",
            },
            {
                "name": "short_job_2",
                "tier": "short",
                "queue": fast_queue,
                "delay_sec": 2.5,
                "work_ms": 100,
                "num_reducers": 1,
                "input_path": f"{hdfs_input_base}/short/short.txt",
                "output_path": f"{hdfs_output_base}/contention/short_job_2",
            },
        ]

    if scenario == "multi_queue":
        return [
            {
                "name": "batch_med_1",
                "tier": "medium",
                "queue": default_queue,
                "delay_sec": 0.0,
                "work_ms": 250,
                "num_reducers": 2,
                "input_path": f"{hdfs_input_base}/medium/medium.txt",
                "output_path": f"{hdfs_output_base}/multi_queue/batch_med_1",
            },
            {
                "name": "interactive_short_1",
                "tier": "short",
                "queue": fast_queue,
                "delay_sec": 1.0,
                "work_ms": 100,
                "num_reducers": 1,
                "input_path": f"{hdfs_input_base}/short/short.txt",
                "output_path": f"{hdfs_output_base}/multi_queue/interactive_short_1",
            },
            {
                "name": "interactive_short_2",
                "tier": "short",
                "queue": fast_queue,
                "delay_sec": 1.5,
                "work_ms": 100,
                "num_reducers": 1,
                "input_path": f"{hdfs_input_base}/short/short.txt",
                "output_path": f"{hdfs_output_base}/multi_queue/interactive_short_2",
            },
        ]

    raise ValueError(f"Unsupported scenario: {scenario}")


def main() -> int:
    parser = argparse.ArgumentParser(description="Generate and run YARN scheduler workloads.")
    parser.add_argument("--scheduler", required=True, choices=["fifo", "capacity", "fair"])
    parser.add_argument(
        "--scenario",
        default="contention",
        choices=["baseline", "contention", "multi_queue"],
    )
    parser.add_argument("--run-id", default=None, help="Optional run identifier")
    parser.add_argument("--repeats", type=int, default=1, help="Number of repetitions")
    parser.add_argument(
        "--output-dir",
        default=str(SCRIPT_DIR.parent / "runs"),
        help="Directory to store run logs and job records",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Print generated job plan without submitting to Hadoop",
    )
    args = parser.parse_args()

    for rep in range(1, args.repeats + 1):
        run_id = args.run_id if (args.run_id and args.repeats == 1) else (
            f"{args.scheduler}_{args.scenario}_r{rep}_{uuid.uuid4().hex[:6]}"
        )
        jobs = build_jobs(args.scenario, args.scheduler)
        # Make HDFS output paths unique per run_id so re-runs never collide
        for job in jobs:
            job["output_path"] = f"{job['output_path']}/{run_id}"

        plan_file = Path(args.output_dir) / run_id / "workload_plan.json"
        plan_file.parent.mkdir(parents=True, exist_ok=True)
        plan_file.write_text(json.dumps({"run_id": run_id, "scheduler": args.scheduler, "scenario": args.scenario, "jobs": jobs}, indent=2))

        if args.dry_run:
            print(f"[DRY RUN] Planned {len(jobs)} jobs for {run_id} -> {plan_file}")
            continue

        cmd = [
            sys.executable,
            str(HARNESS_PATH),
            "--run-id",
            run_id,
            "--scheduler",
            args.scheduler,
            "--scenario",
            args.scenario,
            "--plan-file",
            str(plan_file),
            "--output-dir",
            args.output_dir,
        ]
        print(f"Starting run '{run_id}' ({args.scheduler} / {args.scenario})...")
        completed = subprocess.run(cmd, check=False)
        if completed.returncode != 0:
            print(f"Warning: run '{run_id}' exited with code {completed.returncode}", file=sys.stderr)

    return 0


if __name__ == "__main__":
    raise SystemExit(main())