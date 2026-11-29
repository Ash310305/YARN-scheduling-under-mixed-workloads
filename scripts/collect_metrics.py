#!/usr/bin/env python3
"""Collect YARN cluster/queue/app metrics and write reproducible run metadata."""

import argparse
import csv
import json
import shutil
import time
import urllib.error
import urllib.request
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def fetch_json(url: str, timeout: float = 5.0) -> Optional[Dict[str, Any]]:
    try:
        with urllib.request.urlopen(url, timeout=timeout) as resp:
            return json.loads(resp.read().decode("utf-8"))
    except (urllib.error.URLError, urllib.error.HTTPError, TimeoutError, json.JSONDecodeError):
        return None


def snapshot_configs(project_root: Path, run_dir: Path) -> List[str]:
    """Copy active or scheduler XML files into the run archive for exact reproducibility."""
    cfg_archive = run_dir / "config_snapshot"
    cfg_archive.mkdir(parents=True, exist_ok=True)
    copied: List[str] = []

    candidates = [
        project_root / "config" / "active",
        project_root / "docker" / "env" / "cluster.env",
    ]
    active_dir = candidates[0]
    if active_dir.exists() and active_dir.is_dir():
        for xml_file in sorted(active_dir.glob("*.xml")):
            dest = cfg_archive / xml_file.name
            shutil.copy2(xml_file, dest)
            copied.append(str(dest.relative_to(project_root)))

    env_file = candidates[1]
    if env_file.exists() and env_file.is_file():
        dest = cfg_archive / env_file.name
        shutil.copy2(env_file, dest)
        copied.append(str(dest.relative_to(project_root)))

    return copied


def first_mapping(value: Any) -> Dict[str, Any]:
    """Return the first mapping from a YARN REST value, if present."""
    if isinstance(value, dict):
        return value
    if isinstance(value, list) and value:
        return value[0] if isinstance(value[0], dict) else {}
    return {}


def resource_values(resource: Any) -> Dict[str, int]:
    """Normalize YARN memory/vcore values across scheduler API response shapes."""
    value = first_mapping(resource)
    memory = value.get("memory")
    vcores = value.get("vCores", value.get("vcores"))
    if memory is None:
        resource_info = first_mapping(value.get("resourceInformations"))
        entries = resource_info.get("resourceInformation", [])
        if isinstance(entries, dict):
            entries = [entries]
        for entry in entries:
            if not isinstance(entry, dict):
                continue
            name = entry.get("name")
            if name == "memory-mb":
                memory = entry.get("value")
            elif name == "vcores":
                vcores = entry.get("value")
    return {
        "memory_mb": int(memory) if isinstance(memory, (int, float)) else 0,
        "vcores": int(vcores) if isinstance(vcores, (int, float)) else 0,
    }


def extract_queue_shares(scheduler_payload: Any) -> tuple[List[Dict[str, Any]], List[Dict[str, Any]]]:
    """Extract queue and user resource shares from Capacity or Fair scheduler JSON."""
    queue_rows: List[Dict[str, Any]] = []
    user_rows: List[Dict[str, Any]] = []
    root = first_mapping(scheduler_payload).get("scheduler")
    root = first_mapping(root).get("schedulerInfo")
    if not isinstance(root, dict):
        return queue_rows, user_rows

    scheduler_type = str(root.get("type", ""))

    def visit_queue(queue: Dict[str, Any], parent_name: str = "") -> None:
        queue_name = str(queue.get("queueName", queue.get("name", parent_name or "root")))
        used_resource = queue.get("resourcesUsed")
        if not used_resource:
            used_resource = queue.get("usedResources")
        if not used_resource:
            used_resource = queue.get("used")
        if not used_resource:
            used_resource = queue.get("usedResource")
        resources = resource_values(used_resource)

        configured = queue.get("capacity")
        if configured is None:
            configured = queue.get("weight")
        if isinstance(configured, (int, float)):
            configured_pct = float(configured)
            if scheduler_type and "capacity" in scheduler_type.lower():
                configured_pct = configured_pct * 100.0 if configured_pct <= 1.0 else configured_pct
        else:
            configured_pct = None

        used_capacity = queue.get("usedCapacity")
        if not isinstance(used_capacity, (int, float)):
            fair_share = queue.get("fairShare")
            used_capacity = resource_values(fair_share).get("memory_mb") if fair_share else None

        queue_rows.append({
            "queue": queue_name,
            "scheduler_type": scheduler_type or "unknown",
            "configured_capacity_pct": configured_pct,
            "used_capacity_pct": float(used_capacity) if isinstance(used_capacity, (int, float)) else None,
            "used_memory_mb": resources["memory_mb"],
            "used_vcores": resources["vcores"],
            "active_applications": int(queue.get("numActiveApplications", queue.get("numApplications", queue.get("activeApplications", 0))) or 0),
            "pending_applications": int(queue.get("numPendingApplications", queue.get("pendingApplications", 0)) or 0),
        })

        users = queue.get("users")
        if isinstance(users, dict):
            users = users.get("user", users)
        if not users:
            users = []
        if isinstance(users, dict):
            users = [users]
        if isinstance(users, list):
            for user in users:
                if not isinstance(user, dict):
                    continue
                user_resource = user.get("resourcesUsed") or user.get("usedResources") or user.get("used")
                user_resources = resource_values(user_resource)
                user_rows.append({
                    "queue": queue_name,
                    "user": str(user.get("username", user.get("user", user.get("name", "unknown")))),
                    "used_memory_mb": user_resources["memory_mb"],
                    "used_vcores": user_resources["vcores"],
                    "active_applications": int(user.get("activeApplications", user.get("numActiveApplications", 0)) or 0),
                    "pending_applications": int(user.get("pendingApplications", user.get("numPendingApplications", 0)) or 0),
                })

        nested = queue.get("childQueues")
        if not nested:
            nested = queue.get("children")
        if not nested:
            nested = queue.get("queues")
        if isinstance(nested, dict):
            nested = nested.get("queue", nested)
        if isinstance(nested, dict):
            nested = [nested]
        if isinstance(nested, list):
            for child in nested:
                if isinstance(child, dict):
                    visit_queue(child, queue_name)

    nested_root = root.get("rootQueue")
    if isinstance(nested_root, dict):
        visit_queue(nested_root)
        return queue_rows, user_rows

    nested_root = root.get("queues")
    if isinstance(nested_root, dict):
        nested_root = nested_root.get("queue", nested_root)
    if isinstance(nested_root, dict):
        nested_root = [nested_root]
    if isinstance(nested_root, list):
        for queue in nested_root:
            if isinstance(queue, dict):
                visit_queue(queue)
    elif isinstance(root, dict):
        visit_queue(root)

    return queue_rows, user_rows


def main() -> int:
    parser = argparse.ArgumentParser(description="Collect YARN metrics and run metadata.")
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--scheduler", default="unknown")
    parser.add_argument("--rm-url", default="http://localhost:8088")
    parser.add_argument("--runs-dir", default="runs")
    parser.add_argument("--poll-interval", type=float, default=2.0)
    parser.add_argument("--duration", type=float, default=0.0, help="0 = single post-run snapshot")
    args = parser.parse_args()

    script_dir = Path(__file__).resolve().parent
    project_root = script_dir.parent
    runs_dir = Path(args.runs_dir)
    if not runs_dir.is_absolute():
        runs_dir = project_root / runs_dir
    run_dir = runs_dir / args.run_id
    run_dir.mkdir(parents=True, exist_ok=True)

    base_ws = f"{args.rm_url.rstrip('/')}/ws/v1/cluster"
    snapshots_path = run_dir / "yarn_snapshots.jsonl"

    end_time = time.monotonic() + max(0.0, args.duration)
    poll_count = 0

    with snapshots_path.open("w", encoding="utf-8") as snap_fh:
        while True:
            poll_count += 1
            scheduler_payload = fetch_json(f"{base_ws}/scheduler")
            cluster_metrics_payload = fetch_json(f"{base_ws}/metrics")
            queue_shares, user_shares = extract_queue_shares(scheduler_payload)
            snap = {
                "timestamp_utc": utc_now_iso(),
                "poll_index": poll_count,
                "cluster_info": fetch_json(f"{base_ws}/info"),
                "cluster_metrics": cluster_metrics_payload,
                "scheduler": scheduler_payload,
                "queue_shares": queue_shares,
                "user_shares": user_shares,
                "apps": fetch_json(f"{base_ws}/apps"),
            }
            snap_fh.write(json.dumps(snap) + "\n")
            snap_fh.flush()

            if args.duration <= 0.0 or time.monotonic() >= end_time:
                break
            time.sleep(max(0.2, args.poll_interval))

    # Extract latest app telemetry from YARN REST API
    latest_snap = json.loads(snapshots_path.read_text(encoding="utf-8").splitlines()[-1])
    yarn_apps_raw = ((latest_snap.get("apps") or {}).get("apps") or {}).get("app") or []
    yarn_by_id: Dict[str, Dict[str, Any]] = {
        app["id"]: app for app in yarn_apps_raw if isinstance(app, dict) and "id" in app
    }

    jobs_jsonl = run_dir / "jobs.jsonl"
    enriched_rows: List[Dict[str, Any]] = []
    if jobs_jsonl.exists():
        for line in jobs_jsonl.read_text(encoding="utf-8").splitlines():
            if not line.strip():
                continue
            job = json.loads(line)
            app = yarn_by_id.get(job.get("application_id") or "", {})
            started_ms = app.get("startedTime")
            finished_ms = app.get("finishedTime")
            elapsed_ms = app.get("elapsedTime")

            wait_sec: Optional[float] = None
            if isinstance(started_ms, (int, float)) and job.get("submit_epoch"):
                wait_sec = round(max(0.0, (started_ms / 1000.0) - float(job["submit_epoch"])), 3)

            merged = {
                **job,
                "yarn_state": app.get("state"),
                "yarn_final_status": app.get("finalStatus"),
                "yarn_queue": app.get("queue", job.get("queue")),
                "yarn_started_time_ms": started_ms,
                "yarn_finished_time_ms": finished_ms,
                "yarn_elapsed_sec": round(float(elapsed_ms) / 1000.0, 3) if isinstance(elapsed_ms, (int, float)) else None,
                "estimated_queue_wait_sec": wait_sec,
                "allocated_mb": app.get("allocatedMB"),
                "allocated_vcores": app.get("allocatedVCores"),
                "memory_seconds": app.get("memorySeconds"),
                "vcore_seconds": app.get("vcoreSeconds"),
            }
            enriched_rows.append(merged)

    enriched_jsonl = run_dir / "enriched_jobs.jsonl"
    enriched_jsonl.write_text("\n".join(json.dumps(r) for r in enriched_rows) + ("\n" if enriched_rows else ""), encoding="utf-8")

    enriched_csv = run_dir / "enriched_jobs.csv"
    if enriched_rows:
        fieldnames = list(enriched_rows[0].keys())
        with enriched_csv.open("w", newline="", encoding="utf-8") as fh:
            writer = csv.DictWriter(fh, fieldnames=fieldnames)
            writer.writeheader()
            writer.writerows(enriched_rows)

    copied_configs = snapshot_configs(project_root, run_dir)
    cluster_info = ((latest_snap.get("cluster_info") or {}).get("clusterInfo")) or {}
    cluster_metrics = ((latest_snap.get("cluster_metrics") or {}).get("clusterMetrics")) or {}

    metadata = {
        "run_id": args.run_id,
        "scheduler": args.scheduler,
        "rm_url": args.rm_url,
        "collected_at_utc": utc_now_iso(),
        "polls_recorded": poll_count,
        "hadoop_version_reported": cluster_info.get("hadoopVersion"),
        "resource_manager_state": cluster_info.get("haState") or cluster_info.get("state"),
        "total_cluster_mb": cluster_metrics.get("totalMB"),
        "total_cluster_vcores": cluster_metrics.get("totalVirtualCores"),
        "archived_files": copied_configs,
        "jobs_recorded": len(enriched_rows),
    }
    meta_path = run_dir / "run_metadata.json"
    meta_path.write_text(json.dumps(metadata, indent=2), encoding="utf-8")

    print(f"Collected {poll_count} YARN snapshot(s) and wrote {meta_path}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())