# Live Demonstration Procedure

This procedure demonstrates competing Hadoop jobs and visible scheduler behavior.

## Before the demonstration

1. Start the cluster:

   ```bash
   ./scripts/apply_scheduler.sh fifo up
   curl --fail http://localhost:8088/ws/v1/cluster/info
   ./scripts/prepare_hdfs_data.sh
   ```

2. Open the YARN ResourceManager UI at http://localhost:8088.
3. Open a terminal in the repository root.

## FIFO demonstration

```bash
./scripts/apply_scheduler.sh fifo restart
python3 scripts/workload_generator.py \
  --scheduler fifo \
  --scenario contention \
  --run-id fifo_live_demo
python3 scripts/collect_metrics.py \
  --run-id fifo_live_demo \
  --scheduler fifo
```

Point out submission order, queue `default`, application wait time, and whether the long job retains resources before short jobs start.

## Capacity Scheduler demonstration

```bash
./scripts/apply_scheduler.sh capacity restart
python3 scripts/workload_generator.py \
  --scheduler capacity \
  --scenario multi_queue \
  --run-id capacity_live_demo
python3 scripts/collect_metrics.py \
  --run-id capacity_live_demo \
  --scheduler capacity
```

Point out the 40% interactive and 60% batch queue shares and any active-application queue values.

## Fair Scheduler demonstration

```bash
./scripts/apply_scheduler.sh fair restart
python3 scripts/workload_generator.py \
  --scheduler fair \
  --scenario contention \
  --run-id fair_live_demo
python3 scripts/collect_metrics.py \
  --run-id fair_live_demo \
  --scheduler fair
```

Point out the fair queue weights, resource usage, and short-job start time.

## Evidence to record

- A screen recording or at least screenshots of the YARN scheduler, application, and queue views
- Generated `harness_summary.json`
- Generated `jobs.csv` and `enriched_jobs.csv`
- The YARN snapshot JSONL
- Terminal output showing successful job submissions

The live presentation should last approximately 8-10 minutes.
