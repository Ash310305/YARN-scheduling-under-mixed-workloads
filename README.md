# YARN Scheduler Benchmark

This project reproduces a mixed Hadoop workload on Docker and compares the behavior of three Apache Hadoop 3.3.6 YARN schedulers:

- FIFO
- Capacity Scheduler
- Fair Scheduler

The benchmark submits short, medium, and long Hadoop Streaming jobs, records YARN application telemetry, and produces run-specific evidence for latency, turnaround time, throughput, resource usage, and queue behavior.

## Experiment goals

- Compare queue wait and end-to-end turnaround times under contention.
- Observe FIFO, Capacity, and Fair Scheduler behavior across mixed job sizes.
- Capture scheduler-specific and cluster-wide metrics for every run.
- Keep results reproducible by archiving the active XML configuration and environment settings.

## Architecture

The Docker Compose environment runs five Hadoop services:

| Service | Container | Host port | Role |
|---|---|---:|---|
| NameNode | `hadoop-namenode` | 9870, 9000 | HDFS metadata and RPC |
| DataNode | `hadoop-datanode` | 9864 | HDFS block storage |
| ResourceManager | `hadoop-resourcemanager` | 8088 | YARN application scheduling |
| NodeManager 1 | `hadoop-nodemanager1` | 8042 | YARN container execution |
| NodeManager 2 | `hadoop-nodemanager2` | 8043 | YARN container execution |

NodeManagers are configured with 4096 MB of container memory and 2 vcores at the Docker layer, while YARN allocates up to 3072 MB and 2 vcores per NodeManager.

## Repository layout

```text
analysis/                 Jupyter notebook for metric aggregation and plots
config/base/              Shared core, HDFS, and MapReduce XML configuration
config/schedulers/        FIFO, Capacity, and Fair scheduler configurations
config/active/            Generated active configuration mounted by Docker
docker/                   Dockerfile and Docker Compose cluster definition
report/                   Final report source
scripts/                  Cluster setup, workload submission, and metrics collection
venv/                     Optional local Python virtual environment (ignored by Git)
```

Key scripts:

- `scripts/apply_scheduler.sh` — activates a scheduler configuration and starts or restarts YARN services.
- `scripts/prepare_hdfs_data.sh` — generates deterministic short, medium, and long datasets in HDFS.
- `scripts/workload_generator.py` — creates baseline, contention, or multi-queue job plans.
- `scripts/submission_harness.py` — stages Python streaming scripts and submits jobs concurrently.
- `scripts/collect_metrics.py` — polls YARN REST APIs and creates run metadata and enriched job records.
- `analysis/metrics_analysis.ipynb` — computes summary metrics and writes plots and CSV outputs.

## Prerequisites

Install:

- Docker Engine or Docker Desktop
- Docker Compose v2 (`docker compose`) or Docker Compose v1
- Python 3

The host Python environment uses Python 3 for the HDFS data generator, workload tools, and metrics-analysis notebook. Hadoop Streaming uses the Python 2.7 interpreter bundled with the Hadoop 3.3.6 CentOS-based image; this also preserves the interpreter expected by the image's startup scripts.

## Quick start

From the repository root:

```bash
chmod +x scripts/apply_scheduler.sh scripts/prepare_hdfs_data.sh
./scripts/apply_scheduler.sh fifo up
./scripts/prepare_hdfs_data.sh
```

The first command activates FIFO and starts the cluster. Wait for the ResourceManager to become responsive before starting the benchmark:

```bash
curl --fail http://localhost:8088/ws/v1/cluster/info
```

## Run a benchmark

Available workload scenarios are:

| Scenario | Purpose |
|---|---|
| `baseline` | Runs one short and one medium job under normal load |
| `contention` | Starts a long job first, then competes it with two short jobs |
| `multi_queue` | Tests batch and interactive queue behavior |

Run and collect a FIFO contention experiment:

```bash
python3 scripts/workload_generator.py \
  --scheduler fifo \
  --scenario contention \
  --run-id fifo_contention_1

python3 scripts/collect_metrics.py \
  --run-id fifo_contention_1 \
  --scheduler fifo
```

To poll YARN while a workload is running, start collection in a second terminal before submitting the workload:

```bash
python3 scripts/collect_metrics.py \
  --run-id fifo_contention_live \
  --scheduler fifo \
  --duration 120 \
  --poll-interval 2
```

Each workload submission creates a directory such as `runs/fifo_contention_1/` containing:

| File | Contents |
|---|---|
| `workload_plan.json` | Submitted job specifications |
| `jobs.jsonl` / `jobs.csv` | Application IDs, timestamps, queue, and status |
| `harness_summary.json` | Aggregate submission success and wall time |
| `yarn_snapshots.jsonl` | Cluster, scheduler, application, normalized queue-share, and normalized user-share snapshots |
| `enriched_jobs.jsonl` / `.csv` | YARN telemetry joined with job records |
| `run_metadata.json` | Hadoop and cluster metadata |
| `config_snapshot/` | XML and environment files captured for the run |

## Compare all schedulers

Repeat the same scenario for Capacity and Fair:

```bash
./scripts/apply_scheduler.sh capacity restart
python3 scripts/workload_generator.py \
  --scheduler capacity \
  --scenario contention \
  --run-id capacity_contention_1 \
  --repeats 3
python3 scripts/collect_metrics.py --run-id capacity_contention_1 --scheduler capacity

./scripts/apply_scheduler.sh fair restart
python3 scripts/workload_generator.py \
  --scheduler fair \
  --scenario contention \
  --run-id fair_contention_1 \
  --repeats 3
python3 scripts/collect_metrics.py --run-id fair_contention_1 --scheduler fair
```

When `--repeats` is greater than one, `workload_generator.py` creates a separate run ID for each repetition. Metrics collection must use each generated run ID; inspect `runs/` or `workload_plan.json` files to find them.

## Analysis

Install notebook dependencies with a virtual environment:

```bash
python3 -m venv venv
source venv/bin/activate
python3 -m pip install --upgrade pip
python3 -m pip install pandas numpy matplotlib jupyter
jupyter notebook analysis/metrics_analysis.ipynb
```

Run all notebook cells to aggregate benchmark records into `results/` and charts into `analysis/plots/`.

## Scheduler configurations

The active configuration is replaced from `config/base/` and `config/schedulers/<scheduler>/`:

```bash
./scripts/apply_scheduler.sh fifo none
./scripts/apply_scheduler.sh capacity none
./scripts/apply_scheduler.sh fair none
```

Use `up` when starting the cluster and `restart` when switching a running cluster between scheduler configurations. `none` only copies XML files and does not change running containers.

## Web interfaces

- YARN ResourceManager: http://localhost:8088
- HDFS NameNode: http://localhost:9870
- HDFS DataNode: http://localhost:9864
- NodeManager 1: http://localhost:8042
- NodeManager 2: http://localhost:8043

## Cluster operations

```bash
docker compose -f docker/docker-compose.yml --env-file docker/env/cluster.env ps
docker compose -f docker/docker-compose.yml --env-file docker/env/cluster.env logs --tail=100 resourcemanager
docker compose -f docker/docker-compose.yml --env-file docker/env/cluster.env down
docker compose -f docker/docker-compose.yml --env-file docker/env/cluster.env down -v
```

The final command removes the NameNode and DataNode Docker volumes, so it should only be used when a complete clean reset is intended.

## Rebuild and clean reset

```bash
docker compose -f docker/docker-compose.yml --env-file docker/env/cluster.env build --no-cache
docker compose -f docker/docker-compose.yml --env-file docker/env/cluster.env up -d
```

To start with completely fresh HDFS and YARN state:

```bash
docker compose -f docker/docker-compose.yml --env-file docker/env/cluster.env down -v
./scripts/apply_scheduler.sh fifo up
./scripts/prepare_hdfs_data.sh --force
```

## Reproducibility notes

- Keep benchmark inputs and run archives uncommitted unless a small representative sample is explicitly needed.
- Use a new run ID for each independent benchmark attempt.
- Run at least three repetitions per scheduler/scenario and report means or distributions rather than a single run.
- Archive the active XML files; they are copied into every run by `collect_metrics.py`.
- The `.gitignore` excludes local virtual environments, raw logs, HDFS data, and generated run directories.

## Recorded host environment

The benchmark host used for the current experiment environment is:

| Item | Recorded value |
|---|---|
| OS | macOS (Darwin) |
| Architecture | arm64 |
| CPU | Apple A18 Pro |
| Logical CPU cores | 6 |
| Host memory | 8192 MiB |
| Docker Engine | 29.9.3 |
| Docker Compose | v5.7.1 |
| Hadoop | 3.3.6 |

Container limits and YARN allocations are recorded in [docker/env/cluster.env](/Users/arashsaxena/Desktop/YARN-scheduling-under-mixed-workloads/docker/env/cluster.env). Docker Desktop virtualization means the CPU model is a host specification, not the emulated Linux container CPU.

## Validation

Validate Python and shell sources with:

```bash
python3 -m compileall scripts tests
python3 -m unittest discover -s tests -v
bash -n scripts/apply_scheduler.sh scripts/prepare_hdfs_data.sh
python3 scripts/workload_generator.py --scheduler fifo --scenario contention --dry-run
python3 scripts/collect_metrics.py --help
```
